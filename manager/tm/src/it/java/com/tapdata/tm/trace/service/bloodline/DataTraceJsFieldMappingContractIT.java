package com.tapdata.tm.trace.service.bloodline;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.lineage.analyzer.entity.LineageMetadataInstance;
import com.tapdata.tm.lineage.analyzer.entity.LineageTableNode;
import com.tapdata.tm.lineage.analyzer.entity.LineageTaskNode;
import com.tapdata.tm.utils.JsFieldMapper;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-13.4 Data Trace JS 静态字段映射 L1-lite 集成契约测试：
 * 串联 {@link JsFieldMapper#parseMapping(String)} →
 * {@code ScriptProcessNode.loadSchema/analyseFields}（经由 {@link DAG#transformSchema}）→
 * {@link FieldOriginalNameMapping#groupFieldOriginalNameMappingByNodeId(List)} →
 * {@link TrackFieldFilter#removeUselessFields(Dag, List, Map)}，零外部数据库依赖。
 */
@Tag("tm-l1-lite")
@Timeout(30)
class DataTraceJsFieldMappingContractIT {

    private static final String SOURCE_NODE = "src-table-node";
    private static final String JS_NODE = "js-process-node";
    private static final String TARGET_NODE = "tgt-table-node";
    private static final String SOURCE_TABLE = "orders_src";
    private static final String TARGET_TABLE = "orders_tgt";

    private static final String LINEAGE_SOURCE_ID = "lineage-src-orders";
    private static final String LINEAGE_TARGET_ID = "lineage-tgt-orders";

    private final ObjectId taskId = new ObjectId();
    private final String sourceConnectionId = new ObjectId().toHexString();
    private final String targetConnectionId = new ObjectId().toHexString();
    private final Map<String, List<Schema>> savedSchemas = new HashMap<>();

    private FieldOriginalNameMapping fieldOriginalNameMapping;
    private TrackFieldFilter trackFieldFilter;

    @BeforeEach
    void setUp() {
        savedSchemas.clear();
        fieldOriginalNameMapping = new FieldOriginalNameMapping();
        trackFieldFilter = new TrackFieldFilter();
        trackFieldFilter.fieldOriginalNameMapping = fieldOriginalNameMapping;
    }

    @Test
    @DisplayName("TM-09-14: 返回变量对象字面量与直接返回对象字面量经 ScriptProcessNode 与 FieldOriginalNameMapping/TrackFieldFilter 准确透传")
    void shouldPropagateObjectLiteralMappingsEndToEnd() {
        String returnedVarScript = """
                function process(record) {
                  const ret = {
                    departmentCode: record.dept_cde,
                    "paymentMethodCode": record.pymt_mthd_cde,
                    'statusCode': record.status_code
                  };
                  return ret;
                }
                """;
        String directReturnScript = """
                function process(record) {
                  return {
                    departmentCode: record.dept_cde,
                    "paymentMethodCode": record.pymt_mthd_cde,
                    'statusCode': record.status_code
                  };
                }
                """;

        for (String script : List.of(returnedVarScript, directReturnScript)) {
            savedSchemas.clear();
            Schema sourceSchema = tableSchema(SOURCE_TABLE,
                    field("id", "INT", 1, true),
                    field("dept_cde", "VARCHAR(32)", 2, false),
                    field("pymt_mthd_cde", "VARCHAR(32)", 3, false),
                    field("status_code", "VARCHAR(16)", 4, false));

            // 源字段已从 JS 输出模型中移除，由 ScriptProcessNode.analyseFields 回填 originalFieldName
            TapTable jsOutputTapTable = tapTable(SOURCE_TABLE,
                    tapField("id", "INT", 1, true),
                    tapField("departmentCode", "VARCHAR(32)", 2, false),
                    tapField("paymentMethodCode", "VARCHAR(32)", 3, false),
                    tapField("statusCode", "VARCHAR(16)", 4, false));

            Schema targetOutput = runSyncJsTransform(script, sourceSchema, jsOutputTapTable);
            Map<String, Field> jsFieldsByName = indexFields(savedSchemas.get(JS_NODE).get(0));
            assertEquals("dept_cde", jsFieldsByName.get("departmentCode").getOriginalFieldName());
            assertEquals("dept_cde", jsFieldsByName.get("departmentCode").getPreviousFieldName());

            Map<String, Field> targetFieldsByName = indexFields(targetOutput);
            assertEquals("dept_cde", targetFieldsByName.get("departmentCode").getOriginalFieldName());
            assertEquals("pymt_mthd_cde", targetFieldsByName.get("paymentMethodCode").getOriginalFieldName());
            assertEquals("status_code", targetFieldsByName.get("statusCode").getOriginalFieldName());

            Dag lineageDag = buildLineageDag(sourceSchema.getFields(), targetOutput.getFields());
            Map<String, Map<String, String>> grouped = fieldOriginalNameMapping.groupFieldOriginalNameMappingByNodeId(lineageDag.getNodes());

            assertEquals("dept_cde", grouped.get(LINEAGE_TARGET_ID).get("departmentCode"));
            assertEquals("pymt_mthd_cde", grouped.get(LINEAGE_TARGET_ID).get("paymentMethodCode"));
            assertEquals("status_code", grouped.get(LINEAGE_TARGET_ID).get("statusCode"));

            Map<String, Map<String, String>> traced = trackFieldFilter.removeUselessFields(
                    lineageDag,
                    List.of("departmentCode", "paymentMethodCode"),
                    grouped);

            assertEquals(2, lineageDag.getNodes().size());
            assertEquals(1, lineageDag.getEdges().size());
            assertEquals(
                    Map.of("departmentCode", "dept_cde", "paymentMethodCode", "pymt_mthd_cde"),
                    traced.get(LINEAGE_TARGET_ID));
            assertEquals(
                    Map.of("dept_cde", "dept_cde", "pymt_mthd_cde", "pymt_mthd_cde"),
                    traced.get(LINEAGE_SOURCE_ID));
            assertFalse(traced.get(LINEAGE_TARGET_ID).containsKey("statusCode"));
        }
    }

    @Test
    @DisplayName("TM-09-15: ret 赋值、后写覆写、别名透传、delete 删除字段及源字段保留时不覆写 originalFieldName 契约")
    void shouldHandleAssignmentsOverridesAliasesDeletesAndRetainedSourceContract() {
        String script = """
                function process(record) {
                  ret = {
                    fieldA: record.old_a,
                    keepAlias: record.keep_src,
                    dropMe: record.drop_src
                  };
                  ret.fieldA = record.new_a;
                  ret.chainedB = record.src_b;
                  ret.aliasB = ret.chainedB;
                  delete ret.dropMe;
                  return ret;
                }
                """;

        Schema sourceSchema = tableSchema(SOURCE_TABLE,
                field("id", "INT", 1, true),
                field("old_a", "VARCHAR(32)", 2, false),
                field("new_a", "VARCHAR(32)", 3, false),
                field("src_b", "VARCHAR(32)", 4, false),
                field("keep_src", "VARCHAR(32)", 5, false),
                field("drop_src", "VARCHAR(32)", 6, false));

        // keep_src 仍保留在 JS 输出模型中，验证产品文档契约：不覆写 keepAlias 的 originalFieldName
        TapTable jsOutputTapTable = tapTable(SOURCE_TABLE,
                tapField("id", "INT", 1, true),
                tapField("fieldA", "VARCHAR(32)", 2, false),
                tapField("chainedB", "VARCHAR(32)", 3, false),
                tapField("aliasB", "VARCHAR(32)", 4, false),
                tapField("keepAlias", "VARCHAR(32)", 5, false),
                tapField("keep_src", "VARCHAR(32)", 6, false),
                tapField("dropMe", "VARCHAR(32)", 7, false));

        Schema targetOutput = runSyncJsTransform(script, sourceSchema, jsOutputTapTable);
        Map<String, Field> targetFieldsByName = indexFields(targetOutput);

        assertEquals("new_a", targetFieldsByName.get("fieldA").getOriginalFieldName(), "后写赋值应覆写初始对象字面量映射");
        assertEquals("src_b", targetFieldsByName.get("chainedB").getOriginalFieldName(), "点号赋值应建立直连映射");
        assertEquals("src_b", targetFieldsByName.get("aliasB").getOriginalFieldName(), "同对象别名透传应追溯到 record.src_b");
        assertEquals("dropMe", targetFieldsByName.get("dropMe").getOriginalFieldName(),
                "delete ret.dropMe 应移除失效映射，保留 PdkSchemaConvert 默认字段名而非 drop_src");
        assertEquals("keepAlias", targetFieldsByName.get("keepAlias").getOriginalFieldName(),
                "文档契约边界：源字段 keep_src 仍保留在输出模型时，analyseFields 不应覆写 keepAlias 的 originalFieldName");

        Dag lineageDag = buildLineageDag(sourceSchema.getFields(), targetOutput.getFields());
        Map<String, Map<String, String>> grouped = fieldOriginalNameMapping.groupFieldOriginalNameMappingByNodeId(lineageDag.getNodes());

        assertEquals("new_a", grouped.get(LINEAGE_TARGET_ID).get("fieldA"));
        assertEquals("src_b", grouped.get(LINEAGE_TARGET_ID).get("chainedB"));
        assertEquals("src_b", grouped.get(LINEAGE_TARGET_ID).get("aliasB"));
        assertEquals("dropMe", grouped.get(LINEAGE_TARGET_ID).get("dropMe"));
        assertEquals("keepAlias", grouped.get(LINEAGE_TARGET_ID).get("keepAlias"));

        Map<String, Map<String, String>> traced = trackFieldFilter.removeUselessFields(
                lineageDag,
                List.of("fieldA", "aliasB", "dropMe"),
                grouped);

        assertEquals(
                Map.of("fieldA", "new_a", "aliasB", "src_b", "dropMe", "dropMe"),
                traced.get(LINEAGE_TARGET_ID));
        assertEquals(
                Map.of("new_a", "new_a", "src_b", "src_b"),
                traced.get(LINEAGE_SOURCE_ID));
    }

    @Test
    @DisplayName("TM-09-16: 忽略单行与多行注释及正则字面量内伪代码，仅采纳 process 首个可达 return")
    void shouldIgnoreCommentsAndAdoptFirstReachableProcessReturn() {
        String script = """
                function helper(value) {
                  return value;
                }

                function process(record) {
                  if (!record.id) return;
                  var ret = {
                    realCode: record.src_code
                  };
                  // ret.fakeLine = record.fake_line;
                  // return fakeObj;
                  /*
                   * delete ret.realCode;
                   * ret.realCode = record.evil_override;
                   * return fakeBlock;
                   */
                  ret.cleanName = record.raw_name.replace(/'/g, '');
                  // return record;
                  ret.finalTag = record.src_tag;
                  return ret;
                  return {
                    realCode: record.second_return_code,
                    secondOnly: record.second_only
                  };
                }
                """;

        Map<String, String> parsed = JsFieldMapper.parseMapping(script);
        assertEquals(Map.of("realCode", "src_code", "finalTag", "src_tag"), parsed);

        Schema sourceSchema = tableSchema(SOURCE_TABLE,
                field("id", "INT", 1, true),
                field("src_code", "VARCHAR(32)", 2, false),
                field("src_tag", "VARCHAR(32)", 3, false),
                field("raw_name", "VARCHAR(64)", 4, false),
                field("second_only", "VARCHAR(32)", 5, false));

        TapTable jsOutputTapTable = tapTable(SOURCE_TABLE,
                tapField("id", "INT", 1, true),
                tapField("realCode", "VARCHAR(32)", 2, false),
                tapField("finalTag", "VARCHAR(32)", 3, false),
                tapField("cleanName", "VARCHAR(64)", 4, false),
                tapField("fakeLine", "VARCHAR(32)", 5, false),
                tapField("secondOnly", "VARCHAR(32)", 6, false));

        Schema targetOutput = runSyncJsTransform(script, sourceSchema, jsOutputTapTable);
        Dag lineageDag = buildLineageDag(sourceSchema.getFields(), targetOutput.getFields());
        Map<String, Map<String, String>> grouped = fieldOriginalNameMapping.groupFieldOriginalNameMappingByNodeId(lineageDag.getNodes());

        assertEquals("src_code", grouped.get(LINEAGE_TARGET_ID).get("realCode"));
        assertEquals("src_tag", grouped.get(LINEAGE_TARGET_ID).get("finalTag"));
        assertEquals("fakeLine", grouped.get(LINEAGE_TARGET_ID).get("fakeLine"), "单行注释中的伪映射不得污染血缘");
        assertEquals("secondOnly", grouped.get(LINEAGE_TARGET_ID).get("secondOnly"), "首个可执行 return 之后的第二个 return 不得污染血缘");

        Map<String, Map<String, String>> traced = trackFieldFilter.removeUselessFields(
                lineageDag,
                List.of("realCode", "finalTag"),
                grouped);

        assertEquals(Map.of("realCode", "src_code", "finalTag", "src_tag"), traced.get(LINEAGE_TARGET_ID));
        assertEquals(Map.of("src_code", "src_code", "src_tag", "src_tag"), traced.get(LINEAGE_SOURCE_ID));
    }

    @Test
    @DisplayName("TM-13-04-04: 节点血缘聚合过滤兜底与 JsFieldMapper 三处已知解析缺陷 Strict XFAIL 锁定")
    void shouldAggregateAndFilterLineageFieldsAndLockKnownJsFieldMapperDefects() {
        // 1) 正向契约：FieldOriginalNameMapping 聚合过滤（已删字段、空白字段名、空 originalFieldName 缺省、重复键先到先得、非表节点空映射）与 TrackFieldFilter 兜底回退/裁剪
        Field activeRenamed = field("bizCode", "VARCHAR(32)", 1, false);
        activeRenamed.setOriginalFieldName("raw_code");
        Field duplicateBizCode = field("bizCode", "VARCHAR(32)", 2, false);
        duplicateBizCode.setOriginalFieldName("duplicate_ignored");
        Field deletedField = field("deletedCol", "VARCHAR(32)", 3, false);
        deletedField.setOriginalFieldName("deleted_origin");
        deletedField.setDeleted(true);
        Field blankNameField = field("   ", "VARCHAR(32)", 4, false);
        blankNameField.setOriginalFieldName("blank_origin");
        Field blankOriginFallback = field("plainName", "VARCHAR(32)", 5, false);
        blankOriginFallback.setOriginalFieldName(null);

        LineageMetadataInstance targetMeta = new LineageMetadataInstance();
        targetMeta.setFields(Arrays.asList(activeRenamed, duplicateBizCode, deletedField, blankNameField, blankOriginFallback, null));
        LineageTableNode targetNode = new LineageTableNode(TARGET_TABLE, targetConnectionId, "MySQL-Tgt", "mysql", targetMeta);
        targetNode.setId(LINEAGE_TARGET_ID);

        LineageMetadataInstance matchedSourceMeta = new LineageMetadataInstance();
        Field srcRawCode = field("raw_code", "VARCHAR(32)", 1, false);
        Field srcPlainName = field("plainName", "VARCHAR(32)", 2, false);
        srcPlainName.setOriginalFieldName("");
        matchedSourceMeta.setFields(List.of(srcRawCode, srcPlainName));
        LineageTableNode matchedSourceNode = new LineageTableNode(SOURCE_TABLE, sourceConnectionId, "MySQL-Src", "mysql", matchedSourceMeta);
        matchedSourceNode.setId(LINEAGE_SOURCE_ID);

        LineageMetadataInstance unrelatedMeta = new LineageMetadataInstance();
        unrelatedMeta.setFields(List.of(field("unrelated_col", "VARCHAR(32)", 1, false)));
        LineageTableNode unrelatedSourceNode = new LineageTableNode("unrelated_tbl", new ObjectId().toHexString(), "MySQL-Other", "mysql", unrelatedMeta);
        unrelatedSourceNode.setId("lineage-unrelated");

        LineageTaskNode taskNode = new LineageTaskNode("lineage-task-node", "task", "sync");
        LineageTableNode blankIdNode = new LineageTableNode("ignored_tbl", sourceConnectionId, "MySQL-Src", "mysql", new LineageMetadataInstance());
        blankIdNode.setId(" ");

        Dag lineageDag = new Dag();
        List<Node> lineageNodes = new ArrayList<>();
        lineageNodes.add(matchedSourceNode);
        lineageNodes.add(unrelatedSourceNode);
        lineageNodes.add(targetNode);
        lineageNodes.add(taskNode);
        lineageNodes.add(blankIdNode);
        lineageDag.setNodes(lineageNodes);
        lineageDag.setEdges(new ArrayList<>(List.of(
                new Edge(LINEAGE_SOURCE_ID, LINEAGE_TARGET_ID),
                new Edge("lineage-unrelated", LINEAGE_TARGET_ID))));

        List<Node> nodesWithNull = new ArrayList<>(lineageNodes);
        nodesWithNull.add(null);
        Map<String, Map<String, String>> grouped = fieldOriginalNameMapping.groupFieldOriginalNameMappingByNodeId(nodesWithNull);

        assertEquals(Map.of("bizCode", "raw_code", "plainName", ""), grouped.get(LINEAGE_TARGET_ID));
        assertEquals(Map.of("raw_code", "raw_code", "plainName", ""), grouped.get(LINEAGE_SOURCE_ID));
        assertEquals(Map.of(), grouped.get("lineage-task-node"));
        assertFalse(grouped.containsKey(" "));

        Map<String, Map<String, String>> traced = trackFieldFilter.removeUselessFields(
                lineageDag,
                List.of("bizCode", "plainName"),
                grouped);

        assertEquals(Map.of("bizCode", "raw_code", "plainName", "plainName"), traced.get(LINEAGE_TARGET_ID),
                "空 originalFieldName 应在 TrackFieldFilter 中按当前字段名兜底为恒等映射");
        assertEquals(Map.of("raw_code", "raw_code", "plainName", "plainName"), traced.get(LINEAGE_SOURCE_ID));
        assertEquals(List.of(LINEAGE_SOURCE_ID, LINEAGE_TARGET_ID),
                lineageDag.getNodes().stream().map(Node::getId).collect(Collectors.toList()),
                "不包含追踪字段的上游节点与非表节点应被裁剪");
        assertEquals(1, lineageDag.getEdges().size());
        assertNull(targetMeta.getFields(), "removeUselessFields 后应清空元数据 fields");
        assertNull(matchedSourceMeta.getFields(), "removeUselessFields 后应清空上游元数据 fields");

        // 2) Strict XFAIL 锁定缺陷 1（作用域泄漏）：辅助函数同名变量 ret/delete 污染 process() 映射
        String scopeLeakScript = """
                function helper(record) {
                  var ret = { leakedField: record.leaked_src };
                  ret.userCode = record.polluted_code;
                  delete ret.keepCode;
                  return ret;
                }
                function process(record) {
                  var ret = { userCode: record.real_code, keepCode: record.keep_src };
                  return ret;
                }
                """;
        Schema scopeSource = tableSchema(SOURCE_TABLE,
                field("real_code", "VARCHAR(32)", 1, false),
                field("keep_src", "VARCHAR(32)", 2, false),
                field("polluted_code", "VARCHAR(32)", 3, false),
                field("leaked_src", "VARCHAR(32)", 4, false));
        TapTable scopeTapTable = tapTable(SOURCE_TABLE,
                tapField("userCode", "VARCHAR(32)", 1, false),
                tapField("keepCode", "VARCHAR(32)", 2, false),
                tapField("leakedField", "VARCHAR(32)", 3, false));
        Schema scopeTarget = runSyncJsTransform(scopeLeakScript, scopeSource, scopeTapTable);
        Map<String, String> scopeTargetMapping = fieldOriginalNameMapping
                .groupFieldOriginalNameMappingByNodeId(buildLineageDag(scopeSource.getFields(), scopeTarget.getFields()).getNodes())
                .get(LINEAGE_TARGET_ID);

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#73/TM-DEF-01",
                "JsFieldMapper 跨作用域扫描导致辅助函数同名变量 ret/delete 污染 process() 映射",
                "scope-leak: userCode should map to real_code",
                () -> assertEquals("real_code", scopeTargetMapping.get("userCode"),
                        "scope-leak: userCode should map to real_code, actual=" + scopeTargetMapping));

        // 3) Strict XFAIL 锁定缺陷 2（嵌套删除误伤）：delete ret.user.temp 误删顶层 user 映射
        String nestedDeleteScript = """
                function process(record) {
                  var ret = { user: record.src_user, keepField: record.keep_src };
                  delete ret.user.temp;
                  return ret;
                }
                """;
        Schema nestedDeleteSource = tableSchema(SOURCE_TABLE,
                field("src_user", "VARCHAR(64)", 1, false),
                field("keep_src", "VARCHAR(32)", 2, false));
        TapTable nestedDeleteTapTable = tapTable(SOURCE_TABLE,
                tapField("user", "VARCHAR(64)", 1, false),
                tapField("keepField", "VARCHAR(32)", 2, false));
        Schema nestedDeleteTarget = runSyncJsTransform(nestedDeleteScript, nestedDeleteSource, nestedDeleteTapTable);
        Map<String, String> nestedDeleteMapping = fieldOriginalNameMapping
                .groupFieldOriginalNameMappingByNodeId(buildLineageDag(nestedDeleteSource.getFields(), nestedDeleteTarget.getFields()).getNodes())
                .get(LINEAGE_TARGET_ID);
        assertEquals("keep_src", nestedDeleteMapping.get("keepField"));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#73/TM-DEF-02",
                "JsFieldMapper deletePattern 缺少语句结束边界导致 delete ret.user.temp 误删顶层 user 映射",
                "nested-delete: top-level user mapping should be preserved",
                () -> assertEquals("src_user", nestedDeleteMapping.get("user"),
                        "nested-delete: top-level user mapping should be preserved, actual=" + nestedDeleteMapping));

        // 4) Strict XFAIL 锁定缺陷 3（三键嵌套对象泄漏）：nested: { k1, k2, k3 } 泄漏中间键 k2 -> y2 到顶层
        String nestedObjectScript = """
                function process(record) {
                  var ret = {
                    topA: record.src_a,
                    nested: { k1: record.y1, k2: record.y2, k3: record.y3 },
                    topC: record.src_c
                  };
                  return ret;
                }
                """;
        Map<String, String> nestedParsed = JsFieldMapper.parseMapping(nestedObjectScript);
        assertEquals("src_a", nestedParsed.get("topA"));
        assertEquals("src_c", nestedParsed.get("topC"));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#73/TM-DEF-03",
                "JsFieldMapper parseObjectLiteral 未跟踪花括号深度导致三键嵌套对象字面量泄漏中间键 k2 -> y2",
                "nested-object-leak: middle key k2 must not leak to top level",
                () -> assertFalse(nestedParsed.containsKey("k2"),
                        "nested-object-leak: middle key k2 must not leak to top level, actual=" + nestedParsed));
    }

    private Schema runSyncJsTransform(String script, Schema sourceSchema, TapTable jsOutputTapTable) {
        savedSchemas.clear();
        DAG dag = buildSyncDag(script);
        DAGDataServiceImpl storage = syncStorage(dag, sourceSchema, jsOutputTapTable);
        Map<String, ?> errors = dag.transformSchema(null, storage, options());
        assertTrue(errors.isEmpty(), "DAG.transformSchema 推演失败: " + errors);

        List<Schema> targetSchemas = savedSchemas.get(TARGET_NODE);
        assertNotNull(targetSchemas, "目标节点应保存推演后的 Schema");
        assertFalse(targetSchemas.isEmpty(), "目标节点 Schema 列表不应为空");
        return targetSchemas.get(0);
    }

    private DAG buildSyncDag(String script) {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("id", SOURCE_NODE);
        source.put("type", "table");
        source.put("name", SOURCE_TABLE);
        source.put("tableName", SOURCE_TABLE);
        source.put("connectionId", sourceConnectionId);
        source.put("databaseType", "MySQL");

        Map<String, Object> js = new LinkedHashMap<>();
        js.put("id", JS_NODE);
        js.put("type", "js_processor");
        js.put("name", "标准JS");
        js.put("script", script);

        Map<String, Object> target = new LinkedHashMap<>();
        target.put("id", TARGET_NODE);
        target.put("type", "table");
        target.put("name", TARGET_TABLE);
        target.put("tableName", TARGET_TABLE);
        target.put("connectionId", targetConnectionId);
        target.put("databaseType", "MySQL");

        String json = JsonUtil.toJsonUseJackson(Map.of(
                "nodes", Arrays.asList(source, js, target),
                "edges", Arrays.asList(
                        Map.of("source", SOURCE_NODE, "target", JS_NODE),
                        Map.of("source", JS_NODE, "target", TARGET_NODE))
        ));
        DAG built = DAG.build(JsonUtil.parseJsonUseJackson(json, Dag.class));
        built.setTaskId(taskId);
        built.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        return built;
    }

    private DAGDataServiceImpl syncStorage(DAG dag, Schema source, TapTable jsTapTable) {
        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setName("data-trace-js-field-mapping-it");
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setTransformTaskId(new ObjectId().toHexString());
        taskDto.setDag(dag);

        when(storage.getTaskId()).thenReturn(taskId);
        when(storage.getTaskById(anyString())).thenReturn(taskDto);
        when(storage.getTaskById(isNull())).thenReturn(taskDto);
        when(storage.loadTapTable(anyString(), anyString(), any())).thenReturn(jsTapTable);
        when(storage.getDefinitionByType(any())).thenReturn(new DataSourceDefinitionDto());
        when(storage.getDataSource(eq(sourceConnectionId))).thenReturn(connection(sourceConnectionId, "MySQL"));
        when(storage.getDataSource(eq(targetConnectionId))).thenReturn(connection(targetConnectionId, "MySQL"));
        when(storage.loadSchema(any(), eq(new ObjectId(sourceConnectionId)), eq(source.getOriginalName())))
                .thenAnswer(inv -> JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(source), Schema.class));
        when(storage.loadSchema(any(), eq(new ObjectId(targetConnectionId)), anyString())).thenReturn(null);
        doAnswer(inv -> {
            List<Schema> schemas = inv.getArgument(2);
            Node<?> node = inv.getArgument(4);
            savedSchemas.put(node.getId(), schemas);
            return schemas;
        }).when(storage).createOrUpdateSchema(any(), any(), anyList(), any(), any());
        return storage;
    }

    private Dag buildLineageDag(List<Field> sourceFields, List<Field> targetFields) {
        LineageMetadataInstance sourceMeta = new LineageMetadataInstance();
        sourceMeta.setSourceType("SOURCE");
        sourceMeta.setFields(new ArrayList<>(sourceFields));
        LineageTableNode sourceNode = new LineageTableNode(SOURCE_TABLE, sourceConnectionId, "MySQL-Src", "mysql", sourceMeta);
        sourceNode.setId(LINEAGE_SOURCE_ID);

        LineageMetadataInstance targetMeta = new LineageMetadataInstance();
        targetMeta.setSourceType("TARGET");
        targetMeta.setFields(new ArrayList<>(targetFields));
        LineageTableNode targetNode = new LineageTableNode(TARGET_TABLE, targetConnectionId, "MySQL-Tgt", "mysql", targetMeta);
        targetNode.setId(LINEAGE_TARGET_ID);

        Dag lineageDag = new Dag();
        lineageDag.setNodes(new ArrayList<>(List.of(sourceNode, targetNode)));
        lineageDag.setEdges(new ArrayList<>(List.of(new Edge(LINEAGE_SOURCE_ID, LINEAGE_TARGET_ID))));
        return lineageDag;
    }

    private static DAG.Options options() {
        DAG.Options options = new DAG.Options();
        options.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        options.setBatchNum(100);
        options.setUuid(String.valueOf(System.nanoTime()));
        return options;
    }

    private static DataSourceConnectionDto connection(String id, String dbType) {
        DataSourceConnectionDto conn = new DataSourceConnectionDto();
        conn.setId(new ObjectId(id));
        conn.setDatabase_type(dbType);
        conn.setName(dbType);
        return conn;
    }

    private static Schema tableSchema(String tableName, Field... fields) {
        Schema schema = new Schema();
        schema.setName(tableName);
        schema.setOriginalName(tableName);
        schema.setDatabaseId(new ObjectId().toHexString());
        schema.setFields(new ArrayList<>(Arrays.asList(fields)));
        return schema;
    }

    private static Field field(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setSourceDbType("MySQL");
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        if (pk) {
            f.setPrimaryKeyPosition(1);
        }
        return f;
    }

    private static TapTable tapTable(String tableName, TapField... fields) {
        TapTable table = new TapTable(tableName);
        for (TapField tf : fields) {
            table.add(tf);
        }
        return table;
    }

    private static TapField tapField(String name, String dataType, int pos, boolean pk) {
        TapField tf = new TapField(name, dataType).pos(pos);
        tf.setPrimaryKey(pk);
        if (pk) {
            tf.setPrimaryKeyPos(1);
        }
        if ("INT".equals(dataType)) {
            tf.setTapType(new TapNumber());
        } else {
            tf.setTapType(new TapString());
        }
        return tf;
    }

    private static Map<String, Field> indexFields(Schema schema) {
        return schema.getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, f -> f, (a, b) -> a));
    }
}
