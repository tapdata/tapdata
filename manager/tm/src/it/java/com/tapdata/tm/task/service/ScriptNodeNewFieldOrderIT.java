package com.tapdata.tm.task.service;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.vo.MigrateJsResultVo;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * JS 节点新增字段排列顺序模型推演集成测试（L2）：
 * 通过生产 JSON 反序列化构建多表/单表 JS 任务 DAG，验证：
 * 1. 一次配置多表生效（含标准 JS 与增强 JS）及单表生效；
 * 2. 保存并重开（JSON 往返反序列化）后配置回显及重复推演两次一致；
 * 3. 源表已有同名字段、某表未产生清单字段、未列入清单新增字段、空清单与旧任务兼容；
 * 4. 未配置清单时多表 addCrateTapField 按各表末尾独立计算连续 pos，无跨表插队；
 * 5. 目标节点已显式保存列序（TAP-11390 fieldsAfter）时以目标节点设置优先；
 * 6. 增量加列 DDL 推演后仍保持 JS 清单新增列排在末尾。
 */
@Timeout(30)
class ScriptNodeNewFieldOrderIT {
    private static final String SOURCE_NODE = "src-node";
    private static final String JS_NODE = "js-node";
    private static final String TARGET_NODE = "target-node";
    private static final List<String> TARGET_ORDER = Arrays.asList("cdc_create_time", "cdc_update_time", "is_delete");

    private ObjectId taskId;
    private String sourceConnectionId;
    private String targetConnectionId;
    private Map<String, List<Schema>> savedSchemas;

    @BeforeEach
    void setUp() {
        taskId = new ObjectId();
        sourceConnectionId = new ObjectId().toHexString();
        targetConnectionId = new ObjectId().toHexString();
        savedSchemas = new HashMap<>();
    }

    @Test
    @DisplayName("多表 JS 一次配置对不同表结构生效，保存重开并重复推演两次结果及 PDK pos 一致")
    void shouldApplyConfiguredOrderAcrossMultipleTablesAndSurviveReopen() throws Exception {
        List<Schema> sources = Arrays.asList(
                tableSchema("table_a", field("id", "INT", 1, true), field("amount", "DECIMAL", 2, false)),
                tableSchema("table_b", field("code", "VARCHAR(32)", 1, true), field("name", "VARCHAR(64)", 2, false), field("status", "INT", 3, false))
        );
        // 模拟引擎按乱序产出 3 个 CREATE 字段，且携带抽样表固定 pos = 40, 41, 42
        List<MigrateJsResultVo> unorderedJsCreates = Arrays.asList(
                createOp("cdc_update_time", "DATETIME", 40),
                createOp("is_delete", "INT", 41),
                createOp("cdc_create_time", "DATETIME", 42)
        );

        DAG dag = buildMigrateDag("standard_migrate_js_processor", Arrays.asList("table_a", "table_b"), TARGET_ORDER, null);
        // 模拟任务保存并重开：完整 JSON 往返反序列化
        String persistedJson = JsonUtil.toJsonUseJackson(dag.toDag());
        DAG reopenedDag = DAG.build(JsonUtil.parseJsonUseJackson(persistedJson, Dag.class));
        reopenedDag.setTaskId(taskId);
        reopenedDag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

        Node<?> reopenedJs = reopenedDag.getNode(JS_NODE);
        assertInstanceOf(MigrateJsProcessorNode.class, reopenedJs);
        assertEquals(TARGET_ORDER, ((MigrateJsProcessorNode) reopenedJs).getNewFieldOrder(), "保存重开后应原样回显 newFieldOrder");

        DAGDataServiceImpl storage = migrateStorage(reopenedDag, sources, unorderedJsCreates);

        // 连续重复推演两次，校验 JS 输出模型、目标模型及转 PDK TapTable 后列序完全一致
        for (int round = 1; round <= 2; round++) {
            savedSchemas.clear();
            Map<String, ?> errors = reopenedDag.transformSchema(null, storage, options(TaskDto.SYNC_TYPE_MIGRATE));
            assertTrue(errors.isEmpty(), "第 " + round + " 次推演失败: " + errors);

            assertTableOrder(findSaved(JS_NODE, "table_a"),
                    Arrays.asList("id", "amount", "cdc_create_time", "cdc_update_time", "is_delete"),
                    Arrays.asList(1, 2, 3, 4, 5));
            assertTableOrder(findSaved(TARGET_NODE, "table_a"),
                    Arrays.asList("id", "amount", "cdc_create_time", "cdc_update_time", "is_delete"),
                    Arrays.asList(1, 2, 3, 4, 5));

            assertTableOrder(findSaved(JS_NODE, "table_b"),
                    Arrays.asList("code", "name", "status", "cdc_create_time", "cdc_update_time", "is_delete"),
                    Arrays.asList(1, 2, 3, 4, 5, 6));
            Schema targetB = findSaved(TARGET_NODE, "table_b");
            assertTableOrder(targetB,
                    Arrays.asList("code", "name", "status", "cdc_create_time", "cdc_update_time", "is_delete"),
                    Arrays.asList(1, 2, 3, 4, 5, 6));

            // 核验转 PDK TapTable（建表 SQL 消费边界）后的 pos 与字段顺序
            TapTable pdkTableB = PdkSchemaConvert.toPdk(targetB);
            List<String> pdkOrdered = pdkTableB.getNameFieldMap().entrySet().stream()
                    .sorted(java.util.Comparator.comparing(e -> e.getValue().getPos()))
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
            assertEquals(Arrays.asList("code", "name", "status", "cdc_create_time", "cdc_update_time", "is_delete"), pdkOrdered);
        }
    }

    @Test
    @DisplayName("单表 JS（增强 JS 与标准 JS）按 newFieldOrder 排序，未产生字段不补列，源表同名字段保留原位")
    void shouldApplyConfiguredOrderOnSingleTableJsNodesAndHandleEdgeCases() throws Exception {
        for (String nodeType : Arrays.asList("js_processor", "standard_js_processor")) {
            savedSchemas.clear();
            DAG dag = buildSyncDag(nodeType, "orders", "orders_target", TARGET_ORDER, null);
            String persistedJson = JsonUtil.toJsonUseJackson(dag.toDag());
            DAG reopened = DAG.build(JsonUtil.parseJsonUseJackson(persistedJson, Dag.class));
            reopened.setTaskId(taskId);
            reopened.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            assertEquals(TARGET_ORDER, ((JsProcessorNode) reopened.getNode(JS_NODE)).getNewFieldOrder());

            // 源表已有同名 is_delete 在第 2 列；JS 输出包含未列入清单的 extra_flag 及乱序的 cdc_update_time，且未产生 cdc_create_time
            Schema source = tableSchema("orders",
                    field("id", "INT", 1, true),
                    field("is_delete", "TINYINT", 2, false),
                    field("amount", "DECIMAL", 3, false));
            TapTable jsOutputTapTable = new TapTable("orders");
            jsOutputTapTable.add(tapField("id", "INT", 1, true));
            jsOutputTapTable.add(tapField("is_delete", "TINYINT", 2, false));
            jsOutputTapTable.add(tapField("amount", "DECIMAL", 3, false));
            jsOutputTapTable.add(tapField("cdc_update_time", "DATETIME", 4, false));
            jsOutputTapTable.add(tapField("extra_flag", "VARCHAR(16)", 5, false));

            DAGDataServiceImpl storage = syncStorage(reopened, source, jsOutputTapTable);
            Map<String, ?> errors = reopened.transformSchema(null, storage, options(TaskDto.SYNC_TYPE_SYNC));
            assertTrue(errors.isEmpty(), nodeType + " 推演失败: " + errors);

            // is_delete 保留第 2 位不动；cdc_create_time 未产生不补列；extra_flag 保留在清单字段之前；cdc_update_time 排在末尾
            List<String> expectedNames = Arrays.asList("id", "is_delete", "amount", "extra_flag", "cdc_update_time");
            assertTableOrder(findSaved(JS_NODE, "orders"), expectedNames, Arrays.asList(1, 2, 3, 4, 5));
            Schema target = findSaved(TARGET_NODE, "orders_target");
            assertTableOrder(target, expectedNames, Arrays.asList(1, 2, 3, 4, 5));
        }
    }

    @Test
    @DisplayName("多表边界与兼容：源表同名不动、未列入清单保序、空清单/旧任务默认末尾连续 pos、TAP-11390 目标手工排序优先")
    void shouldRespectBoundariesLegacyTasksAndTargetManualOrderOverride() throws Exception {
        // 1) 未配置 newFieldOrder 的旧任务：抽样表少列（pos=3,4,5）应用到 5 列表，新增列应自动落在 6,7,8 且按引擎保序顺序
        List<Schema> legacySources = Collections.singletonList(
                tableSchema("wide_table",
                        field("c1", "INT", 1, true),
                        field("c2", "VARCHAR(32)", 2, false),
                        field("c3", "VARCHAR(32)", 3, false),
                        field("c4", "VARCHAR(32)", 4, false),
                        field("c5", "VARCHAR(32)", 5, false))
        );
        List<MigrateJsResultVo> orderedCreatesWithSmallSamplePos = Arrays.asList(
                createOp("cdc_create_time", "DATETIME", 3),
                createOp("cdc_update_time", "DATETIME", 4),
                createOp("is_delete", "INT", 5)
        );
        DAG legacyDag = buildMigrateDag("migrate_js_processor", Collections.singletonList("wide_table"), null, null);
        DAGDataServiceImpl legacyStorage = migrateStorage(legacyDag, legacySources, orderedCreatesWithSmallSamplePos);
        Map<String, ?> legacyErrors = legacyDag.transformSchema(null, legacyStorage, options(TaskDto.SYNC_TYPE_MIGRATE));
        assertTrue(legacyErrors.isEmpty(), "旧任务推演失败: " + legacyErrors);
        assertTableOrder(findSaved(TARGET_NODE, "wide_table"),
                Arrays.asList("c1", "c2", "c3", "c4", "c5", "cdc_create_time", "cdc_update_time", "is_delete"),
                Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8));

        // 2) 目标节点已为 table_a 显式保存 TAP-11390 列序（is_delete 提前到第 1 列），table_b 未配置手工排序则沿用 JS 的 newFieldOrder
        savedSchemas.clear();
        List<Schema> multiSources = Arrays.asList(
                tableSchema("table_a", field("id", "INT", 1, true), field("amount", "DECIMAL", 2, false)),
                tableSchema("table_b", field("id", "INT", 1, true), field("is_delete", "TINYINT", 2, false), field("name", "VARCHAR(32)", 3, false))
        );
        List<MigrateJsResultVo> mixedCreates = Arrays.asList(
                createOp("cdc_update_time", "DATETIME", 3),
                createOp("extra_col", "VARCHAR(32)", 4),
                createOp("is_delete", "INT", 5),
                createOp("cdc_create_time", "DATETIME", 6)
        );
        List<Map<String, Object>> fieldsAfter = Collections.singletonList(Map.of(
                "tableName", "table_a",
                "fields", Arrays.asList(
                        Map.of("fieldName", "is_delete", "columnPosition", 1),
                        Map.of("fieldName", "id", "columnPosition", 2),
                        Map.of("fieldName", "amount", "columnPosition", 3),
                        Map.of("fieldName", "extra_col", "columnPosition", 4),
                        Map.of("fieldName", "cdc_update_time", "columnPosition", 5),
                        Map.of("fieldName", "cdc_create_time", "columnPosition", 6)
                )
        ));
        DAG overrideDag = buildMigrateDag("standard_migrate_js_processor", Arrays.asList("table_a", "table_b"), TARGET_ORDER, fieldsAfter);
        DAGDataServiceImpl overrideStorage = migrateStorage(overrideDag, multiSources, mixedCreates);
        Map<String, ?> overrideErrors = overrideDag.transformSchema(null, overrideStorage, options(TaskDto.SYNC_TYPE_MIGRATE));
        assertTrue(overrideErrors.isEmpty(), "目标排序覆盖推演失败: " + overrideErrors);

        // table_a 在 JS 节点输出按 newFieldOrder，但在目标节点以 TAP-11390 手工列序优先
        assertTableOrder(findSaved(JS_NODE, "table_a"),
                Arrays.asList("id", "amount", "extra_col", "cdc_create_time", "cdc_update_time", "is_delete"),
                Arrays.asList(1, 2, 3, 4, 5, 6));
        assertEquals(
                Arrays.asList("is_delete", "id", "amount", "extra_col", "cdc_update_time", "cdc_create_time"),
                fieldNames(findSaved(TARGET_NODE, "table_a")));

        // table_b 源表已有 is_delete 保留第 2 列；extra_col 未列入清单保留在前；新增 cdc_create_time -> cdc_update_time 排末尾
        assertTableOrder(findSaved(TARGET_NODE, "table_b"),
                Arrays.asList("id", "is_delete", "name", "extra_col", "cdc_create_time", "cdc_update_time"),
                Arrays.asList(1, 2, 3, 4, 5, 6));
    }

    @Test
    @DisplayName("配置 newFieldOrder 的多表任务在增量加列 DDL 推演后，新源列排在 JS 清单新增列之前")
    void shouldKeepConfiguredOrderAtTailAfterAddColumnDdl() throws Exception {
        DAG dag = buildMigrateDag("standard_migrate_js_processor", Collections.singletonList("table_a"), TARGET_ORDER, null);
        List<Field> sourceFields = new ArrayList<>(Arrays.asList(
                field("id", "INT", 1, true),
                field("amount", "DECIMAL", 2, false)
        ));
        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = taskDto(dag, TaskDto.SYNC_TYPE_MIGRATE);
        when(storage.getTaskId()).thenReturn(taskId);
        when(storage.getTaskById(anyString())).thenReturn(taskDto);
        when(storage.getTaskById(isNull())).thenReturn(taskDto);
        when(storage.getJsResult(anyString(), anyString(), any())).thenReturn(null);
        when(storage.getDataSource(eq(sourceConnectionId))).thenReturn(connection(sourceConnectionId, "MySQL"));
        when(storage.getDataSource(eq(targetConnectionId))).thenReturn(connection(targetConnectionId, "MySQL"));
        when(storage.loadSchema(any(), eq(new ObjectId(sourceConnectionId)), anyList(), any()))
                .thenAnswer(inv -> new ArrayList<>(Collections.singletonList(tableSchema("table_a", sourceFields.toArray(new Field[0])))));
        when(storage.loadSchema(any(), eq(new ObjectId(targetConnectionId)), anyList(), any()))
                .thenAnswer(inv -> new ArrayList<>());

        MetadataInstancesDto previousJsOutput = new MetadataInstancesDto();
        previousJsOutput.setName("table_a");
        previousJsOutput.setOriginalName("table_a");
        previousJsOutput.setAncestorsName("table_a");
        previousJsOutput.setFields(new ArrayList<>(Arrays.asList(
                field("id", "INT", 1, true),
                field("amount", "DECIMAL", 2, false),
                field("cdc_update_time", "DATETIME", 3, false),
                field("is_delete", "INT", 4, false),
                field("cdc_create_time", "DATETIME", 5, false))));
        when(storage.getSchemaByNodeAndTableName(eq(JS_NODE), eq("table_a"))).thenReturn(previousJsOutput);
        doAnswer(inv -> {
            List<Schema> schemas = inv.getArgument(2);
            Node<?> node = inv.getArgument(4);
            savedSchemas.put(node.getId(), schemas);
            return schemas;
        }).when(storage).createOrUpdateSchema(any(), any(), anyList(), any(), any());

        sourceFields.add(field("new_src_col", "VARCHAR(64)", 3, false));
        TapNewFieldEvent ddl = new TapNewFieldEvent().field(new TapField("new_src_col", "VARCHAR(64)"));
        ddl.setTableId("table_a");
        dag.filedDdlEvent(SOURCE_NODE, ddl);
        Map<String, ?> errors = dag.transformSchema(null, storage, options(TaskDto.SYNC_TYPE_MIGRATE));
        assertTrue(errors.isEmpty(), "增量 DDL 推演失败: " + errors);

        assertTableOrder(findSaved(TARGET_NODE, "table_a"),
                Arrays.asList("id", "amount", "new_src_col", "cdc_create_time", "cdc_update_time", "is_delete"),
                Arrays.asList(1, 2, 3, 4, 5, 6));
    }

    @Test
    @DisplayName("PR Review 回归：删列后分区键 partitionSet 正确重映射，上游 pos=0 字段不被提到第 1 列")
    void shouldPreservePartitionKeyAndZeroPosUpstreamFieldsThroughMigrateJsNode() throws Exception {
        // 1) 源表带分区列 pt_date(pos=4)，JS 删除 c1(pos=2) 并新增 cdc_update_time/cdc_create_time
        Schema partitionedSource = tableSchema("part_orders",
                field("id", "INT", 1, true),
                field("c1", "VARCHAR(32)", 2, false),
                field("amount", "DECIMAL(10,2)", 3, false),
                field("pt_date", "VARCHAR(16)", 4, false));
        partitionedSource.setPartitionSet(new java.util.HashSet<>(Collections.singletonList(4)));

        MigrateJsResultVo removeC1 = new MigrateJsResultVo("REMOVE", "c1", null, null);
        List<MigrateJsResultVo> jsOps = Arrays.asList(
                removeC1,
                createOp("cdc_update_time", "DATETIME", 5),
                createOp("cdc_create_time", "DATETIME", 6));

        DAG partDag = buildMigrateDag("standard_migrate_js_processor", Collections.singletonList("part_orders"),
                Arrays.asList("cdc_create_time", "cdc_update_time"), null);
        DAGDataServiceImpl partStorage = migrateStorage(partDag, Collections.singletonList(partitionedSource), jsOps);
        Map<String, ?> partErrors = partDag.transformSchema(null, partStorage, options(TaskDto.SYNC_TYPE_MIGRATE));
        assertTrue(partErrors.isEmpty(), "删列分区表推演失败: " + partErrors);

        Schema savedJs = findSaved(JS_NODE, "part_orders");
        assertTableOrder(savedJs,
                Arrays.asList("id", "amount", "pt_date", "cdc_create_time", "cdc_update_time"),
                Arrays.asList(1, 2, 3, 4, 5));
        assertEquals(Collections.singleton(3), savedJs.getPartitionSet());
        TapTable pdkFromJs = PdkSchemaConvert.toPdk(savedJs);
        assertTrue(Boolean.TRUE.equals(pdkFromJs.getNameFieldMap().get("pt_date").getPartitionKey()));
        assertFalse(Boolean.TRUE.equals(pdkFromJs.getNameFieldMap().get("cdc_create_time").getPartitionKey()));

        // 2) 上游节点在列表末尾追加 columnPosition=0 字段 add_date（模拟 MigrateAddDateFieldProcessorNode），不应被排到第 1 列
        savedSchemas.clear();
        Schema upstreamZeroPosSource = tableSchema("dated_orders",
                field("id", "INT", 1, true),
                field("amount", "DECIMAL(10,2)", 2, false),
                field("add_date", "DATETIME", 0, false));
        List<MigrateJsResultVo> createOps = Arrays.asList(
                createOp("cdc_update_time", "DATETIME", 3),
                createOp("cdc_create_time", "DATETIME", 4));
        DAG zeroPosDag = buildMigrateDag("standard_migrate_js_processor", Collections.singletonList("dated_orders"),
                Arrays.asList("cdc_create_time", "cdc_update_time"), null);
        DAGDataServiceImpl zeroPosStorage = migrateStorage(zeroPosDag, Collections.singletonList(upstreamZeroPosSource), createOps);
        Map<String, ?> zeroPosErrors = zeroPosDag.transformSchema(null, zeroPosStorage, options(TaskDto.SYNC_TYPE_MIGRATE));
        assertTrue(zeroPosErrors.isEmpty(), "上游 pos=0 推演失败: " + zeroPosErrors);

        assertTableOrder(findSaved(TARGET_NODE, "dated_orders"),
                Arrays.asList("id", "amount", "add_date", "cdc_create_time", "cdc_update_time"),
                Arrays.asList(1, 2, 3, 4, 5));
    }

    private DAGDataServiceImpl migrateStorage(DAG dag, List<Schema> sources, List<MigrateJsResultVo> jsResult) {
        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = taskDto(dag, TaskDto.SYNC_TYPE_MIGRATE);
        when(storage.getTaskId()).thenReturn(taskId);
        when(storage.getTaskById(anyString())).thenReturn(taskDto);
        when(storage.getTaskById(isNull())).thenReturn(taskDto);
        when(storage.getJsResult(anyString(), anyString(), any())).thenReturn(jsResult);
        when(storage.getDataSource(eq(sourceConnectionId))).thenReturn(connection(sourceConnectionId, "MySQL"));
        when(storage.getDataSource(eq(targetConnectionId))).thenReturn(connection(targetConnectionId, "MySQL"));
        when(storage.loadSchema(any(), eq(new ObjectId(sourceConnectionId)), anyList(), any()))
                .thenAnswer(inv -> sources.stream()
                        .map(s -> JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(s), Schema.class))
                        .collect(Collectors.toList()));
        when(storage.loadSchema(any(), eq(new ObjectId(targetConnectionId)), anyList(), any()))
                .thenAnswer(inv -> new ArrayList<>());
        doAnswer(inv -> {
            List<Schema> schemas = inv.getArgument(2);
            Node<?> node = inv.getArgument(4);
            savedSchemas.put(node.getId(), schemas);
            return schemas;
        }).when(storage).createOrUpdateSchema(any(), any(), anyList(), any(), any());
        return storage;
    }

    private DAGDataServiceImpl syncStorage(DAG dag, Schema source, TapTable jsTapTable) {
        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = taskDto(dag, TaskDto.SYNC_TYPE_SYNC);
        when(storage.getTaskId()).thenReturn(taskId);
        when(storage.getTaskById(anyString())).thenReturn(taskDto);
        when(storage.getTaskById(isNull())).thenReturn(taskDto);
        when(storage.loadTapTable(anyString(), anyString(), any())).thenReturn(jsTapTable);
        when(storage.getDefinitionByType(any())).thenReturn(new com.tapdata.tm.commons.schema.DataSourceDefinitionDto());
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

    private DAG buildMigrateDag(String jsType, List<String> tables, List<String> newFieldOrder, List<Map<String, Object>> targetFieldsAfter) {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("id", SOURCE_NODE);
        source.put("type", "database");
        source.put("name", "MySQL-Source");
        source.put("connectionId", sourceConnectionId);
        source.put("databaseType", "MySQL");
        source.put("migrateTableSelectType", "custom");
        source.put("tableNames", new ArrayList<>(tables));

        Map<String, Object> js = new LinkedHashMap<>();
        js.put("id", JS_NODE);
        js.put("type", jsType);
        js.put("name", "JS节点");
        js.put("script", "function process(record){ return record; }");
        if (newFieldOrder != null) {
            js.put("newFieldOrder", newFieldOrder);
        }

        Map<String, Object> target = new LinkedHashMap<>();
        target.put("id", TARGET_NODE);
        target.put("type", "database");
        target.put("name", "MySQL-Target");
        target.put("connectionId", targetConnectionId);
        target.put("databaseType", "MySQL");
        if (targetFieldsAfter != null) {
            target.put("fieldsAfter", targetFieldsAfter);
        }

        String json = JsonUtil.toJsonUseJackson(Map.of(
                "nodes", Arrays.asList(source, js, target),
                "edges", Arrays.asList(Map.of("source", SOURCE_NODE, "target", JS_NODE), Map.of("source", JS_NODE, "target", TARGET_NODE))
        ));
        DAG built = DAG.build(JsonUtil.parseJsonUseJackson(json, Dag.class));
        built.setTaskId(taskId);
        built.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        return built;
    }

    private DAG buildSyncDag(String jsType, String srcTable, String tgtTable, List<String> newFieldOrder, List<Map<String, Object>> targetFieldsAfter) {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("id", SOURCE_NODE);
        source.put("type", "table");
        source.put("name", srcTable);
        source.put("tableName", srcTable);
        source.put("connectionId", sourceConnectionId);
        source.put("databaseType", "MySQL");

        Map<String, Object> js = new LinkedHashMap<>();
        js.put("id", JS_NODE);
        js.put("type", jsType);
        js.put("name", "JS节点");
        js.put("script", "function process(record){ return record; }");
        if (newFieldOrder != null) {
            js.put("newFieldOrder", newFieldOrder);
        }

        Map<String, Object> target = new LinkedHashMap<>();
        target.put("id", TARGET_NODE);
        target.put("type", "table");
        target.put("name", tgtTable);
        target.put("tableName", tgtTable);
        target.put("connectionId", targetConnectionId);
        target.put("databaseType", "MySQL");
        if (targetFieldsAfter != null) {
            target.put("fieldsAfter", targetFieldsAfter);
        }

        String json = JsonUtil.toJsonUseJackson(Map.of(
                "nodes", Arrays.asList(source, js, target),
                "edges", Arrays.asList(Map.of("source", SOURCE_NODE, "target", JS_NODE), Map.of("source", JS_NODE, "target", TARGET_NODE))
        ));
        DAG built = DAG.build(JsonUtil.parseJsonUseJackson(json, Dag.class));
        built.setTaskId(taskId);
        built.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        return built;
    }

    private TaskDto taskDto(DAG dag, String syncType) {
        TaskDto dto = new TaskDto();
        dto.setId(taskId);
        dto.setName("js-new-field-order-it");
        dto.setSyncType(syncType);
        dto.setTransformTaskId(new ObjectId().toHexString());
        dto.setDag(dag);
        return dto;
    }

    private static DAG.Options options(String syncType) {
        DAG.Options options = new DAG.Options();
        options.setSyncType(syncType);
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

    private static MigrateJsResultVo createOp(String fieldName, String dataType, int pos) {
        TapField tf = tapField(fieldName, dataType, pos, false);
        return new MigrateJsResultVo("CREATE", fieldName, tf, null);
    }

    private static TapField tapField(String name, String dataType, int pos, boolean pk) {
        TapField tf = new TapField(name, dataType).pos(pos);
        tf.setPrimaryKey(pk);
        if (pk) {
            tf.setPrimaryKeyPos(1);
        }
        if ("DATETIME".equals(dataType)) {
            tf.setTapType(new TapDateTime());
        } else if ("INT".equals(dataType) || "TINYINT".equals(dataType) || "DECIMAL".equals(dataType)) {
            tf.setTapType(new TapNumber());
        } else {
            tf.setTapType(new TapString());
        }
        return tf;
    }

    private static Field field(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        if (pk) {
            f.setPrimaryKeyPosition(1);
        }
        return f;
    }

    private static Schema tableSchema(String tableName, Field... fields) {
        Schema s = new Schema();
        s.setName(tableName);
        s.setOriginalName(tableName);
        s.setAncestorsName(tableName);
        s.setDatabaseId(new ObjectId().toHexString());
        s.setFields(new ArrayList<>(Arrays.asList(fields)));
        return s;
    }

    private Schema findSaved(String nodeId, String tableName) {
        List<Schema> list = savedSchemas.get(nodeId);
        assertNotNull(list, "未找到节点保存的模型: " + nodeId);
        return list.stream()
                .filter(s -> tableName.equals(s.getOriginalName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("节点 " + nodeId + " 缺少表 " + tableName));
    }

    private static List<String> fieldNames(Schema schema) {
        List<Field> sorted = new ArrayList<>(schema.getFields());
        sorted.sort(java.util.Comparator.comparing(f -> f.getColumnPosition() == null ? Integer.MAX_VALUE : f.getColumnPosition()));
        return sorted.stream().filter(f -> !f.isDeleted()).map(Field::getFieldName).collect(Collectors.toList());
    }

    private static void assertTableOrder(Schema schema, List<String> expectedNames, List<Integer> expectedPositions) {
        List<Field> active = schema.getFields().stream().filter(f -> !f.isDeleted()).collect(Collectors.toList());
        assertEquals(expectedNames, active.stream().map(Field::getFieldName).collect(Collectors.toList()), "fields 列表顺序不符");
        assertEquals(expectedPositions, active.stream().map(Field::getColumnPosition).collect(Collectors.toList()), "columnPosition 顺序不符");
    }
}
