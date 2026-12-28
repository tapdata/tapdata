package com.tapdata.tm.dag;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.VirtualTargetNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.CustomProcessorNode;
import com.tapdata.tm.commons.dag.process.HuaweiDrsKafkaConvertorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.dag.process.script.ScriptDdlSchemaMerger;
import com.tapdata.tm.commons.dag.process.script.ScriptNewFieldOrderHelper;
import com.tapdata.tm.commons.dag.process.script.ScriptProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.testsupport.annotation.TmL1Lite;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * TM-02.3（tapdata/tapdata-baseit#9，PR 必跑，L1-lite 5 条原子用例：TM-02.3-16 ~ TM-02.3-20）：
 * 华为 DRS Kafka 转换器抽样推演、ScriptProcessNode（JS/StandardJS/Py/Custom）试运行转换与防环溯源、
 * ScriptNewFieldOrderHelper 新增列重排与 partitionSet 映射、ScriptDdlSchemaMerger 四类字段 DDL 叠加，
 * 以及连续多轮 DDL 的 lastSavedOutputSchema 兜底与单次消费隔离。
 */
@TmL1Lite
@Timeout(30)
@DisplayName("TM-02.3 华为 DRS 抽样与脚本节点推演/列序/DDL 叠加引擎（L1-lite）")
class ProcessorScriptAndSampleSchemaIT {

    // ==================== TM-02.3-16 ====================

    @Test
    @DisplayName("TM-02.3-16 HuaweiDrsKafkaConvertorNode 抽样推演采纳、预览跳过与空结果回退")
    void tm02_3_16_huaweiDrsKafkaConvertorSamplePreviewSkipAndFallback() throws Exception {
        ObjectId taskId = new ObjectId();
        ObjectId transformTaskId = new ObjectId();

        TableNode src = tableNode("src-drs", "kafka_drs_topic");
        Field srcId = field("id", "BIGINT", 1, true);
        srcId.setSourceDbType("Kafka");
        srcId.setComment("keep-origin-comment");
        Schema srcSchema = schema("kafka_drs_topic", srcId);
        srcSchema.setDatabaseId("db-1");
        srcSchema.setDatabase("drs_db");
        src.setOutputSchema(srcSchema);

        HuaweiDrsKafkaConvertorNode drs = new HuaweiDrsKafkaConvertorNode();
        drs.setId("drs-1");
        drs.setName("DRS-Conv");
        drs.setSampleSize(25);

        TableNode tgt = tableNode("tgt-drs", "orders_out");
        DAG dag = buildDag(List.of(src, drs, tgt), List.of(new Edge("src-drs", "drs-1"), new Edge("drs-1", "tgt-drs")));
        dag.setTaskId(taskId);

        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setName("drs-task");
        taskDto.setTransformTaskId(transformTaskId.toHexString());
        taskDto.setDag(dag);
        when(storage.getTaskById(taskId.toHexString())).thenReturn(taskDto);
        when(storage.getDefinitionByType("Kafka")).thenReturn(new DataSourceDefinitionDto());
        drs.setService(storage);

        Method loadSchemaMethod = HuaweiDrsKafkaConvertorNode.class.getDeclaredMethod("loadSchema", DAG.Options.class);
        loadSchemaMethod.setAccessible(true);

        // 1. options.isPreview() == true -> 返回 null 且不触发 loadTapTable 抽样任务
        DAG.Options previewOpt = new DAG.Options();
        previewOpt.setPreview(true);
        assertNull(loadSchemaMethod.invoke(drs, previewOpt));
        verify(storage, never()).loadTapTable(anyString(), anyString(), any());

        // 2. 非预览 -> 构造 SYNC_TYPE_DEDUCE_SCHEMA 截断子 DAG（附 VirtualTargetNode，源 TableNode.rows=sampleSize=25），转换并补齐 sourceDbType
        TapTable sampledTapTable = new TapTable("kafka_drs_topic");
        sampledTapTable.add(tapField("id", "BIGINT", 1, true));
        sampledTapTable.add(tapField("drs_op_type", "VARCHAR(16)", 2, false));
        ArgumentCaptor<TaskDto> sampleTaskCaptor = ArgumentCaptor.forClass(TaskDto.class);
        when(storage.loadTapTable(eq("drs-1"), anyString(), sampleTaskCaptor.capture())).thenReturn(sampledTapTable);

        DAG.Options normalOpt = new DAG.Options();
        normalOpt.setPreview(false);
        Schema sampledSchema = (Schema) loadSchemaMethod.invoke(drs, normalOpt);
        assertNotNull(sampledSchema);

        TaskDto dispatchedTask = sampleTaskCaptor.getValue();
        List<Node> sampleNodes = dispatchedTask.getDag().getNodes();
        TableNode sampleSrc = sampleNodes.stream()
                .filter(TableNode.class::isInstance)
                .map(TableNode.class::cast)
                .findFirst().orElseThrow();

        Map<String, Field> sampledFields = fieldMap(sampledSchema);
        assertAll("非预览构建截断抽样子 DAG 且保留既有列属性、为新增列补齐 sourceDbType",
                () -> assertEquals(TaskDto.SYNC_TYPE_DEDUCE_SCHEMA, dispatchedTask.getSyncType()),
                () -> assertEquals(3, sampleNodes.size(), "截断子 DAG 应为 src -> drs -> VirtualTargetNode（不含原 tgt）"),
                () -> assertTrue(sampleNodes.stream().anyMatch(VirtualTargetNode.class::isInstance)),
                () -> assertTrue(sampleNodes.stream().noneMatch(n -> "tgt-drs".equals(n.getId()))),
                () -> assertEquals(25, sampleSrc.getRows(), "源 TableNode.rows 必须等于 sampleSize"),
                () -> assertEquals("keep-origin-comment", sampledFields.get("id").getComment(), "既有列元数据必须保留"),
                () -> assertEquals("Kafka", sampledFields.get("drs_op_type").getSourceDbType(), "新增列必须补齐 sourceDbType")
        );

        // 3. mergeSchema 优先返回抽样 schema；为 null 时回退 super.mergeSchema
        assertSame(sampledSchema, drs.mergeSchema(List.of(srcSchema), sampledSchema, normalOpt));
        Schema fallback = drs.mergeSchema(List.of(srcSchema), null, normalOpt);
        assertEquals(List.of("id"), fallback.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()));
    }

    // ==================== TM-02.3-17 ====================

    @Test
    @DisplayName("TM-02.3-17 ScriptProcessNode（4 类脚本节点）试运行模型转换与 analyseFields 多跳防环溯源")
    void tm02_3_17_scriptProcessNodeLoadSchemaAndAnalyseFieldsCycleSafeLineage() throws Exception {
        // 1. 覆盖 4 类具体子类：JsProcessorNode / StandardJsProcessorNode / PyProcessNode / CustomProcessorNode
        List<ScriptProcessNode> variants = List.of(
                new JsProcessorNode(),
                new StandardJsProcessorNode(),
                new PyProcessNode(),
                new CustomProcessorNode()
        );
        Method loadSchemaMethod = ScriptProcessNode.class.getDeclaredMethod("loadSchema", DAG.Options.class);
        loadSchemaMethod.setAccessible(true);

        for (ScriptProcessNode scriptNode : variants) {
            scriptNode.setId("script-" + scriptNode.getClass().getSimpleName());
            // 注意 PyProcessNode 构造器 type 存在 TM-DEF-48，这里用其 @NodeType 避免无关序列化退化
            if (scriptNode instanceof PyProcessNode) {
                scriptNode.setType("python_processor");
            }
            scriptNode.setScript("function process(record) { var out = {}; out.step1 = record.src_col; out.final_alias = out.step1; return out; }");

            ObjectId taskId = new ObjectId();
            TableNode src = tableNode("src-1", "orders");
            Field orig = field("id", "BIGINT", 1, true);
            orig.setSourceDbType("MySQL");
            orig.setComment("origin-pk-comment");
            Schema srcSchema = schema("orders", orig);
            srcSchema.setDatabaseId("db-src");
            src.setOutputSchema(srcSchema);

            DAG dag = buildDag(List.of(src, scriptNode), List.of(new Edge("src-1", scriptNode.getId())));
            dag.setTaskId(taskId);

            DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(taskId);
            taskDto.setName("script-task");
            taskDto.setTransformTaskId(new ObjectId().toHexString());
            taskDto.setDag(dag);
            when(storage.getTaskById(taskId.toHexString())).thenReturn(taskDto);
            when(storage.getDefinitionByType("MySQL")).thenReturn(new DataSourceDefinitionDto());

            TapTable tapTable = new TapTable("orders");
            tapTable.add(tapField("id", "BIGINT", 1, true));
            tapTable.add(tapField("final_alias", "VARCHAR(64)", 2, false));
            when(storage.loadTapTable(eq(scriptNode.getId()), anyString(), any())).thenReturn(tapTable);
            scriptNode.setService(storage);

            Schema loaded = (Schema) loadSchemaMethod.invoke(scriptNode, new DAG.Options());
            assertNotNull(loaded, scriptNode.getClass().getSimpleName() + " 应返回转换后的 Schema");
            Map<String, Field> map = fieldMap(loaded);
            assertAll(scriptNode.getClass().getSimpleName() + " 转换保真与多跳溯源",
                    () -> assertEquals("origin-pk-comment", map.get("id").getComment(), "既有源列元数据必须保留"),
                    () -> assertEquals("MySQL", map.get("final_alias").getSourceDbType(), "新增列必须补齐 sourceDbType"),
                    () -> assertEquals("src_col", map.get("final_alias").getOriginalFieldName(), "多跳赋值应溯源至 src_col"),
                    () -> assertEquals("src_col", map.get("final_alias").getPreviousFieldName())
            );
        }

        // 2. 验证 analyseFields 在存在环状赋值（a -> b -> a）时依赖 visitedFieldNames 安全终止不死循环
        JsProcessorNode cycleNode = new JsProcessorNode();
        cycleNode.setId("js-cycle");
        cycleNode.setScript("function process(record) { var r = {}; r.a = record.b; r.b = record.a; return r; }");
        Schema cyclicSchema = schema("orders", field("a", "VARCHAR(16)", 1, false));
        TapTable emptySourceTable = new TapTable("orders");
        emptySourceTable.setNameFieldMap(new java.util.LinkedHashMap<>());
        Method analyseMethod = ScriptProcessNode.class.getDeclaredMethod("analyseFields", Schema.class, TapTable.class);
        analyseMethod.setAccessible(true);
        analyseMethod.invoke(cycleNode, cyclicSchema, emptySourceTable);
        assertEquals("b", cyclicSchema.getFields().get(0).getOriginalFieldName(),
                "环状映射 a->b->a 经 visitedFieldNames 防环（b->a->b 再次遇 b 终止）后应安全停止于 b 且不死循环");
    }

    // ==================== TM-02.3-18 ====================

    @Test
    @DisplayName("TM-02.3-18 ScriptNewFieldOrderHelper 新增列末尾有序重排、上游 pos<=0 保持与 partitionSet 重映射")
    void tm02_3_18_scriptNewFieldOrderTailReorderAndPartitionSetRemap() {
        // 输入有效字段：id, existing_tail（已有同名列，不应移到末尾）, pt_date(原 pos=4)
        Field id = field("id", "BIGINT", 1, true);
        Field existingTail = field("existing_tail", "VARCHAR(16)", 2, false);
        Field upstreamZeroPos = field("upstream_zero", "DATETIME", 0, false); // pos<=0 保留在原槽位
        Field unlistedNew = field("unlisted_new", "VARCHAR(32)", 3, false);
        Field ptDate = field("pt_date", "VARCHAR(16)", 4, false);
        Field newB = field("new_b", "DATETIME", 5, false);
        Field newA = field("new_a", "DATETIME", 6, false);
        Field deletedNew = field("deleted_in_order", "INT", 7, false);
        deletedNew.setDeleted(true);

        Schema output = schema("orders", id, existingTail, upstreamZeroPos, unlistedNew, ptDate, newB, newA, deletedNew);
        output.setPartitionSet(new LinkedHashSet<>(Set.of(4))); // pt_date 原位置为 4

        List<String> inputActiveNames = List.of("id", "existing_tail", "upstream_zero", "pt_date");
        // 清单含重复项、前后空格、源已有同名列、已删列、未产生列
        List<String> rawOrder = Arrays.asList(" new_a ", "existing_tail", "new_a", "not_produced", "deleted_in_order", "new_b", "   ");

        ScriptNewFieldOrderHelper.applyNewFieldOrder(output, inputActiveNames, rawOrder);

        List<String> actualNames = output.getFields().stream().map(Field::getFieldName).collect(Collectors.toList());
        List<Integer> actualPositions = output.getFields().stream().map(Field::getColumnPosition).collect(Collectors.toList());

        assertAll("新增列重排规则、未产生不补列、pos<=0 不越位、1..N 连续重编与 partitionSet 映射",
                () -> assertEquals(
                        List.of("id", "existing_tail", "upstream_zero", "unlisted_new", "pt_date", "deleted_in_order", "new_a", "new_b"),
                        actualNames),
                () -> assertEquals(List.of(1, 2, 3, 4, 5, 6, 7, 8), actualPositions),
                () -> assertFalse(actualNames.contains("not_produced"), "未产生列绝不补列"),
                () -> assertEquals(Set.of(5), output.getPartitionSet(), "pt_date 新位置为 5，partitionSet 必须同步重映射为 {5}")
        );
    }

    // ==================== TM-02.3-19 ====================

    @Test
    @DisplayName("TM-02.3-19 ScriptDdlSchemaMerger 四类字段级 DDL 叠加、脚本改型保护与索引联动")
    void tm02_3_19_scriptDdlSchemaMergerFourFieldDdlTypesAndScriptConvertProtection() {
        // 1. TapNewFieldEvent：追加新列；当输入缺该新列时返回 null
        Schema prev = schema("orders",
                field("id", "INT", 1, true),
                field("js_only_col", "DATETIME", 2, false));
        Schema inputWithNew = schema("orders",
                field("id", "INT", 1, true),
                field("col_new", "VARCHAR(32)", 2, false));
        TapNewFieldEvent addEvent = new TapNewFieldEvent().field(new TapField("col_new", "VARCHAR(32)"));
        Schema afterAdd = ScriptDdlSchemaMerger.applyDdlOnPrevious(inputWithNew, prev, addEvent);
        assertEquals(List.of("id", "js_only_col", "col_new"),
                afterAdd.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()));

        TapNewFieldEvent missingInInput = new TapNewFieldEvent().field(new TapField("ghost_col", "INT"));
        assertNull(ScriptDdlSchemaMerger.applyDdlOnPrevious(inputWithNew, prev, missingInInput),
                "源输入模型缺新增列时必须返回 null 触发回退");

        // 2. TapAlterFieldAttributesEvent：不复活脚本已删列；未改型字段刷新 dataTypeTemp；脚本已改型字段（convertedByScript=true）保留脚本类型
        Field unalteredInPrev = field("amount", "DECIMAL(10,2)", 1, false);
        unalteredInPrev.setDataTypeTemp("DECIMAL(10,2)");
        Field scriptConvertedInPrev = field("price_str", "VARCHAR(64)", 2, false);
        scriptConvertedInPrev.setOriginalFieldName("price");
        scriptConvertedInPrev.setDataTypeTemp("VARCHAR(64)");
        Schema prevForAlter = schema("orders", unalteredInPrev, scriptConvertedInPrev);

        Field inputAmount = field("amount", "DECIMAL(18,4)", 1, false);
        Field inputPrice = field("price", "DECIMAL(18,4)", 2, false);
        Field inputDeletedByScript = field("dropped_by_js", "VARCHAR(128)", 3, false);
        Schema inputForAlter = schema("orders", inputAmount, inputPrice, inputDeletedByScript);

        // 2a. 未经脚本改型 -> 刷新 dataType 与 dataTypeTemp
        TapAlterFieldAttributesEvent alterUnconverted = new TapAlterFieldAttributesEvent()
                .fieldName("amount")
                .dataType(new ValueChange<>("DECIMAL(10,2)", "DECIMAL(18,4)"));
        Schema outAlter1 = ScriptDdlSchemaMerger.applyDdlOnPrevious(inputForAlter, prevForAlter, alterUnconverted);
        Field outAmount = fieldMap(outAlter1).get("amount");
        assertEquals("DECIMAL(18,4)", outAmount.getDataType());
        assertEquals("DECIMAL(18,4)", outAmount.getDataTypeTemp(), "必须刷新 dataTypeTemp 防止回滚");

        // 2b. 已被脚本从 DECIMAL(10,2) 改为 VARCHAR(64) -> convertedByScript=true，保留脚本类型不被 DDL 覆盖
        TapAlterFieldAttributesEvent alterConverted = new TapAlterFieldAttributesEvent()
                .fieldName("price")
                .dataType(new ValueChange<>("DECIMAL(10,2)", "DECIMAL(18,4)"));
        Schema outAlter2 = ScriptDdlSchemaMerger.applyDdlOnPrevious(inputForAlter, prevForAlter, alterConverted);
        assertEquals("VARCHAR(64)", fieldMap(outAlter2).get("price_str").getDataType(),
                "convertedByScript=true 时必须保留脚本类型不被源 DDL 覆盖");

        // 2c. 脚本已删列的属性变更 -> 不复活该列
        TapAlterFieldAttributesEvent alterDeletedByJs = new TapAlterFieldAttributesEvent()
                .fieldName("dropped_by_js")
                .dataType(new ValueChange<>("VARCHAR(64)", "VARCHAR(128)"));
        Schema outAlter3 = ScriptDdlSchemaMerger.applyDdlOnPrevious(inputForAlter, prevForAlter, alterDeletedByJs);
        assertNull(fieldMap(outAlter3).get("dropped_by_js"), "脚本已删列不得因属性变更而复活");

        // 3. TapAlterFieldNameEvent：优先按 originalFieldName 匹配并同步改写索引列
        Field renamedByJs = field("biz_code", "VARCHAR(32)", 1, false);
        renamedByJs.setOriginalFieldName("raw_code");
        Schema prevForRename = schema("orders", field("id", "INT", 1, true), renamedByJs);
        prevForRename.setIndices(new ArrayList<>(List.of(index("idx_raw_code", false, "raw_code"))));

        Schema inputForRename = schema("orders", field("id", "INT", 1, true), field("new_code", "VARCHAR(32)", 2, false));
        TapAlterFieldNameEvent renameEvent = new TapAlterFieldNameEvent();
        renameEvent.setNameChange(new ValueChange<>("raw_code", "new_code"));
        Schema outRename = ScriptDdlSchemaMerger.applyDdlOnPrevious(inputForRename, prevForRename, renameEvent);
        assertAll("TapAlterFieldNameEvent 优先按 originalFieldName 替换并同步改写索引列",
                () -> assertNotNull(fieldMap(outRename).get("new_code")),
                () -> assertNull(fieldMap(outRename).get("biz_code")),
                () -> assertEquals(1, outRename.getIndices().size()),
                () -> assertEquals("new_code", outRename.getIndices().get(0).getColumns().get(0).getColumnName())
        );

        // 4. TapDropFieldEvent：删除字段并自动剔除依赖该列的失效索引
        Schema prevForDrop = schema("orders", field("id", "INT", 1, true), field("drop_col", "INT", 2, false));
        prevForDrop.setIndices(new ArrayList<>(List.of(
                index("idx_valid", false, "id"),
                index("idx_broken", false, "drop_col"))));
        TapDropFieldEvent dropEvent = new TapDropFieldEvent().fieldName("drop_col");
        Schema outDrop = ScriptDdlSchemaMerger.applyDdlOnPrevious(
                schema("orders", field("id", "INT", 1, true)), prevForDrop, dropEvent);
        assertAll("TapDropFieldEvent 删列并剔除失效索引",
                () -> assertNull(fieldMap(outDrop).get("drop_col")),
                () -> assertEquals(1, outDrop.getIndices().size()),
                () -> assertEquals("idx_valid", outDrop.getIndices().get(0).getIndexName())
        );
    }

    // ==================== TM-02.3-20 ====================

    @Test
    @DisplayName("TM-02.3-20 ScriptProcessNode 连续多轮 DDL 的 lastSavedOutputSchema 兜底与表名/单次消费隔离")
    void tm02_3_20_scriptProcessNodeConsecutiveDdlLastSavedFallbackAndOneShotIsolation() throws Exception {
        // 1. ScriptDdlSchemaMerger#isDdlTable：优先 ancestorsName 否则 originalName
        Schema renamedTableInput = schema("ods_orders", field("id", "INT", 1, true));
        renamedTableInput.setAncestorsName("src_orders");
        TapNewFieldEvent matchAncestors = new TapNewFieldEvent();
        matchAncestors.setTableId("src_orders");
        TapNewFieldEvent mismatchRenamed = new TapNewFieldEvent();
        mismatchRenamed.setTableId("ods_orders");
        assertTrue(ScriptDdlSchemaMerger.isDdlTable(renamedTableInput, matchAncestors));
        assertFalse(ScriptDdlSchemaMerger.isDdlTable(renamedTableInput, mismatchRenamed),
                "存在 ancestorsName 时必须仅匹配 ancestorsName");

        Schema noAncestorsInput = schema("plain_orders", field("id", "INT", 1, true));
        noAncestorsInput.setAncestorsName(null);
        TapNewFieldEvent matchOriginal = new TapNewFieldEvent();
        matchOriginal.setTableId("plain_orders");
        assertTrue(ScriptDdlSchemaMerger.isDdlTable(noAncestorsInput, matchOriginal));

        // 2. 连续多轮 DDL：第 1 轮从 DAGDataServiceImpl#getMetadata 兜底，经 saveSchema 记入 lastSavedOutputSchema；
        //    快照清空 outputSchema 后第 2 轮从 lastSavedOutputSchema 兜底保留第 1 轮新增列与脚本列；
        //    单次 mergeSchema 消费后清空 pendingFieldDdlEvent，且非字段级 DDL（TapCreateTableEvent）被忽略
        ObjectId taskId = new ObjectId();
        TableNode src = tableNode("src-20", "src_orders");
        src.setOutputSchema(schema("src_orders", field("id", "INT", 1, true)));

        JsProcessorNode js = new JsProcessorNode();
        js.setId("js-20");
        js.setName("JS-20");
        DAG dag = buildDag(List.of(src, js), List.of(new Edge("src-20", "js-20")));
        dag.setTaskId(taskId);

        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setName("ddl-consecutive");
        taskDto.setTransformTaskId(new ObjectId().toHexString());
        taskDto.setDag(dag);
        when(storage.getTaskById(taskId.toHexString())).thenReturn(taskDto);
        when(storage.loadTapTable(anyString(), anyString(), any())).thenReturn(null); // 触发 trialRunUnavailable=true

        MetadataInstancesDto initialJsMeta = new MetadataInstancesDto();
        initialJsMeta.setName("ods_orders");
        initialJsMeta.setOriginalName("ods_orders");
        initialJsMeta.setAncestorsName("src_orders");
        initialJsMeta.setFields(new ArrayList<>(List.of(
                field("id", "INT", 1, true),
                field("js_tag", "VARCHAR(16)", 2, false))));
        when(storage.getMetadata("PN_js-20")).thenReturn(initialJsMeta);
        when(storage.createOrUpdateSchema(any(), any(), anyList(), any(), any()))
                .thenAnswer(inv -> inv.getArgument(2));
        js.setService(storage);

        // 触发一次 loadSchema 使 trialRunUnavailable = true
        Method loadSchemaMethod = ScriptProcessNode.class.getDeclaredMethod("loadSchema", DAG.Options.class);
        loadSchemaMethod.setAccessible(true);
        assertNull(loadSchemaMethod.invoke(js, new DAG.Options()));

        // 非字段级 DDL（TapCreateTableEvent）被 fieldDdlEvent 忽略，不设置 pendingFieldDdlEvent
        TapCreateTableEvent nonFieldDdl = new TapCreateTableEvent();
        nonFieldDdl.setTableId("src_orders");
        js.fieldDdlEvent(nonFieldDdl);
        Schema inputOnlyId = schema("ods_orders", field("id", "INT", 1, true));
        inputOnlyId.setAncestorsName("src_orders");
        Schema afterNonField = js.mergeSchema(List.of(inputOnlyId), null, new DAG.Options());
        assertEquals(List.of("id"), afterNonField.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()),
                "非字段级 DDL 被忽略时应直接返回输入模型");

        // 表名不匹配时返 null 回退输入模型
        TapNewFieldEvent wrongTableDdl = new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(16)"));
        wrongTableDdl.setTableId("unrelated_table");
        js.fieldDdlEvent(wrongTableDdl);
        Schema inputWithCol1 = schema("ods_orders", field("id", "INT", 1, true), field("col1", "VARCHAR(16)", 2, false));
        inputWithCol1.setAncestorsName("src_orders");
        Schema afterWrongTable = js.mergeSchema(List.of(inputWithCol1), null, new DAG.Options());
        assertEquals(List.of("id", "col1"), afterWrongTable.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()),
                "非本表 DDL 应回退输入模型");

        // 第 1 轮合法字段 DDL（加 col1）-> 回落 getMetadata("PN_js-20") 保留 js_tag 并追加 col1
        TapNewFieldEvent ddl1 = new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(16)"));
        ddl1.setTableId("src_orders");
        js.fieldDdlEvent(ddl1);
        Schema round1 = js.mergeSchema(List.of(inputWithCol1), null, new DAG.Options());
        assertEquals(List.of("id", "js_tag", "col1"),
                round1.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()));

        // 消费后 pendingFieldDdlEvent 已清空：紧接着不发新 DDL 直接 mergeSchema 应返回输入模型
        Schema afterConsumed = js.mergeSchema(List.of(inputWithCol1), null, new DAG.Options());
        assertEquals(List.of("id", "col1"),
                afterConsumed.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()),
                "单次 mergeSchema 消费后必须清空 pendingFieldDdlEvent");

        // 模拟 saveSchema 记入 lastSavedOutputSchema，随后快照清空 outputSchema
        Method saveSchemaMethod = ScriptProcessNode.class.getDeclaredMethod(
                "saveSchema", java.util.Collection.class, String.class, Schema.class, DAG.Options.class);
        saveSchemaMethod.setAccessible(true);
        saveSchemaMethod.invoke(js, List.of("src-20"), "js-20", round1, new DAG.Options());
        js.setOutputSchema(null);

        // 第 2 轮合法字段 DDL（加 col2）-> 回落 lastSavedOutputSchema，保留第 1 轮 col1 与 js_tag 并追加 col2
        Schema inputWithCol2 = schema("ods_orders",
                field("id", "INT", 1, true),
                field("col1", "VARCHAR(16)", 2, false),
                field("col2", "INT", 3, false));
        inputWithCol2.setAncestorsName("src_orders");
        TapNewFieldEvent ddl2 = new TapNewFieldEvent().field(new TapField("col2", "INT"));
        ddl2.setTableId("src_orders");
        js.fieldDdlEvent(ddl2);
        Schema round2 = js.mergeSchema(List.of(inputWithCol2), null, new DAG.Options());
        assertEquals(List.of("id", "js_tag", "col1", "col2"),
                round2.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()),
                "快照清空 outputSchema 后必须由 lastSavedOutputSchema 兜底，不丢失首轮 col1 与脚本列 js_tag");
    }

    private static Schema schema(String name, Field... fields) {
        Schema s = new Schema();
        s.setName(name);
        s.setOriginalName(name);
        s.setAncestorsName(name);
        List<Field> list = new ArrayList<>();
        for (Field f : fields) {
            f.setTableName(name);
            list.add(f);
        }
        s.setFields(list);
        return s;
    }

    private static Field field(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setId("f-" + name + "-" + pos);
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        return f;
    }

    private static TapField tapField(String name, String dataType, int pos, boolean pk) {
        TapField tf = new TapField(name, dataType).pos(pos);
        tf.setPrimaryKey(pk);
        if (pk) {
            tf.setPrimaryKeyPos(1);
        }
        if ("BIGINT".equals(dataType) || "INT".equals(dataType)) {
            tf.setTapType(new TapNumber());
        } else {
            tf.setTapType(new TapString());
        }
        return tf;
    }

    private static TableIndex index(String name, boolean unique, String... columns) {
        TableIndex idx = new TableIndex();
        idx.setIndexName(name);
        idx.setUnique(unique);
        List<TableIndexColumn> cols = new ArrayList<>();
        for (int i = 0; i < columns.length; i++) {
            TableIndexColumn c = new TableIndexColumn();
            c.setColumnName(columns[i]);
            c.setColumnPosition(i + 1);
            cols.add(c);
        }
        idx.setColumns(cols);
        return idx;
    }

    private static TableNode tableNode(String id, String tableName) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setTableName(tableName);
        return node;
    }

    private static DAG buildDag(List<Node> nodes, List<Edge> edges) {
        Dag raw = new Dag();
        raw.setNodes(nodes);
        raw.setEdges(edges);
        return DAG.build(raw);
    }

    private static Map<String, Field> fieldMap(Schema schema) {
        return schema.getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, Function.identity(), (a, b) -> a));
    }
}
