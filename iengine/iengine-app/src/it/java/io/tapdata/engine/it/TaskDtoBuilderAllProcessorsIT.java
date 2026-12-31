package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnwindModel;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.CacheLookupProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.UnwindProcessNode;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验收 {@link TaskDtoBuilder} 全部 17 类产品处理节点 + 高级特性构建器的序列化保真与零外库真引擎执行。
 */
@EngineFakePdk
class TaskDtoBuilderAllProcessorsIT {

    @Test
    @DisplayName("全 17 类产品处理节点与高级特性构建器 DAG 往返序列化 100% 保真")
    void shouldBuildAndRoundTripAllProcessorNodesAndAdvancedOptions() {
        String srcConn = new ObjectId().toHexString();
        String tgtConn = new ObjectId().toHexString();

        // 1. Sync 管线覆盖全部单表加工节点
        FieldProcessorNode.Script calcScript = new FieldProcessorNode.Script();
        calcScript.setField("total");
        calcScript.setScript("record.a + record.b");
        CacheLookupProcessorNode.JoinSettings lookupSetting = new CacheLookupProcessorNode.JoinSettings();
        lookupSetting.setCacheKey("id");
        lookupSetting.setSourceKey("id");

        TaskDto syncTask = TaskDtoBuilder.syncPipeline(new ObjectId().toHexString(), "all-sync-nodes",
                        srcConn, "t_src", tgtConn, "t_tgt")
                .addFieldRename("n-rename", Map.of("old_col", "new_col"), "")
                .addFieldAddDel("n-adddel", false, List.of(TaskDtoBuilder.fieldOp("REMOVE", "drop_me", null, null)))
                .addFieldEdit("n-edit", List.of(TaskDtoBuilder.fieldOp("RENAME", "a", "b", null)))
                .addFieldModType("n-modtype", Map.of("price", "Double"))
                .addFieldCalc("n-calc", List.of(calcScript))
                .addTypeFilter("n-typefilter", List.of("BLOB"))
                .addDateProcess("n-date", List.of("DATETIME"), true, 8)
                .addDateField("n-adddate", "sync_ts")
                .addRowFilter("n-filter", "retain", "record.id > 0")
                .addStandardJs("n-stdjs", "return record;")
                .addEnhancedJs("n-enhjs", "return record;")
                .addCacheLookup("n-cache", "cache-1", List.of(lookupSetting), "return record;")
                .addCustomProcessor("n-custom", "custom-tpl-1", "return record;", Map.of("k", "v"))
                .addHuaweiDrsConvertor("n-drs", "kafka", "mysql")
                .addUnwind("n-unwind", "items", UnwindModel.FLATTEN, true, "_")
                .disableLastNode()
                .build();

        String syncJson = JsonUtil.toJsonUseJackson(syncTask.getDag().toDag());
        DAG syncRoundTrip = DAG.build(JsonUtil.parseJsonUseJackson(syncJson, Dag.class));
        Set<String> syncTypes = syncRoundTrip.getNodes().stream().map(Node::getType).collect(Collectors.toSet());
        for (String expected : List.of(
                "field_rename_processor", "field_add_del_processor", "field_processor",
                "field_mod_type_processor", "field_calc_processor", "field_mod_type_filter_processor",
                "date_processor", "add_date_field_processor", "row_filter_processor",
                "standard_js_processor", "js_processor", "cache_lookup_processor",
                "custom_processor", "huawei_drs_kafka_convertor", "unwind_processor")) {
            assertTrue(syncTypes.contains(expected), "Sync DAG 缺少节点类型: " + expected);
        }
        Node<?> disabledNode = syncRoundTrip.getNode("n-unwind");
        assertTrue(disabledNode.isDisabled(), "disableLastNode 应保留 disabled=true");
        assertTrue(disabledNode.disabledNode(), "disableLastNode 应同时写入 attrs[\"disabled\"]=true 使 disabledNode() 返回 true");

        // 2. Migrate 管线覆盖全部多表迁移节点 + 动态表/停机加表/分区双开关/跳过错误事件
        TaskDto migrateTask = TaskDtoBuilder.migratePipeline(new ObjectId().toHexString(), "all-migrate-nodes",
                        srcConn, tgtConn, List.of("t1", "t2"))
                .addTableRename("m-tname", "pre_", "_suf", null, null)
                .addMigrateFieldRename("m-frename", new Operation(), List.of())
                .addTypeFilter("m-typefilter", List.of("TEXT"))
                .addDateProcess("m-date", List.of("TIMESTAMP"), false, 2)
                .addDateField("m-adddate", "etl_time")
                .addStandardJs("m-stdjs", "return record;")
                .addEnhancedJs("m-enhjs", "return record;")
                .addMigrateUnion("m-union", "merged_all")
                .build();
        TaskDtoBuilder.configureDynamicExpressionTable(migrateTask, "^t_.*", true, "All");
        TaskDtoBuilder.configureLdpNewTables(migrateTask, List.of("t3", "t4"));
        TaskDtoBuilder.configurePartitionSync(migrateTask, true, true);
        TaskDtoBuilder.configureSkipErrorEvent(migrateTask,
                TaskDto.SkipErrorEvent.ErrorMode.SkipData,
                TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 100L, null);

        String migJson = JsonUtil.toJsonUseJackson(migrateTask.getDag().toDag());
        DAG migRoundTrip = DAG.build(JsonUtil.parseJsonUseJackson(migJson, Dag.class));
        Set<String> migTypes = migRoundTrip.getNodes().stream().map(Node::getType).collect(Collectors.toSet());
        for (String expected : List.of(
                "table_rename_processor", "migrate_field_rename_processor", "migrate_field_mod_type_filter_processor",
                "migrate_date_processor", "migrate_add_date_field_processor", "standard_migrate_js_processor",
                "migrate_js_processor", "migrate_union_processor")) {
            assertTrue(migTypes.contains(expected), "Migrate DAG 缺少节点类型: " + expected);
        }
        DatabaseNode srcNode = (DatabaseNode) migRoundTrip.getNode(TaskDtoBuilder.SOURCE_NODE_ID);
        assertEquals("expression", srcNode.getMigrateTableSelectType());
        assertEquals("^t_.*", srcNode.getTableExpression());
        assertTrue(Boolean.TRUE.equals(srcNode.getEnableDynamicTable()));
        assertTrue(Boolean.TRUE.equals(srcNode.getSyncSourcePartitionTableEnable()));
        assertEquals(List.of("t3", "t4"), migrateTask.getLdpNewTables());
        assertEquals("SkipData", migrateTask.getSkipErrorEvent().getErrorMode());

        // 3. Join 双流任务往返
        JoinProcessorNode.JoinExpression expr = new JoinProcessorNode.JoinExpression();
        expr.setLeft("id");
        expr.setRight("user_id");
        expr.setExpression("=");
        TaskDto joinTask = TaskDtoBuilder.buildJoinTask(new ObjectId().toHexString(), "join-task",
                srcConn, "users", srcConn, "orders", tgtConn, "wide_orders",
                JoinProcessorNode.JOIN_TYPE_LEFT, List.of(expr), false);
        assertNotNull(joinTask.getDag().getNode("join-node"));
        assertEquals("join_processor", joinTask.getDag().getNode("join-node").getType());
    }

    @Test
    @DisplayName("Fake-PDK 零外库真引擎执行复合加工链：RowFilter 过滤 + StandardJs 改值")
    void shouldExecuteProcessorPipelineOnFakePdkEngine() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("pipe");
            String table = pair.table();

            pair.source()
                    .seedBatchRow(table, row(1, "keep_one"))
                    .seedBatchRow(table, row(2, "drop_two"))
                    .seedBatchRow(table, row(3, "keep_three"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fake-pdk-pipeline",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addRowFilter("rf-1", "retain", "record.id != 2")
                    .addStandardJs("js-1", "record.name = String(record.name).toUpperCase(); return record;")
                    .build();

            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            assertEquals("KEEP_ONE", pair.target().targetRow(table, 1).get("name"));
            assertNull(pair.target().targetRow(table, 2), "RowFilter 应滤除 id=2");
            assertEquals("KEEP_THREE", pair.target().targetRow(table, 3).get("name"));

            // 增量实时经过 RowFilter + StandardJs
            pair.source()
                    .emitInsert(table, row(4, "cdc_pass"))
                    .emitInsert(table, row(2, "cdc_drop_again"));
            pair.target().awaitTargetRowValue(table, 4, "name", "CDC_PASS", Duration.ofSeconds(30));
            assertNull(pair.target().targetRow(table, 2));

            h.stopCleanly(taskId);
        }
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
