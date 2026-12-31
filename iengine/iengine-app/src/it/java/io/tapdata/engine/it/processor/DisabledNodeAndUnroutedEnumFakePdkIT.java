package io.tapdata.engine.it.processor;

import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.AggregationProcessorNode;
import com.tapdata.tm.commons.dag.process.UnionProcessorNode;
import com.tapdata.tm.commons.dag.process.script.py.MigratePyProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.NodeTypeEnum;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.11 Fake-PDK 零外库 PR 必跑集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09-11-01}: 禁用加工节点切 {@code HazelcastBlank} 全量与增量零损耗透传（Strict XFAIL 锁定 {@code delayHandler} NPE）；</li>
 *   <li>{@code ENG-09-11-02}: 未路由枚举 {@code UNION_PROCESSOR} 与 {@code AGGREGATION_PROCESSOR} 安全落入 {@code HazelcastBlank} 透传；</li>
 *   <li>{@code ENG-09-11-03}: 未路由枚举 {@code PYTHON_PROCESS} 与 {@code MIGRATE_PYTHON_PROCESS} 路由失配 NPE 锁定与正向对照；</li>
 *   <li>{@code ENG-09-11-04}: 多节点复合加工链 Fake-PDK 全量增量 I/U/D {@code before}/{@code after} 保真与多表迁移一致生效。</li>
 * </ol>
 */
@EngineFakePdk
class DisabledNodeAndUnroutedEnumFakePdkIT {

    @Test
    @DisplayName("ENG-09-11-01 禁用加工节点切 HazelcastBlank 全量与增量零损耗透传（Strict XFAIL 锁定 delayHandler NPE）")
    void shouldPassthroughWithoutFilteringWhenProcessorDisabled() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine", "com.hazelcast.jet")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("eng0911_01");
            String table = pair.table();

            pair.source()
                    .seedBatchRow(table, row(1, "keep_one"))
                    .seedBatchRow(table, row(2, "must_not_be_filtered"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-eng0911-01-disabled-rf",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addRowFilter("rf-disabled", "retain", "record.id != 2")
                    .disableLastNode()
                    .build();

            Node<?> rfNode = task.getDag().getNode("rf-disabled");
            assertNotNull(rfNode, "DAG 中应存在 rf-disabled 节点");
            assertTrue(rfNode.isDisabled(), "disableLastNode() 应设置 disabled=true");
            assertTrue(rfNode.disabledNode(), "disableLastNode() 应写入 attrs[\"disabled\"]=true 使 disabledNode() 为 true");

            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String[] startedTaskId = new String[1];

            ItAssertions.expectKnownDefect(
                    "tapdata/tapdata-baseit#183/ENG-DEF-01",
                    "禁用加工节点创建 HazelcastBlank 后 HazelcastBaseNode.init 跳过 doInit 导致 delayHandler 为 null，首条事件入队抛 NPE",
                    Throwable.class,
                    observed -> matchesDelayHandlerNpe(observed, logs, h, startedTaskId[0]),
                    () -> {
                        TaskFixture.prepareCustom(
                                h.runtime(),
                                task,
                                List.of(pair.sourceSpec(), pair.targetSpec()),
                                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, fields))));
                        String taskId = h.runtime().submitTask(task);
                        startedTaskId[0] = taskId;
                        h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING, TaskDto.STATUS_ERROR, "runError");
                        h.runtime().awaitSyncStage(taskId, "CDC", 60);

                        // 禁用节点不应执行原过滤逻辑，全量 2 条记录应零损耗透传
                        pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
                        assertEquals("keep_one", pair.target().targetRow(table, 1).get("name"));
                        assertEquals("must_not_be_filtered", pair.target().targetRow(table, 2).get("name"));

                        // 增量 I/U/D 均应零损耗透传
                        pair.source()
                                .emitInsert(table, row(3, "cdc_three"))
                                .emitUpdate(table, row(2, "must_not_be_filtered"), row(2, "cdc_two_v2"))
                                .emitDelete(table, row(1, "keep_one"));

                        pair.target().awaitTargetRowValue(table, 3, "name", "cdc_three", Duration.ofSeconds(30));
                        pair.target().awaitTargetRowValue(table, 2, "name", "cdc_two_v2", Duration.ofSeconds(30));
                        pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
                        assertNull(pair.target().targetRow(table, 1), "删除的 id=1 应从目标端移除");

                        h.stopCleanly(taskId);
                    });

            // 同步记录 HazelcastBlank 未透传 nodes/edges 导致 isomorphism 被重置为 false 的观测结果
            if (startedTaskId[0] != null) {
                Map<String, Object> taskDoc = h.runtime().getTask(startedTaskId[0]);
                Object isomorphism = taskDoc != null ? taskDoc.get("isomorphism") : null;
                System.out.println("[ENG-09-11-01][OBSERVATION] taskId=" + startedTaskId[0]
                        + ", status=" + (taskDoc != null ? taskDoc.get("status") : "null")
                        + ", isomorphism=" + isomorphism);
            }
        }
    }

    @Test
    @DisplayName("ENG-09-11-02 未路由枚举 UNION_PROCESSOR 与 AGGREGATION_PROCESSOR 安全落入 HazelcastBlank 透传")
    void shouldRouteUnionAndAggregationProcessorsToHazelcastBlankAndPassthrough() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            UnionProcessorNode unionNode = new UnionProcessorNode();
            unionNode.setId("union-proc-1");
            unionNode.setName("union-proc-1");
            assertEquals(NodeTypeEnum.UNION_PROCESSOR.type, unionNode.getType());
            verifyUnroutedNodePassthrough(h, "eng0911_02_union", unionNode);

            AggregationProcessorNode aggNode = new AggregationProcessorNode();
            aggNode.setId("agg-proc-1");
            aggNode.setName("agg-proc-1");
            assertEquals(NodeTypeEnum.AGGREGATION_PROCESSOR.type, aggNode.getType());
            verifyUnroutedNodePassthrough(h, "eng0911_02_agg", aggNode);
        }
    }

    @Test
    @DisplayName("ENG-09-11-03 未路由枚举 PYTHON_PROCESS 与 MIGRATE_PYTHON_PROCESS 路由失配 NPE 锁定与正向对照")
    void shouldLockPythonNodeRoutingMismatchNpeAndVerifyExplicitTypeControl() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine", "com.hazelcast.jet")) {
            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);

            // 1. 默认无参 PyProcessNode() 误传中文名 "Python节点"，NodeTypeEnum.get 返回 null 触发 switch NPE
            EngineFeatureHarness.FakePdkPair pyPair = h.fakePdkToFakePdk("eng0911_03_py");
            String pyTable = pyPair.table();
            pyPair.source().seedBatchRow(pyTable, row(1, "py_default"));

            PyProcessNode defaultPyNode = new PyProcessNode();
            defaultPyNode.setId("py-default-1");
            defaultPyNode.setName("py-default-1");
            assertEquals("Python节点", defaultPyNode.getType(), "PyProcessNode 无参构造当前返回中文名 Python节点");
            assertNull(NodeTypeEnum.get(defaultPyNode.getType()), "NodeTypeEnum.get(\"Python节点\") 应为 null");

            TaskDto pyTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-eng0911-03-py-default",
                            pyPair.sourceSpec().id, pyTable,
                            pyPair.targetSpec().id, pyTable)
                    .addNode(defaultPyNode)
                    .build();

            String[] pyTaskId = new String[1];
            ItAssertions.expectKnownDefect(
                    "tapdata/tapdata-baseit#183/ENG-DEF-02",
                    "PyProcessNode 无参构造误传中文名 Python节点，导致反序列化/推演失配或 createNode 未判空 switch(nodeTypeEnum) 抛 NPE",
                    Throwable.class,
                    observed -> matchesCreateProcessorNpe(observed, logs, h, pyTaskId[0])
                            || matchesPyDefaultSchemaMismatch(observed, logs, h, pyTaskId[0]),
                    () -> {
                        TaskFixture.prepareCustom(
                                h.runtime(),
                                pyTask,
                                List.of(pyPair.sourceSpec(), pyPair.targetSpec()),
                                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(pyTable, fields))));
                        pyTaskId[0] = h.runtime().submitTask(pyTask);
                        h.runtime().awaitTaskStatus(pyTaskId[0], 60, TaskDto.STATUS_RUNNING, TaskDto.STATUS_ERROR, "runError");
                        h.runtime().awaitSyncStage(pyTaskId[0], "CDC", 60);
                        pyPair.target().awaitTargetRowCount(pyTable, 1, Duration.ofSeconds(30));
                        h.stopCleanly(pyTaskId[0]);
                    });

            // 2. 默认无参 MigratePyProcessNode() 为 "migrate_python_processor"，与 NodeTypeEnum("migrate_python_process") 拼写失配
            EngineFeatureHarness.FakePdkPair migPyPair = h.fakePdkToFakePdk("eng0911_03_migpy");
            String migPyTable = migPyPair.table();
            migPyPair.source().seedBatchRow(migPyTable, row(1, "mig_py_default"));

            MigratePyProcessNode defaultMigPyNode = new MigratePyProcessNode();
            defaultMigPyNode.setId("mig-py-default-1");
            defaultMigPyNode.setName("mig-py-default-1");
            assertEquals("migrate_python_processor", defaultMigPyNode.getType());
            assertEquals("migrate_python_process", NodeTypeEnum.MIGRATE_PYTHON_PROCESS.type);
            assertNull(NodeTypeEnum.get(defaultMigPyNode.getType()),
                    "NodeTypeEnum.get(\"migrate_python_processor\") 应因拼写失配返回 null");

            TaskDto migPyTask = TaskDtoBuilder.migratePipeline(
                            h.newObjectIdHex(), "it-eng0911-03-migpy-default",
                            migPyPair.sourceSpec().id, migPyPair.targetSpec().id, List.of(migPyTable))
                    .addNode(defaultMigPyNode)
                    .build();

            String[] migPyTaskId = new String[1];
            ItAssertions.expectKnownDefect(
                    "tapdata/tapdata-baseit#183/ENG-DEF-02",
                    "MigratePyProcessNode(migrate_python_processor) 与 NodeTypeEnum(migrate_python_process) 拼写失配，createNode 未判空 switch 抛 NPE",
                    Throwable.class,
                    observed -> matchesCreateProcessorNpe(observed, logs, h, migPyTaskId[0]),
                    () -> {
                        TaskFixture.prepareCustom(
                                h.runtime(),
                                migPyTask,
                                List.of(migPyPair.sourceSpec(), migPyPair.targetSpec()),
                                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(migPyTable, fields))));
                        migPyTaskId[0] = h.runtime().submitTask(migPyTask);
                        h.runtime().awaitTaskStatus(migPyTaskId[0], 60, TaskDto.STATUS_RUNNING, TaskDto.STATUS_ERROR, "runError");
                        h.runtime().awaitSyncStage(migPyTaskId[0], "CDC", 60);
                        migPyPair.target().awaitTargetRowCount(migPyTable, 1, Duration.ofSeconds(30));
                        h.stopCleanly(migPyTaskId[0]);
                    });

            // 3. 正向对照组：显式指定 type="python_processor"，命中 NodeTypeEnum.PYTHON_PROCESS 并安全落入 HazelcastBlank 透传
            PyProcessNode explicitPyNode = new PyProcessNode(NodeTypeEnum.PYTHON_PROCESS.type);
            explicitPyNode.setId("py-explicit-1");
            explicitPyNode.setName("py-explicit-1");
            assertEquals("python_processor", explicitPyNode.getType());
            verifyUnroutedNodePassthrough(h, "eng0911_03_py_ok", explicitPyNode);
        }
    }

    @Test
    @DisplayName("ENG-09-11-04 多节点复合加工链 Fake-PDK 全量增量 I/U/D 保真与多表迁移一致生效")
    void shouldPreserveCdcBeforeAfterAndMultiTableConsistencyInCompositeChains() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            // 1. 单表复合加工链：RowFilter + FieldAddDel + FieldRename + StandardJs
            EngineFeatureHarness.FakePdkPair syncPair = h.fakePdkToFakePdk("eng0911_04_sync");
            String syncTable = syncPair.table();
            registerCompositeTable(syncPair.source(), syncTable);
            registerCompositeTable(syncPair.target(), syncTable);

            syncPair.source()
                    .seedBatchRow(syncTable, compositeRow(1, "alice", "secret_1", "tag_a"))
                    .seedBatchRow(syncTable, compositeRow(2, "bob_drop", "secret_2", "tag_b"))
                    .seedBatchRow(syncTable, compositeRow(3, "charlie", "secret_3", "tag_c"));

            TaskDto syncTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-eng0911-04-sync-chain",
                            syncPair.sourceSpec().id, syncTable,
                            syncPair.targetSpec().id, syncTable)
                    .addRowFilter("rf-1", "retain", "record.id != 2")
                    .addFieldAddDel("fad-1", false, List.of(TaskDtoBuilder.fieldOp("REMOVE", "drop_me", null, null)))
                    .addFieldRename("fr-1", Map.of("old_tag", "new_tag"), "")
                    .addStandardJs("js-1", "record.name = String(record.name).toUpperCase(); return record;")
                    .build();

            List<Field> syncFields = compositeTableFields();
            String syncTaskId = h.prepareAndStartCdc(syncPair, syncTask, syncFields);

            // 全量校验
            syncPair.target().awaitTargetRowCount(syncTable, 2, Duration.ofSeconds(30));
            Map<String, Object> r1 = syncPair.target().targetRow(syncTable, 1);
            assertNotNull(r1);
            assertEquals("ALICE", r1.get("name"));
            assertEquals("tag_a", r1.get("new_tag"));
            assertFalse(r1.containsKey("drop_me"), "FieldAddDel 应删除 drop_me 字段");
            assertFalse(r1.containsKey("old_tag"), "FieldRename 应改名 old_tag -> new_tag");
            assertNull(syncPair.target().targetRow(syncTable, 2), "RowFilter 应过滤 id=2");

            // 增量 INSERT / UPDATE / DELETE 校验 before/after 保真
            syncPair.source()
                    .emitInsert(syncTable, compositeRow(4, "dave", "secret_4", "tag_d"))
                    .emitInsert(syncTable, compositeRow(2, "bob_drop_cdc", "secret_2b", "tag_b2"))
                    .emitUpdate(syncTable,
                            compositeRow(1, "alice", "secret_1", "tag_a"),
                            compositeRow(1, "alice_v2", "secret_1_v2", "tag_a_v2"))
                    .emitDelete(syncTable, compositeRow(3, "charlie", "secret_3", "tag_c"));

            syncPair.target().awaitTargetRowValue(syncTable, 4, "name", "DAVE", Duration.ofSeconds(30));
            syncPair.target().awaitTargetRowValue(syncTable, 1, "name", "ALICE_V2", Duration.ofSeconds(30));
            syncPair.target().awaitTargetRowCount(syncTable, 2, Duration.ofSeconds(30));

            Map<String, Object> r1Updated = syncPair.target().targetRow(syncTable, 1);
            assertEquals("tag_a_v2", r1Updated.get("new_tag"));
            assertFalse(r1Updated.containsKey("drop_me"));
            assertNull(syncPair.target().targetRow(syncTable, 2), "CDC 中 id=2 仍应被 RowFilter 过滤");
            assertNull(syncPair.target().targetRow(syncTable, 3), "CDC DELETE 的 id=3 应被目标端删除");

            // 核验写入目标端的 TapUpdateRecordEvent / TapDeleteRecordEvent 保留 before/after 语义
            List<TapRecordEvent> written = syncPair.target().writtenRecords();
            TapUpdateRecordEvent updateEv = written.stream()
                    .filter(TapUpdateRecordEvent.class::isInstance)
                    .map(TapUpdateRecordEvent.class::cast)
                    .filter(e -> e.getAfter() != null && "1".equals(String.valueOf(e.getAfter().get("id"))))
                    .findFirst()
                    .orElse(null);
            assertNotNull(updateEv, "目标端应收到 id=1 的 TapUpdateRecordEvent");
            assertEquals("ALICE_V2", updateEv.getAfter().get("name"));
            assertEquals("tag_a_v2", updateEv.getAfter().get("new_tag"));
            if (updateEv.getBefore() != null) {
                assertEquals("1", String.valueOf(updateEv.getBefore().get("id")));
            }

            TapDeleteRecordEvent deleteEv = written.stream()
                    .filter(TapDeleteRecordEvent.class::isInstance)
                    .map(TapDeleteRecordEvent.class::cast)
                    .filter(e -> e.getBefore() != null && "3".equals(String.valueOf(e.getBefore().get("id"))))
                    .findFirst()
                    .orElse(null);
            assertNotNull(deleteEv, "目标端应收到 id=3 的 TapDeleteRecordEvent 且保留 before 主键");

            h.stopCleanly(syncTaskId);

            // 2. 多表迁移复合链：TableRename + MigrateFieldRename + StandardMigrateJs
            EngineFeatureHarness.FakePdkPair migPair = h.fakePdkToFakePdk("eng0911_04_mig");
            String t1 = migPair.table() + "_t1";
            String t2 = migPair.table() + "_t2";
            String targetT1 = "mig_" + t1;
            String targetT2 = "mig_" + t2;

            registerUpperCaseTable(migPair.source(), t1);
            registerUpperCaseTable(migPair.source(), t2);
            registerLowerCaseTable(migPair.target(), targetT1);
            registerLowerCaseTable(migPair.target(), targetT2);

            migPair.source()
                    .seedBatchRow(t1, upperRow(1, "alpha"))
                    .seedBatchRow(t2, upperRow(10, "beta"));

            Operation lowerOp = new Operation(null, null, "toLowerCase");
            TaskDto migTask = TaskDtoBuilder.migratePipeline(
                            h.newObjectIdHex(), "it-eng0911-04-mig-chain",
                            migPair.sourceSpec().id, migPair.targetSpec().id, List.of(t1, t2))
                    .addTableRename("tr-1", "mig_", "", null, null)
                    .addMigrateFieldRename("mfr-1", lowerOp, List.of())
                    .addStandardJs("mjs-1",
                            "if (record.user_name != null) { record.user_name = 'js_' + String(record.user_name).toUpperCase(); } return record;")
                    .build();

            List<Field> upperFields = upperTableFields();
            String migTaskId = h.prepareAndStartCdc(
                    migPair.sourceSpec(),
                    migPair.targetSpec(),
                    migTask,
                    List.of(
                            TaskFixture.TableModelSpec.table(t1, upperFields),
                            TaskFixture.TableModelSpec.table(t2, upperFields)));

            migPair.target().awaitTargetRowValue(targetT1, 1, "user_name", "js_ALPHA", Duration.ofSeconds(30));
            migPair.target().awaitTargetRowValue(targetT2, 10, "user_name", "js_BETA", Duration.ofSeconds(30));

            // 多表增量一致性校验
            migPair.source()
                    .emitInsert(t1, upperRow(2, "gamma"))
                    .emitUpdate(t2, upperRow(10, "beta"), upperRow(10, "beta_v2"));

            migPair.target().awaitTargetRowValue(targetT1, 2, "user_name", "js_GAMMA", Duration.ofSeconds(30));
            migPair.target().awaitTargetRowValue(targetT2, 10, "user_name", "js_BETA_V2", Duration.ofSeconds(30));
            assertEquals(2L, migPair.target().targetRowCount(targetT1));
            assertEquals(1L, migPair.target().targetRowCount(targetT2));

            h.stopCleanly(migTaskId);
        }
    }

    private static void verifyUnroutedNodePassthrough(
            EngineFeatureHarness h, String prefix, Node<?> processorNode) {
        EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk(prefix);
        String table = pair.table();

        pair.source()
                .seedBatchRow(table, row(1, "alpha"))
                .seedBatchRow(table, row(2, "beta"));

        TaskDto task = TaskDtoBuilder.syncPipeline(
                        h.newObjectIdHex(), "it-" + prefix,
                        pair.sourceSpec().id, table,
                        pair.targetSpec().id, table)
                .addNode(processorNode)
                .build();

        List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
        String taskId = h.prepareAndStartCdc(pair, task, fields);

        // 全量零损耗透传
        pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
        assertEquals("alpha", pair.target().targetRow(table, 1).get("name"));
        assertEquals("beta", pair.target().targetRow(table, 2).get("name"));

        // 增量 I/U/D 零损耗透传
        pair.source()
                .emitInsert(table, row(3, "gamma"))
                .emitUpdate(table, row(1, "alpha"), row(1, "alpha_v2"))
                .emitDelete(table, row(2, "beta"));

        pair.target().awaitTargetRowValue(table, 1, "name", "alpha_v2", Duration.ofSeconds(30));
        pair.target().awaitTargetRowValue(table, 3, "name", "gamma", Duration.ofSeconds(30));
        pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
        assertNull(pair.target().targetRow(table, 2), "删除的 id=2 应从目标端移除");
        assertTrue(h.tm().getErrorEvents(taskId).isEmpty(),
                "未路由节点 " + processorNode.getType() + " 落入 HazelcastBlank 不应产生任何错误事件");

        h.stopCleanly(taskId);
    }

    private static boolean matchesDelayHandlerNpe(
            Throwable observed, LogCapture logs, EngineFeatureHarness h, String taskId) {
        StringBuilder evidence = new StringBuilder();
        appendThrowableChain(evidence, observed);
        if (taskId != null) {
            evidence.append(' ').append(h.tm().getErrorEvents(taskId));
        }
        logs.events().forEach(e -> {
            if (e.message() != null) {
                evidence.append(' ').append(e.message());
            }
            if (e.throwableMessage() != null) {
                evidence.append(' ').append(e.throwableMessage());
            }
        });
        String text = evidence.toString();
        return text.contains("NullPointerException")
                && (text.contains("delayHandler")
                || text.contains("HazelcastProcessorBaseNode")
                || text.contains("HazelcastBlank")
                || text.contains("enqueue"));
    }

    private static boolean matchesCreateProcessorNpe(
            Throwable observed, LogCapture logs, EngineFeatureHarness h, String taskId) {
        StringBuilder evidence = new StringBuilder();
        appendThrowableChain(evidence, observed);
        if (taskId != null) {
            evidence.append(' ').append(h.tm().getErrorEvents(taskId));
        }
        logs.events().forEach(e -> {
            if (e.message() != null) {
                evidence.append(' ').append(e.message());
            }
            if (e.throwableMessage() != null) {
                evidence.append(' ').append(e.throwableMessage());
            }
        });
        String text = evidence.toString();
        return text.contains("CREATE_PROCESSOR_FAILED")
                || (text.contains("NullPointerException") && text.contains("HazelcastTaskService"))
                || (text.contains("NullPointerException") && text.contains("NodeTypeEnum"));
    }

    private static boolean matchesPyDefaultSchemaMismatch(
            Throwable observed, LogCapture logs, EngineFeatureHarness h, String taskId) {
        StringBuilder evidence = new StringBuilder();
        appendThrowableChain(evidence, observed);
        if (taskId != null) {
            evidence.append(' ').append(h.tm().getErrorEvents(taskId));
        }
        logs.events().forEach(e -> {
            if (e.message() != null) {
                evidence.append(' ').append(e.message());
            }
            if (e.throwableMessage() != null) {
                evidence.append(' ').append(e.throwableMessage());
            }
        });
        String text = evidence.toString();
        return text.contains("py-default-1") && text.contains("schema cannot be empty");
    }

    private static void appendThrowableChain(StringBuilder sb, Throwable t) {
        Throwable cur = t;
        int depth = 0;
        while (cur != null && depth++ < 10) {
            sb.append(' ').append(cur.getClass().getName()).append(':').append(cur.getMessage());
            for (StackTraceElement ste : cur.getStackTrace()) {
                sb.append(' ').append(ste.getClassName()).append('.').append(ste.getMethodName());
                if (sb.length() > 32768) {
                    return;
                }
            }
            cur = cur.getCause();
        }
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static Map<String, Object> compositeRow(int id, String name, String dropMe, String oldTag) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        m.put("drop_me", dropMe);
        m.put("old_tag", oldTag);
        return m;
    }

    private static Map<String, Object> upperRow(int id, String userName) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("USER_NAME", userName);
        return m;
    }

    private static void registerCompositeTable(FakePdkHub.Endpoint ep, String tableName) {
        TapTable t = new TapTable(tableName);
        t.add(pkIntField("id"));
        t.add(strField("name"));
        t.add(strField("drop_me"));
        t.add(strField("old_tag"));
        t.add(strField("new_tag"));
        ep.withTable(t);
    }

    private static void registerUpperCaseTable(FakePdkHub.Endpoint ep, String tableName) {
        TapTable t = new TapTable(tableName);
        t.add(pkIntField("id"));
        t.add(strField("USER_NAME"));
        ep.withTable(t);
    }

    private static void registerLowerCaseTable(FakePdkHub.Endpoint ep, String tableName) {
        TapTable t = new TapTable(tableName);
        t.add(pkIntField("id"));
        t.add(strField("user_name"));
        ep.withTable(t);
    }

    private static TapField pkIntField(String name) {
        TapField f = new TapField(name, "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        f.setPrimaryKey(true);
        return f;
    }

    private static TapField strField(String name) {
        return new TapField(name, "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
    }

    private static List<Field> compositeTableFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2),
                TaskFixture.field("drop_me", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3),
                TaskFixture.field("old_tag", "STRING", "{\"type\":10,\"bytes\":65535}", false, 4)
        );
    }

    private static List<Field> upperTableFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("USER_NAME", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2)
        );
    }
}
