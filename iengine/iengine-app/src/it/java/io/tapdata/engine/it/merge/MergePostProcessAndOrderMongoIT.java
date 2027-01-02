package io.tapdata.engine.it.merge;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.DirectDbVerifiers;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.NodeControlLayer;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderControllerExCode_21;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.util.ProcessAfterMergeUtil;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.enablePreImage;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.mainFields;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.registerExtraCleanups;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.startMergeTask;
import static io.tapdata.engine.it.merge.MergeJoinKeyAndWriteAmpMongoIT.subFields;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-11.2 MongoDB 载体后置加工拆节点与全量顺序模式集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-11-2-10}（种子 {@code ENG-08-06}）：{@code Merge -> StandardJs -> Target} 全量+增量保真
 *       （经 {@link ProcessAfterMergeUtil#handleDagWhenProcessAfterMerge} 自动拆节点）；</li>
 *   <li>{@code ENG-11-2-11}（种子 {@code ENG-08-06}）：{@code Merge -> FieldRename -> RowFilter -> Target} 全量+增量保真；</li>
 *   <li>{@code ENG-11-2-15}：{@code MAIN_TABLE_FIRST_MERGE_MODE} 与 {@code SUB_TABLE_FIRST_MERGE_MODE} 双模式全量顺序与结果一致；</li>
 *   <li>{@code ENG-11-2-16}（锁定 {@code TAP-13717}）：{@code SUB_TABLE_FIRST_MERGE_MODE} 不重置重启时
 *       {@link SnapshotOrderController#create} 丢弃 {@code mergeTableNode} 导致 {@code flush()} 误写
 *       {@code MAIN_TABLE_FIRST_MERGE_MODE}，重启抛出 {@code 21009}。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#192}.</p>
 */
@EngineMongoL1
class MergePostProcessAndOrderMongoIT {

    @Test
    @DisplayName("ENG-11-2-10 (ENG-08-06): 合并后置 JS 节点 (Merge -> StandardJs -> Target) 全量+增量保真")
    void shouldExecutePostMergeJsTransformAcrossSnapshotAndCdc() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_10");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertOne(new Document("id", 1).append("name", "alice"));
            src.collection(subColl).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-10-post-merge-js",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);

            JsProcessorNode jsNode = new JsProcessorNode();
            jsNode.setId("post-merge-js");
            jsNode.setName("post-merge-js");
            jsNode.setScript("function process(record, context) {"
                    + " if (record.name != null) { record.upper_name = String(record.name).toUpperCase(); }"
                    + " if (record.profile && record.profile.city) { record.summary = record.name + '@' + record.profile.city; }"
                    + " return record; }");
            insertProcessorsAfterMerge(task, List.of(jsNode));

            // 验证 ProcessAfterMergeUtil 会为 Merge 后置加工链自动插入中间 tpv 节点
            List<TableNode> tpvNodes = ProcessAfterMergeUtil.handleDagWhenProcessAfterMerge(task);
            assertEquals(1, tpvNodes.size(), "ProcessAfterMergeUtil 应为 Merge->JS->Target 自动追加 1 个中间 tpv 节点");
            String tpvColl = tpvNodes.get(0).getTableName();
            h.onClose(() -> tgt.dropCollection(tpvColl));

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                return d1 != null
                        && "ALICE".equals(d1.getString("upper_name"))
                        && "alice@shanghai".equals(d1.getString("summary"));
            }, "全量阶段 Merge -> StandardJs 应生成 upper_name 与 summary");

            // 增量修改子表 city，验证 post-merge JS 重新计算 summary
            src.collection(subColl).updateOne(Filters.eq("sub_id", 10), Updates.set("city", "hangzhou"));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                return d1 != null && "alice@hangzhou".equals(d1.getString("summary"));
            }, "增量阶段子表更新应经后置 JS 同步刷新 summary=alice@hangzhou");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-11 (ENG-08-06): 合并后置字段改名与行过滤 (Merge -> FieldRename -> RowFilter -> Target) 全量+增量保真")
    void shouldExecutePostMergeRenameAndRowFilterAcrossSnapshotAndCdc() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_11");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            DirectDbVerifiers.DirectMongoVerifier src = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgt = pair.targetMongo();
            registerExtraCleanups(h, src, tgt, mainColl, subColl, tgtColl);

            enablePreImage(src, mainColl);
            enablePreImage(src, subColl);

            src.collection(mainColl).insertMany(List.of(
                    new Document("id", 1).append("name", "keep_alice"),
                    new Document("id", 2).append("name", "drop_bob")
            ));
            src.collection(subColl).insertMany(List.of(
                    new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"),
                    new Document("sub_id", 20).append("user_id", 2).append("city", "beijing")
            ));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-11-post-merge-rename-filter",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);

            FieldRenameProcessorNode renameNode = new FieldRenameProcessorNode();
            renameNode.setId("post-merge-rename");
            renameNode.setName("post-merge-rename");
            renameNode.setFieldsNameTransform("");
            renameNode.setOperations(List.of(TaskDtoBuilder.fieldOp("RENAME", "name", "display_name", null)));

            RowFilterProcessorNode filterNode = new RowFilterProcessorNode();
            filterNode.setId("post-merge-filter");
            filterNode.setName("post-merge-filter");
            filterNode.setAction("retain");
            filterNode.setExpression("record.id != 2");

            insertProcessorsAfterMerge(task, List.of(renameNode, filterNode));
            List<TableNode> tpvNodes = ProcessAfterMergeUtil.handleDagWhenProcessAfterMerge(task);
            assertEquals(1, tpvNodes.size());
            String tpvColl = tpvNodes.get(0).getTableName();
            h.onClose(() -> tgt.dropCollection(tpvColl));

            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgt.findFirstByField(tgtColl, "id", 1);
                return d1 != null && "keep_alice".equals(d1.getString("display_name"))
                        && !d1.containsKey("name");
            }, "全量阶段 FieldRename 应将 name 改名为 display_name");
            assertNull(tgt.findFirstByField(tgtColl, "id", 2), "RowFilter 应过滤掉 id=2");

            // 增量新增 id=3，验证后置改名+过滤生效
            src.collection(mainColl).insertOne(new Document("id", 3).append("name", "keep_charlie"));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d3 = tgt.findFirstByField(tgtColl, "id", 3);
                return d3 != null && "keep_charlie".equals(d3.getString("display_name"));
            }, "增量 id=3 应经 FieldRename 与 RowFilter 写入目标");
            assertNull(tgt.findFirstByField(tgtColl, "id", 2));

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-15: MAIN_TABLE_FIRST_MERGE_MODE 与 SUB_TABLE_FIRST_MERGE_MODE 全量顺序与最终合并结果一致")
    void shouldRespectMainTableFirstVsSubTableFirstSnapshotOrderModes() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            // 1. 验证 MAIN_TABLE_FIRST_MERGE_MODE 顺序为 [main] -> [sub]
            EngineFeatureHarness.DbPair pair1 = h.mongoToMongo("eng112_15_mf");
            String main1 = pair1.table() + "_main";
            String sub1 = pair1.table() + "_sub";
            String tgt1 = pair1.table() + "_tgt";
            registerExtraCleanups(h, pair1.sourceMongo(), pair1.targetMongo(), main1, sub1, tgt1);
            enablePreImage(pair1.sourceMongo(), main1);
            enablePreImage(pair1.sourceMongo(), sub1);
            pair1.sourceMongo().collection(main1).insertOne(new Document("id", 1).append("name", "alice"));
            pair1.sourceMongo().collection(sub1).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));

            TaskDto mainFirstTask = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-15-main-first",
                    pair1.sourceSpec().id, main1,
                    pair1.sourceSpec().id, sub1,
                    pair1.targetSpec().id, tgt1,
                    "id", "user_id", "profile", false);
            ((MergeTableNode) TaskDtoBuilder.findNode(mainFirstTask, "merge-processor-node"))
                    .setMergeMode(MergeTableNode.MAIN_TABLE_FIRST_MERGE_MODE);

            SnapshotOrderController mfCtrl = SnapshotOrderService.getInstance().addController(mainFirstTask);
            try {
                List<NodeControlLayer> mfLayers = mfCtrl.getSnapshotOrderList();
                assertEquals("merge-main-src", mfLayers.get(0).getNodeControllers().get(0).getNode().getId(),
                        "MAIN_TABLE_FIRST 首层必须为主表");
                assertEquals("merge-sub-src", mfLayers.get(1).getNodeControllers().get(0).getNode().getId(),
                        "MAIN_TABLE_FIRST 次层必须为子表");
            } finally {
                SnapshotOrderService.getInstance().removeController(mainFirstTask.getId().toHexString());
            }

            String mfTaskId = startMergeTask(h, pair1, mainFirstTask,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(main1, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(sub1, subFields()))));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d = pair1.targetMongo().findFirstByField(tgt1, "id", 1);
                return d != null && d.get("profile") instanceof Document p && "shanghai".equals(p.getString("city"));
            }, "MAIN_TABLE_FIRST 合并结果应收敛");
            h.stopCleanly(mfTaskId);

            // 2. 验证 SUB_TABLE_FIRST_MERGE_MODE 顺序为 [sub] -> [main]
            EngineFeatureHarness.DbPair pair2 = h.mongoToMongo("eng112_15_sf");
            String main2 = pair2.table() + "_main";
            String sub2 = pair2.table() + "_sub";
            String tgt2 = pair2.table() + "_tgt";
            registerExtraCleanups(h, pair2.sourceMongo(), pair2.targetMongo(), main2, sub2, tgt2);
            enablePreImage(pair2.sourceMongo(), main2);
            enablePreImage(pair2.sourceMongo(), sub2);
            pair2.sourceMongo().collection(main2).insertOne(new Document("id", 1).append("name", "alice"));
            pair2.sourceMongo().collection(sub2).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));

            TaskDto subFirstTask = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-15-sub-first",
                    pair2.sourceSpec().id, main2,
                    pair2.sourceSpec().id, sub2,
                    pair2.targetSpec().id, tgt2,
                    "id", "user_id", "profile", false);
            ((MergeTableNode) TaskDtoBuilder.findNode(subFirstTask, "merge-processor-node"))
                    .setMergeMode(MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE);

            SnapshotOrderController sfCtrl = SnapshotOrderService.getInstance().addController(subFirstTask);
            try {
                List<NodeControlLayer> sfLayers = sfCtrl.getSnapshotOrderList();
                assertEquals("merge-sub-src", sfLayers.get(0).getNodeControllers().get(0).getNode().getId(),
                        "SUB_TABLE_FIRST 首层必须为子表");
                assertEquals("merge-main-src", sfLayers.get(1).getNodeControllers().get(0).getNode().getId(),
                        "SUB_TABLE_FIRST 次层必须为主表");
            } finally {
                SnapshotOrderService.getInstance().removeController(subFirstTask.getId().toHexString());
            }

            String sfTaskId = startMergeTask(h, pair2, subFirstTask,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(main2, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(sub2, subFields()))));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d = pair2.targetMongo().findFirstByField(tgt2, "id", 1);
                return d != null && d.get("profile") instanceof Document p && "shanghai".equals(p.getString("city"));
            }, "SUB_TABLE_FIRST 合并结果应收敛");
            h.stopCleanly(sfTaskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-16 (TAP-13717): SUB_TABLE_FIRST_MERGE_MODE 不重置重启锁定 SnapshotOrderController 丢弃 mergeTableNode 触发 21009 缺陷")
    void shouldRestartSubTableFirstMergeTaskWithoutResetAndLockTap13717() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("eng112_16");
            String mainColl = pair.table() + "_main";
            String subColl = pair.table() + "_sub";
            String tgtColl = pair.table() + "_tgt";
            registerExtraCleanups(h, pair.sourceMongo(), pair.targetMongo(), mainColl, subColl, tgtColl);
            enablePreImage(pair.sourceMongo(), mainColl);
            enablePreImage(pair.sourceMongo(), subColl);

            pair.sourceMongo().collection(mainColl).insertOne(new Document("id", 1).append("name", "alice"));
            pair.sourceMongo().collection(subColl).insertOne(new Document("sub_id", 10).append("user_id", 1).append("city", "shanghai"));

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-16-sub-first-restart",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);
            MergeTableNode mergeNode = (MergeTableNode) TaskDtoBuilder.findNode(task, "merge-processor-node");
            mergeNode.setMergeMode(MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE);

            // 1. 首次启动进入 CDC 并优雅停止（停止阶段触发 SnapshotOrderController.flush() 持久化 SNAPSHOT_ORDER_LIST）
            String taskId = startMergeTask(h, pair, task,
                    Map.of("merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainColl, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subColl, subFields()))));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d = pair.targetMongo().findFirstByField(tgtColl, "id", 1);
                return d != null && d.get("profile") instanceof Document;
            }, "前置条件：SUB_TABLE_FIRST 首次全量合并应收敛");
            h.stopCleanly(taskId);

            // 2. 前置断言：从 MockTM 读回持久化后的 attrs.SNAPSHOT_ORDER_LIST
            Map<String, Object> persistedTask = h.tm().findById("Task", taskId);
            assertNotNull(persistedTask);
            @SuppressWarnings("unchecked")
            Map<String, Object> persistedAttrs = (Map<String, Object>) persistedTask.get("attrs");
            assertNotNull(persistedAttrs, "前置条件：停止后任务 attrs 应已持久化");
            Object persistedOrder = persistedAttrs.get(SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY);
            assertNotNull(persistedOrder, "前置条件：SnapshotOrderController.flush() 应持久化 SNAPSHOT_ORDER_LIST");

            // 3. 锁定既有 Jira 缺陷 TAP-13717：
            //    SnapshotOrderController.create (L62-L64) 丢弃了设置了 mergeTableNode 的临时实例，导致
            //    flush() (L196) 始终将 mergeMode 写为 MAIN_TABLE_FIRST_MERGE_MODE；
            //    使用原 SUB_TABLE_FIRST_MERGE_MODE 不重置重启调用 SnapshotOrderService.addController 时，
            //    SnapshotOrderService.java:L78-L81 误判模式变更并抛出 TapCodeException(21009)。
            TaskDto restartTask = TaskDtoBuilder.buildMergeTask(
                    taskId, "it-eng11-2-16-sub-first-restart",
                    pair.sourceSpec().id, mainColl,
                    pair.sourceSpec().id, subColl,
                    pair.targetSpec().id, tgtColl,
                    "id", "user_id", "profile", false);
            ((MergeTableNode) TaskDtoBuilder.findNode(restartTask, "merge-processor-node"))
                    .setMergeMode(MergeTableNode.SUB_TABLE_FIRST_MERGE_MODE);
            Map<String, Object> attrsForRestart = new LinkedHashMap<>();
            attrsForRestart.put(SnapshotOrderService.SNAPSHOT_ORDER_LIST_KEY, persistedOrder);
            restartTask.setAttrs(attrsForRestart);

            ItAssertions.expectKnownDefectException(
                    "TAP-13717",
                    "SnapshotOrderController.create (L62-L64) 丢弃 mergeTableNode 导致 flush() 写死 MAIN_TABLE_FIRST_MERGE_MODE，SUB_TABLE_FIRST 不重置重启在 SnapshotOrderService:L78-L81 抛 21009",
                    TapCodeException.class,
                    "Last merge mode: main_table_first, current merge mode: sub_table_first",
                    () -> SnapshotOrderService.getInstance().addController(restartTask));
        }
    }

    static void insertProcessorsAfterMerge(TaskDto task, List<Node<?>> processors) {
        DAG dag = task.getDag();
        List<Node> nodes = new ArrayList<>(dag.getNodes());
        List<Edge> edges = new ArrayList<>(dag.getEdges());
        edges.removeIf(e -> "merge-processor-node".equals(e.getSource())
                && TaskDtoBuilder.TARGET_NODE_ID.equals(e.getTarget()));
        String prev = "merge-processor-node";
        for (Node<?> proc : processors) {
            nodes.add(proc);
            edges.add(new Edge(prev, proc.getId()));
            prev = proc.getId();
        }
        edges.add(new Edge(prev, TaskDtoBuilder.TARGET_NODE_ID));
        task.setDag(DAG.build(new com.tapdata.tm.commons.task.dto.Dag(edges, nodes)));
    }
}
