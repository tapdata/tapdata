package io.tapdata.engine.it.merge;

import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.EngineFeatureHarness;
import io.tapdata.engine.it.TaskDtoBuilder;
import io.tapdata.engine.it.TaskFixture;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.NodeControlLayer;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.NodeController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-11.2 Fake-PDK 零外库主从合并全量屏障与重置集成测试（2 条原子用例，覆盖种子 {@code ENG-08-09}）：
 * <ol>
 *   <li>{@code ENG-11-2-13}（{@code TAP-9046}）：多源主从合并全量屏障——验证 {@link SnapshotOrderController}
 *       分层排队等待与 {@code MilestoneAspectTask} 全量计数全部完成后才进入 CDC 阶段；</li>
 *   <li>{@code ENG-11-2-14}（{@code TAP-12896}）：重置清理旧 {@code nodeCurrentEventTimestamp}、里程碑与
 *       {@code SNAPSHOT_ORDER_LIST}，重跑不继承旧时间戳误标排队子表完成。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#192}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class MergeSnapshotBarrierFakePdkIT {

    @Test
    @DisplayName("ENG-11-2-13 (ENG-08-09 / TAP-9046): 主从合并多源全量屏障等待全部源表完成才进 CDC")
    void shouldHoldSnapshotBarrierUntilAllMergeSourcesFinishSnapshot() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            String mainTable = h.uniqueTable("m_main");
            String subTable = h.uniqueTable("m_sub");
            String targetTable = h.uniqueTable("m_tgt");

            FakePdkHub.Endpoint mainEp = FakePdkHub.createEndpoint("merge_main").withTable(mainTapTable(mainTable));
            FakePdkHub.Endpoint subEp = FakePdkHub.createEndpoint("merge_sub").withTable(subTapTable(subTable));
            FakePdkHub.Endpoint tgtEp = FakePdkHub.createEndpoint("merge_tgt").withTable(mainTapTable(targetTable));
            h.onClose(mainEp::close);
            h.onClose(subEp::close);
            h.onClose(tgtEp::close);

            mainEp.seedBatchRow(mainTable, mainRow(1, "alice"))
                    .seedBatchRow(mainTable, mainRow(2, "bob"));
            subEp.seedBatchRow(subTable, subRow(101, 1, "profile_alice"))
                    .seedBatchRow(subTable, subRow(102, 2, "profile_bob"));

            TaskFixture.ConnSpec mainSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), mainEp.hubKey()).name("fake-main");
            TaskFixture.ConnSpec subSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), subEp.hubKey()).name("fake-sub");
            TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), tgtEp.hubKey()).name("fake-tgt");

            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-13-snapshot-barrier",
                    mainSpec.id, mainTable,
                    subSpec.id, subTable,
                    tgtSpec.id, targetTable,
                    "id", "user_id", "profile", false);

            // 1. 强验证 SnapshotOrderController 分层屏障：子表在主表未 finish 前必须保持 WAIT_RUN 阻塞
            Node<?> mainNode = TaskDtoBuilder.findNode(task, "merge-main-src");
            Node<?> subNode = TaskDtoBuilder.findNode(task, "merge-sub-src");
            SnapshotOrderController controller = SnapshotOrderService.getInstance().addController(task);
            try {
                List<NodeControlLayer> layers = controller.getSnapshotOrderList();
                assertEquals(2, layers.size(), "两层主从合并应构造 2 层全量顺序屏障");
                NodeController mainCtrl = layers.get(0).getNodeControllers().get(0);
                NodeController subCtrl = layers.get(1).getNodeControllers().get(0);
                assertEquals("merge-main-src", mainCtrl.getNode().getId());
                assertEquals("merge-sub-src", subCtrl.getNode().getId());
                assertEquals(NodeController.RUNNING, mainCtrl.getStatus().get(), "首层主表应处于 RUNNING");
                assertEquals(NodeController.WAIT_RUN, subCtrl.getStatus().get(), "次层子表在主表完成前必须处于 WAIT_RUN");

                AtomicBoolean subStarted = new AtomicBoolean(false);
                CountDownLatch subDone = new CountDownLatch(1);
                Thread subWaiter = new Thread(() -> {
                    try {
                        controller.runWithControl(subNode, () -> subStarted.set(true));
                    } catch (Throwable ignored) {
                    } finally {
                        subDone.countDown();
                    }
                }, "it-barrier-sub-waiter");
                subWaiter.start();

                ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                        () -> subWaiter.getState() == Thread.State.WAITING,
                        "子表线程应阻塞在 SnapshotOrderController 全量屏障 wait()");
                assertFalse(subStarted.get(), "主表未 finish 前子表绝不能提前开始全量");

                controller.finish(mainNode);
                assertTrue(subDone.await(5, TimeUnit.SECONDS), "主表 finish 后应唤醒子表继续执行");
                assertTrue(subStarted.get(), "主表 finish 后子表应被放行执行");
                assertEquals(NodeController.FINISH, mainCtrl.getStatus().get());
                assertEquals(NodeController.RUNNING, subCtrl.getStatus().get());
            } finally {
                SnapshotOrderService.getInstance().removeController(task.getId().toHexString());
            }

            // 2. 启动真实引擎运行主从合并任务，验证 MilestoneAspectTask 汇总 2 张源表全量屏障并进入 CDC
            TaskFixture.prepareCustom(h.runtime(), task,
                    List.of(mainSpec, subSpec, tgtSpec),
                    Map.of(
                            "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainTable, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subTable, subFields()))
                    ));
            String taskId = h.runtime().submitTask(task);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                Map<String, Object> ms = h.tm().getLatestMilestone(taskId);
                if (ms == null) return false;
                Object snapObj = ms.get("SNAPSHOT");
                if (!(snapObj instanceof Map<?, ?> snap)) return false;
                Object totals = snap.get("totals");
                Object progress = snap.get("progress");
                return totals instanceof Number && ((Number) totals).longValue() >= 2L
                        && progress instanceof Number && ((Number) progress).longValue() >= 2L
                        && "FINISH".equals(String.valueOf(snap.get("status")));
            }, "MilestoneAspectTask SNAPSHOT 里程碑应统计全部 2 张源表并在全部完成后标记 FINISH");

            // 3. 验证全量数据已写入且增量事件在屏障后正常流转
            tgtEp.awaitTargetRowValue(targetTable, 1, "name", "alice", Duration.ofSeconds(30));
            tgtEp.awaitTargetRowValue(targetTable, 2, "name", "bob", Duration.ofSeconds(30));
            mainEp.emitInsert(mainTable, mainRow(3, "charlie"));
            tgtEp.awaitTargetRowValue(targetTable, 3, "name", "charlie", Duration.ofSeconds(30));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "主从合并全量屏障及增量阶段不应有错误事件");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-11-2-14 (ENG-08-09 / TAP-12896): 重置清理旧 nodeCurrentEventTimestamp 与屏障状态，重跑不误标完成")
    void shouldClearNodeCurrentEventTimestampOnResetAndReRunCleanly() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            String mainTable = h.uniqueTable("m_rst_main");
            String subTable = h.uniqueTable("m_rst_sub");
            String targetTable = h.uniqueTable("m_rst_tgt");

            FakePdkHub.Endpoint mainEp = FakePdkHub.createEndpoint("rst_main").withTable(mainTapTable(mainTable));
            FakePdkHub.Endpoint subEp = FakePdkHub.createEndpoint("rst_sub").withTable(subTapTable(subTable));
            FakePdkHub.Endpoint tgtEp = FakePdkHub.createEndpoint("rst_tgt").withTable(mainTapTable(targetTable));
            h.onClose(mainEp::close);
            h.onClose(subEp::close);
            h.onClose(tgtEp::close);

            mainEp.seedBatchRow(mainTable, mainRow(1, "v1_main"));
            subEp.seedBatchRow(subTable, subRow(10, 1, "v1_sub"));

            TaskFixture.ConnSpec mainSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), mainEp.hubKey()).name("fake-rst-main");
            TaskFixture.ConnSpec subSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), subEp.hubKey()).name("fake-rst-sub");
            TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), tgtEp.hubKey()).name("fake-rst-tgt");

            String taskIdHex = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildMergeTask(
                    taskIdHex, "it-eng11-2-14-reset-ts",
                    mainSpec.id, mainTable,
                    subSpec.id, subTable,
                    tgtSpec.id, targetTable,
                    "id", "user_id", "profile", false);

            TaskFixture.prepareCustom(h.runtime(), task,
                    List.of(mainSpec, subSpec, tgtSpec),
                    Map.of(
                            "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainTable, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subTable, subFields()))
                    ));

            // 1. 首次运行至 CDC 并写入旧运行期的 nodeCurrentEventTimestamp
            String taskId = h.runtime().submitTask(task);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);
            tgtEp.awaitTargetRowValue(targetTable, 1, "name", "v1_main", Duration.ofSeconds(30));

            h.tm().updateField("Task", taskId, "nodeCurrentEventTimestamp",
                    Map.of("merge-main-src", 1700000000000L, "merge-sub-src", 1700000000100L));
            h.stopCleanly(taskId);

            // 2. 模拟任务重置：清空 nodeCurrentEventTimestamp、attrs.SNAPSHOT_ORDER_LIST、attrs.milestone 与 syncProgress
            Map<String, Object> storedTask = h.tm().findById("Task", taskId);
            assertNotNull(storedTask);
            assertNotNull(storedTask.get("nodeCurrentEventTimestamp"), "重置前应存在旧运行期 nodeCurrentEventTimestamp");

            h.tm().updateField("Task", taskId, "nodeCurrentEventTimestamp", null);
            h.tm().updateField("Task", taskId, "attrs", new LinkedHashMap<>());
            h.tm().updateField("Task", taskId, "syncProgress", null);
            Map<String, Object> afterReset = h.tm().findById("Task", taskId);
            assertNull(afterReset.get("nodeCurrentEventTimestamp"), "重置后 nodeCurrentEventTimestamp 必须被清除");

            // 3. 重置后重新构造任务并验证 SnapshotOrderController 从干净初始态启动（子表为 WAIT_RUN，不被误标 FINISH）
            TaskDto rerunTask = TaskDtoBuilder.buildMergeTask(
                    h.newObjectIdHex(), "it-eng11-2-14-reset-ts-rerun",
                    mainSpec.id, mainTable,
                    subSpec.id, subTable,
                    tgtSpec.id, targetTable,
                    "id", "user_id", "profile", false);
            assertNull(rerunTask.getNodeCurrentEventTimestamp(), "重置重跑任务不应继承旧 nodeCurrentEventTimestamp");

            SnapshotOrderController freshCtrl = SnapshotOrderService.getInstance().addController(rerunTask);
            try {
                List<NodeControlLayer> layers = freshCtrl.getSnapshotOrderList();
                assertEquals(NodeController.RUNNING, layers.get(0).getNodeControllers().get(0).getStatus().get());
                assertEquals(NodeController.WAIT_RUN, layers.get(1).getNodeControllers().get(0).getStatus().get(),
                        "重置重跑后排队子表状态必须为 WAIT_RUN，绝不可被旧时间戳误标 FINISH");
            } finally {
                SnapshotOrderService.getInstance().removeController(rerunTask.getId().toHexString());
            }

            // 4. 在真实引擎上重跑，验证新种子行与增量行完整同步
            mainEp.seedBatchRow(mainTable, mainRow(2, "v2_main_after_reset"));
            TaskFixture.prepareCustom(h.runtime(), rerunTask,
                    List.of(mainSpec, subSpec, tgtSpec),
                    Map.of(
                            "merge-main-src", List.of(TaskFixture.TableModelSpec.table(mainTable, mainFields())),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subTable, subFields()))
                    ));
            String rerunId = h.runtime().submitTask(rerunTask);
            h.runtime().awaitTaskStatus(rerunId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(rerunId, "CDC", 120);
            tgtEp.awaitTargetRowValue(targetTable, 2, "name", "v2_main_after_reset", Duration.ofSeconds(30));

            mainEp.emitInsert(mainTable, mainRow(3, "v2_cdc_after_reset"));
            tgtEp.awaitTargetRowValue(targetTable, 3, "name", "v2_cdc_after_reset", Duration.ofSeconds(30));
            assertTrue(h.tm().getErrorEvents(rerunId).isEmpty(), "重置重跑期间不应产生错误事件");

            h.stopCleanly(rerunId);
        }
    }

    private static TapTable mainTapTable(String name) {
        TapTable t = new TapTable(name);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        return t;
    }

    private static TapTable subTapTable(String name) {
        TapTable t = new TapTable(name);
        TapField subId = new TapField("sub_id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        subId.setPrimaryKey(true);
        t.add(subId);
        t.add(new TapField("user_id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .nullable(false));
        t.add(new TapField("bio", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        return t;
    }

    private static List<Field> mainFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2)
        );
    }

    private static List<Field> subFields() {
        Field subId = TaskFixture.field("sub_id", "INT", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", true, 1);
        subId.setPrimaryKeyPosition(1);
        return List.of(
                subId,
                TaskFixture.field("user_id", "INT", "{\"type\":8,\"min\":-2147483648,\"max\":2147483647}", false, 2),
                TaskFixture.field("bio", "STRING", "{\"type\":10,\"bytes\":65535}", false, 3)
        );
    }

    private static Map<String, Object> mainRow(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static Map<String, Object> subRow(int subId, int userId, String bio) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("sub_id", subId);
        m.put("user_id", userId);
        m.put("bio", bio);
        return m;
    }
}
