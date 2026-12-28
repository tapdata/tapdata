package io.tapdata.engine.it;

import com.hazelcast.jet.core.Edge;
import com.tapdata.entity.JetDag;
import com.tapdata.entity.task.config.TaskGlobalVariable;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ErrorEvent;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TaskService;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.inspect.AutoRecovery;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-01.1 任务全生命周期状态机、纯增量里程碑审计（红线 #10）、极快全量 5s 延迟窗口与队列容量抬升（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#111} 8 条 MongoDB 用例：
 * {@code ENG-01-01}、{@code ENG-01-02}、{@code ENG-01-03}、{@code ENG-01-06}、
 * {@code ENG-01-13}、{@code ENG-01.1-01}、{@code ENG-01.1-02}、{@code ENG-01.1-07}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.1 任务生命周期状态机、纯增量里程碑审计与 Jet 边队列抬升（MongoDB 真库端到端）")
class TaskLifecycleAndMilestoneMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-01-01 引擎启动注册心跳冒烟与全量→增量→实时写→优雅停端到端冒烟")
    void eng01_01_engineHeartbeatAndFullToCdcToGracefulStopSmoke() {
        // 1. 引擎启动注册与健康心跳断言
        List<Map<String, Object>> workers = harness.tm().find("Workers");
        assertTrue(workers.stream().anyMatch(w -> harness.runtime().getInstanceNo().equals(w.get("process_id"))),
                "Workers 集合必须已注册当前引擎 instanceNo");
        ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                () -> !harness.tm().find("Workers/health").isEmpty()
                        && harness.tm().getWsConnectedAgentIds().contains(harness.runtime().getInstanceNo()),
                "引擎启动后必须上报 Workers/health 健康心跳并建立 /ws/agent 长连接");

        // 2. 全量 -> 增量 -> 实时写 -> 优雅停端到端冒烟
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("smoke_e2e");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", 1).append("name", "init_1"),
                new Document("_id", 2).append("name", "init_2")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng01-01-smoke",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));

        try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
            String taskId = harness.prepareAndStartCdc(pair, task, mongoIntPkFields());
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
                awaitMilestoneStatus(taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

                // 实时写（Insert + Update + Delete）
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 3).append("name", "live_3"));
                pair.sourceMongo().collection(coll).updateOne(
                        new Document("_id", 1), new Document("$set", new Document("name", "init_1_updated")));
                pair.sourceMongo().collection(coll).deleteOne(new Document("_id", 2));

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    Document d1 = pair.targetMongo().findFirstByField(coll, "_id", 1);
                    Document d2 = pair.targetMongo().findFirstByField(coll, "_id", 2);
                    Document d3 = pair.targetMongo().findFirstByField(coll, "_id", 3);
                    return pair.targetMongo().count(coll) == 2L
                            && d1 != null && "init_1_updated".equals(d1.getString("name"))
                            && d2 == null
                            && d3 != null && "live_3".equals(d3.getString("name"));
                }, "目标 MongoDB 集合应逐行收敛为 {1:init_1_updated, 3:live_3}");
            } finally {
                harness.stopCleanly(taskId);
            }
            assertEquals("stopped", harness.runtime().getTaskStatus(taskId));
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    @Test
    @DisplayName("ENG-01-02 D1.1 仅全量任务（initial_sync）读完自动收口至 complete")
    void eng01_02_initialSyncOnlyCompletesAndReleasesResources() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("full_only");
        String coll = pair.table();
        List<Document> seeds = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            seeds.add(new Document("_id", i).append("name", "row_" + i));
        }
        pair.sourceMongo().collection(coll).insertMany(seeds);

        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng01-02-initial-only",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields()))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

        assertEquals(5L, pair.targetMongo().count(coll), "仅全量任务完成后目标集合必须精确 5 行");
        for (int i = 1; i <= 5; i++) {
            Document doc = pair.targetMongo().findFirstByField(coll, "_id", i);
            assertNotNull(doc);
            assertEquals("row_" + i, doc.getString("name"));
        }

        // 无 CDC 阶段里程碑，且调度器已释放 TaskClient
        Map<String, Object> latestMs = harness.tm().getLatestMilestone(taskId);
        assertNotNull(latestMs);
        assertFalse(latestMs.containsKey("CDC"), "仅全量任务不应进入 CDC 里程碑，实际=" + latestMs.keySet());
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                () -> !scheduler.getTaskClientMap().containsKey(taskId),
                "仅全量任务收口至 complete 后必须释放 TaskClient");
    }

    @Test
    @DisplayName("ENG-01-03 D1.2 全量+增量任务（initial_sync+cdc）完成快照无缝切入 CDC")
    void eng01_03_initialSyncPlusCdcTransitionsSeamlesslyToCdc() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("full_cdc_trans");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", 10).append("name", "snap_10"),
                new Document("_id", 20).append("name", "snap_20")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng01-03-full-to-cdc",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoIntPkFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
            awaitMilestoneStatus(taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));
            awaitMilestoneAnyStatus(taskId, "CDC", java.util.Set.of("RUNNING", "FINISH"), Duration.ofSeconds(30));

            int progressBefore = harness.tm().getSyncProgressHistory(taskId).size();
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 30).append("name", "cdc_30"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 40).append("name", "cdc_40"));

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 4L, Duration.ofSeconds(45));
            assertEquals("cdc_30", pair.targetMongo().findFirstByField(coll, "_id", 30).getString("name"));
            assertEquals("cdc_40", pair.targetMongo().findFirstByField(coll, "_id", 40).getString("name"));
            ItAwait.awaitNoThrow(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> EngineRedLineAssertions.assertStreamOffsetAdvanced(harness.tm(), taskId, progressBefore),
                    "切入 CDC 并写入实时数据后 syncProgress 必须持续推进");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01-06 D1.5 无效源/模型加载失败快速收敛至 error 不挂死")
    void eng01_06_invalidSourceAndModelLoadFailureConvergeFastToError() throws Exception {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);

        // 场景 A：模型加载失败（transformAllParam 缺失）立即转 error/runError 且无资源泄漏
        EngineFeatureHarness.DbPair badModelPair = harness.mongoToMongoWithGate("bad_model");
        String badModelTaskId = harness.newObjectIdHex();
        TaskDto badModelTask = TaskDtoBuilder.buildMigrateTask(
                badModelTaskId, "it-eng01-06-bad-model",
                badModelPair.sourceSpec().id, badModelPair.targetSpec().id, List.of(badModelPair.table()));
        TaskFixture.prepareCustom(harness.runtime(), badModelTask,
                List.of(badModelPair.sourceSpec(), badModelPair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(badModelPair.table(), mongoIntPkFields()))));
        harness.tm().failTransformAllParam(badModelTaskId);
        try {
            harness.runtime().submitTask(badModelTask);
            harness.trackTask(badModelTaskId);
            harness.awaitTaskError(badModelTaskId, 45);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(badModelTaskId),
                    "模型加载失败后不得残留 TaskClient");
        } finally {
            harness.stopIfRunning(badModelTaskId);
        }

        // 场景 B：无效 MongoDB 源地址（连接指向本机未监听端口 + 短连接超时），快速失败至 error/runError 不挂死
        int closedPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        String deadUri = "mongodb://127.0.0.1:" + closedPort + "/invalid_src_db?serverSelectionTimeoutMS=500&connectTimeoutMS=500";
        TaskFixture.ConnSpec deadSrc = TaskFixture.ConnSpec.mongodbUri(harness.newObjectIdHex(), deadUri, "invalid_src_db")
                .name("dead-mongo-src");
        EngineFeatureHarness.DbPair targetHolder = harness.mongoToMongoWithGate("bad_src_tgt");
        String badSrcTaskId = harness.newObjectIdHex();
        TaskDto badSrcTask = TaskDtoBuilder.buildFullSyncTask(
                badSrcTaskId, "it-eng01-06-invalid-source",
                deadSrc.id, targetHolder.targetSpec().id, List.of("missing_coll"));
        TaskFixture.prepareCustom(harness.runtime(), badSrcTask,
                List.of(deadSrc, targetHolder.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table("missing_coll", mongoIntPkFields()))));
        try {
            harness.runtime().submitTask(badSrcTask);
            harness.trackTask(badSrcTaskId);
            harness.awaitTaskError(badSrcTaskId, 60);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(badSrcTaskId),
                    "无效源快败后必须释放 TaskClient");
        } finally {
            harness.stopIfRunning(badSrcTaskId);
        }
    }

    @Test
    @DisplayName("ENG-01-13 纯增量源表缺失快速失败与 MongoDB 目标资源清理归零（nopg 轨）")
    void eng01_13_pureCdcMissingSourceTableFailsFastWithZeroLeak() {
        // nopg 轨覆盖范围：验证 HazelcastSourcePdkDataNode#doCdc 源表缺失异常快败，并校验真实 MongoDB 目标侧资源、
        // AutoRecovery、SnapshotOrderService、TaskGlobalVariable、TaskClient 与任务专属线程全部彻底清理归零。
        EngineFeatureHarness.DbPair mongoPair = harness.mongoToMongoWithGate("pure_cdc_missing");
        String table = mongoPair.table();
        FakePdkHub.Endpoint missingTableSrc = FakePdkHub.createEndpoint("missing_cdc_src").withDefaultTable(table);
        harness.onClose(missingTableSrc::close);
        missingTableSrc.injectStreamReadErrorOnce(
                new RuntimeException("Source table '" + table + "' does not exist for CDC stream read"));
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), missingTableSrc.hubKey())
                .name("missing-cdc-src");

        String taskIdHex = harness.newObjectIdHex();
        TaskDto pureCdcTask = TaskDtoBuilder.buildPureCdcTask(
                taskIdHex, "it-eng01-13-pure-cdc-missing",
                srcSpec.id, mongoPair.targetSpec().id, List.of(table));
        TaskFixture.prepareCustom(harness.runtime(), pureCdcTask,
                List.of(srcSpec, mongoPair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, mongoIntPkFields()))));

        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        try {
            harness.runtime().submitTask(pureCdcTask);
            harness.trackTask(taskIdHex);
            harness.awaitTaskError(taskIdHex, 60);

            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskIdHex, Duration.ofSeconds(15));
            assertTrue(String.valueOf(errors).contains("does not exist for CDC stream read"),
                    "纯增量源表缺失必须精准暴露源表缺失错误，实际=" + errors);

            // 1. 断言任务客户端、AutoRecovery、SnapshotOrderService、TaskGlobalVariable 与 Mongo 目标侧资源彻底清理归零
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(taskIdHex),
                    "纯增量源表缺失失败后 TaskClient 必须从 taskClientMap 移除");

            @SuppressWarnings("unchecked")
            Map<String, AutoRecovery> autoRecoveryInstances =
                    (Map<String, AutoRecovery>) ReflectionTestUtils.getField(AutoRecovery.class, "instances");
            assertNotNull(autoRecoveryInstances);
            assertFalse(autoRecoveryInstances.containsKey(taskIdHex),
                    "纯增量源表缺失失败后 AutoRecovery.instances 不得残留该 taskId");
            assertNull(SnapshotOrderService.getInstance().getController(taskIdHex),
                    "纯增量源表缺失失败后 SnapshotOrderService 控制器必须已清理");
            assertTrue(TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(taskIdHex).isEmpty(),
                    "纯增量源表缺失失败后 TaskGlobalVariable 不得残留条目");
            assertEquals(0L, mongoPair.targetMongo().count(table),
                    "源表缺失快败后真实 MongoDB 目标集合不得写入脏数据");
            String connectorMem = String.valueOf(
                    io.tapdata.pdk.core.connector.TapConnectorManager.getInstance().memory(null, "detail"));
            assertFalse(connectorMem.contains(taskIdHex),
                    "纯增量源表缺失失败后 TapConnectorManager 不得残留该任务的目标/源连接器资源绑定");

            // 2. 断言所有数据面/控制面/连接器工作线程全部归零
            // （排除共享复用的 Task-Operation-Handler 池线程及 ObsLoggerFactory 延迟刷盘宽限期的 Consume-ObsHttpTMLog4jAppender 线程）
            List<String> leakedThreads = new ArrayList<>();
            try {
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200), () -> {
                    leakedThreads.clear();
                    for (Thread t : Thread.getAllStackTraces().keySet()) {
                        String tn = t.getName();
                        if (t.isAlive() && tn != null && tn.contains(taskIdHex)
                                && !tn.startsWith("Start-Task-Operation-Handler-")
                                && !tn.startsWith("Stop-Task-Operation-Handler-")
                                && !tn.startsWith("Consume-ObsHttpTMLog4jAppender-")) {
                            leakedThreads.add(tn + "[" + t.getState() + "]");
                        }
                    }
                    return leakedThreads.isEmpty();
                }, "纯增量源表缺失失败后任务专属数据/控制/连接器线程必须全部归零");
            } catch (AssertionError e) {
                throw new AssertionError("纯增量源表缺失失败后仍残留任务专属线程: " + leakedThreads, e);
            }
        } finally {
            harness.stopIfRunning(taskIdHex);
        }
    }

    @Test
    @DisplayName("ENG-01.1-01 纯增量任务（cdc）全生命周期里程碑审计（防闪现 SNAPSHOT=RUNNING）与实时 DML 送达")
    void eng01_1_01_pureCdcMilestoneAuditNoSnapshotGhostAndLiveDmlDelivery() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("pure_cdc_ms");
        String coll = pair.table();
        // 预置基线历史行：纯增量绝不应搬运此行
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "preexisting_baseline"));

        TaskDto task = TaskDtoBuilder.buildPureCdcTask(
                harness.newObjectIdHex(), "it-eng011-01-pure-cdc-ms",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoIntPkFields());
        try {
            awaitMilestoneAnyStatus(taskId, "CDC", java.util.Set.of("RUNNING", "FINISH"), Duration.ofSeconds(30));
            int progressBefore = harness.tm().getSyncProgressHistory(taskId).size();

            // 实时增删改 DML
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 101).append("name", "cdc_ins_101"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 102).append("name", "cdc_ins_102"));
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", 101), new Document("$set", new Document("name", "cdc_upd_101")));
            pair.sourceMongo().collection(coll).deleteOne(new Document("_id", 102));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d101 = pair.targetMongo().findFirstByField(coll, "_id", 101);
                Document d102 = pair.targetMongo().findFirstByField(coll, "_id", 102);
                return d101 != null && "cdc_upd_101".equals(d101.getString("name")) && d102 == null;
            }, "纯增量实时 INSERT/UPDATE/DELETE 应逐行落目标");

            assertNull(pair.targetMongo().findFirstByField(coll, "_id", 1),
                    "纯增量任务绝不应全量同步启动前已存在的历史基线行 _id=1");
            ItAwait.awaitNoThrow(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> EngineRedLineAssertions.assertStreamOffsetAdvanced(harness.tm(), taskId, progressBefore),
                    "纯增量任务 syncProgress.streamOffset 必须前移");

            // 红线 #10：审计全生命周期里程碑快照，绝不闪现 SNAPSHOT=RUNNING
            EngineRedLineAssertions.assertPureCdcNoSnapshotGhost(harness.tm(), taskId);

            // 深度审计：检查纯增量任务（hasSnapshot()==false）里程碑快照中是否因 MilestoneAspectTask#handleDataNodeInit:413
            // 缺少 if (hasSnapshot()) 保护而泄漏出 SNAPSHOT(WAITING) 幽灵条目（实证 ENG-DEF-75）
            List<Map<String, Object>> snapshots = harness.tm().getMilestoneSnapshots(taskId);
            boolean snapshotKeyLeaked = snapshots.stream().anyMatch(snap -> snap.containsKey("SNAPSHOT"));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#111/ENG-DEF-75",
                    "MilestoneAspectTask#handleDataNodeInit:413 未校验 hasSnapshot() 即无条件调用 taskMilestone(KPI_SNAPSHOT, tm -> tm.setTotals(...))，导致纯增量任务在 onStart:350 刻意跳过 SNAPSHOT 后仍被写入 WAITING 状态的 SNAPSHOT 幽灵里程碑",
                    "ENG-DEF-75 纯增量里程碑泄漏 SNAPSHOT",
                    () -> assertFalse(snapshotKeyLeaked,
                            "ENG-DEF-75 纯增量里程碑泄漏 SNAPSHOT: 纯增量任务全生命周期 attrs.milestone 不得包含 SNAPSHOT 阶段，实际 snapshots=" + snapshots));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.1-02 仅全量任务耗时 <5s 极快完成时实证命中 COMPLETE 延迟上报守卫与最终稳态收口")
    void eng01_1_02_fastInitialSyncHonors5sCompleteDelayWindowAndConverges() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("fast_complete");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", 1).append("name", "fast_1"),
                new Document("_id", 2).append("name", "fast_2")));

        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng011-02-fast-complete",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields()))));

        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);

        // 1. 等待 2 行落齐且 Jet 作业置 TerminalMode.COMPLETE、!isRunning()，确认仍在 <5s 窗口内
        TaskClient<TaskDto> client = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(50), () -> {
            TaskClient<TaskDto> c = scheduler.getTaskClientMap().get(taskId);
            if (c != null && !c.isRunning() && c.getTerminalMode() == TerminalMode.COMPLETE
                    && pair.targetMongo().count(coll) == 2L) {
                return c;
            }
            return null;
        }, c -> c != null, "极快全量任务应在完成 2 行同步后尽快置为 TerminalMode.COMPLETE 且 !isRunning()");

        long createTime = client.getCreateTime();
        long elapsedBeforeGuard = System.currentTimeMillis() - createTime;
        assertTrue(elapsedBeforeGuard < 5_000L,
                "前置要求极快全量在 <5s 窗口内完成（以便实证命中 L977 延迟守卫），实际耗时=" + elapsedBeforeGuard + "ms");

        // 2. 在 <5s 窗口内主动同步触发 scheduler.errorOrStopTask() -> 实证命中 L977 守卫不提前上报 complete
        scheduler.errorOrStopTask();
        assertNotEquals(TaskDto.STATUS_COMPLETE, harness.runtime().getTaskStatus(taskId),
                "TapdataTaskScheduler#errorOrStopTask:977 在 createTime 起 <5s 内主动扫描时不得提前上报 complete");
        assertTrue(scheduler.getTaskClientMap().containsKey(taskId),
                "命中 <5s 延迟守卫时 taskClientMap 必须保留该 TaskClient 等待满 5s 后再收口");

        // 3. 等待满 5s 后自然收口至 complete
        harness.runtime().awaitTaskStatus(taskId, 30, TaskDto.STATUS_COMPLETE);
        long elapsedAtComplete = System.currentTimeMillis() - createTime;
        assertTrue(elapsedAtComplete >= 4_900L,
                "TapdataTaskScheduler#errorOrStopTask:977 须保证任务启动周期满 5s 后才上报 complete，实际耗时="
                        + elapsedAtComplete + "ms");
        assertEquals(2L, pair.targetMongo().count(coll), "目标集合必须逐行一致包含 2 条记录");
        assertEquals("fast_1", pair.targetMongo().findFirstByField(coll, "_id", 1).getString("name"));
        assertEquals("fast_2", pair.targetMongo().findFirstByField(coll, "_id", 2).getString("name"));

        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                () -> !scheduler.getTaskClientMap().containsKey(taskId),
                "收敛至 complete 后连接器与 TaskClient 必须释放完毕");
    }

    @Test
    @DisplayName("ENG-01.1-07 启动前清理未勾选跳过错误（cleanAllUnselectedError）与 JET_EDGE_QUEUE_SIZE 随 readBatchSize 动态抬升")
    void eng01_1_07_cleanAllUnselectedErrorAndJetEdgeQueueSizeScaleWithReadBatchSize() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("edge_qsize");
        String coll1 = pair.table() + "_t1";
        String coll2 = pair.table() + "_t2";
        harness.onClose(() -> {
            pair.sourceMongo().dropCollection(coll1);
            pair.sourceMongo().dropCollection(coll2);
            pair.targetMongo().dropCollection(coll1);
            pair.targetMongo().dropCollection(coll2);
        });

        pair.sourceMongo().collection(coll1).insertMany(List.of(
                new Document("_id", 1).append("name", "t1_a"),
                new Document("_id", 2).append("name", "t1_b")));
        pair.sourceMongo().collection(coll2).insertMany(List.of(
                new Document("_id", 10).append("name", "t2_a"),
                new Document("_id", 20).append("name", "t2_b")));

        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng011-07-clean-err-and-edge-q",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll1, coll2));

        // 设置源节点 readBatchSize=512（大于默认 DEFAULT_JET_EDGE_QUEUE_SIZE=128）
        Node<?> srcNode = TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
        assertTrue(srcNode instanceof DatabaseNode);
        ((DatabaseNode) srcNode).setReadBatchSize(512);

        // 预置 errorEvents 混有 skip=true 与 skip=false
        ErrorEvent keepSkip = new ErrorEvent("keep-this-skipped-err", "11001", "stack-1");
        keepSkip.setSkip(true);
        ErrorEvent dropUnselected = new ErrorEvent("drop-this-unselected-err", "11002", "stack-2");
        dropUnselected.setSkip(false);
        task.setErrorEvents(new ArrayList<>(List.of(keepSkip, dropUnselected)));

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll1, mongoIntPkFields()),
                        TaskFixture.TableModelSpec.table(coll2, mongoIntPkFields()))));

        // 1. 用独立 probeTaskId 核验 HazelcastTaskService#task2HazelcastDAG 构建出的 Jet 边队列容量动态抬升至 512
        //    （避免对同一 taskId 二次调用 task2HazelcastDAG 导致 SOURCE_INITIAL_COUNTER 累加为 2）
        String probeTaskId = harness.newObjectIdHex();
        TaskDto probeTask = TaskDtoBuilder.buildFullSyncTask(
                probeTaskId, "it-eng011-07-edge-probe",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll1, coll2));
        ((DatabaseNode) TaskDtoBuilder.findNode(probeTask, TaskDtoBuilder.SOURCE_NODE_ID)).setReadBatchSize(512);
        TaskFixture.prepareCustom(harness.runtime(), probeTask,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll1, mongoIntPkFields()),
                        TaskFixture.TableModelSpec.table(coll2, mongoIntPkFields()))));
        HazelcastTaskService taskService = (HazelcastTaskService) harness.runtime().getBean(TaskService.class);
        Method buildDagMethod = HazelcastTaskService.class.getDeclaredMethod(
                "task2HazelcastDAG", TaskDto.class, Boolean.class, boolean.class);
        buildDagMethod.setAccessible(true);
        try {
            JetDag jetDag512 = (JetDag) buildDagMethod.invoke(taskService, probeTask, Boolean.TRUE, false);
            List<Edge> edges512 = new ArrayList<>();
            jetDag512.getDag().forEach(v -> edges512.addAll(jetDag512.getDag().getOutboundEdges(v.getName())));
            assertFalse(edges512.isEmpty(), "构建出的 Jet DAG 必须包含边");
            for (Edge e : edges512) {
                assertEquals(512, e.getConfig().getQueueSize(),
                        "readBatchSize=512 > 默认 128 时，JET_EDGE_QUEUE_SIZE 必须动态抬升至 512");
            }
        } finally {
            com.tapdata.entity.task.config.TaskGlobalVariable.INSTANCE.removeTask(probeTaskId);
            io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService.getInstance().removeController(probeTaskId);
        }

        // 2. 提交真 MongoDB 多表全量任务执行，验证 cleanAllUnselectedError 与多表逐行一致
        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

        List<Map<String, Object>> persistedErrors = harness.tm().getErrorEvents(taskId);
        assertEquals(1, persistedErrors.size(), "启动前 cleanAllUnselectedError 必须仅保留 skip=true 的 1 条错误，实际=" + persistedErrors);
        assertEquals("keep-this-skipped-err", persistedErrors.get(0).get("message"));
        assertEquals(Boolean.TRUE, persistedErrors.get(0).get("skip"));

        assertEquals(2L, pair.targetMongo().count(coll1), "多表全量表 1 应逐行一致");
        assertEquals(2L, pair.targetMongo().count(coll2), "多表全量表 2 应逐行一致");
        assertEquals("t1_a", pair.targetMongo().findFirstByField(coll1, "_id", 1).getString("name"));
        assertEquals("t1_b", pair.targetMongo().findFirstByField(coll1, "_id", 2).getString("name"));
        assertEquals("t2_a", pair.targetMongo().findFirstByField(coll2, "_id", 10).getString("name"));
        assertEquals("t2_b", pair.targetMongo().findFirstByField(coll2, "_id", 20).getString("name"));
    }

    private static void awaitMilestoneStatus(String taskId, String kpi, String expectedStatus, Duration timeout) {
        awaitMilestoneAnyStatus(taskId, kpi, java.util.Set.of(expectedStatus), timeout);
    }

    private static void awaitMilestoneAnyStatus(String taskId, String kpi, java.util.Set<String> expectedStatuses, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(200), () -> {
            Map<String, Object> ms = harness.tm().getLatestMilestone(taskId);
            if (ms == null) {
                return false;
            }
            Object entry = ms.get(kpi);
            return entry instanceof Map<?, ?> m && expectedStatuses.contains(String.valueOf(m.get("status")));
        }, "任务 " + taskId + " 里程碑 " + kpi + " 应达到状态之一 " + expectedStatuses);
    }

    private static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }
}
