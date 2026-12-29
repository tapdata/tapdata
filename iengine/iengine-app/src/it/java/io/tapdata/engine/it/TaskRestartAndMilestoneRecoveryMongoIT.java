package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Metrics;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.aspect.task.AspectTask;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.firedome.PrometheusName;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.milestone.MilestoneAspectTask;
import io.tapdata.milestone.constants.MilestoneStatus;
import io.tapdata.milestone.entity.MilestoneEntity;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-01.3 停机重启（{@code SNAPSHOT=SKIP} 保留历史耗时）、重置重跑、全量中途停机防误标 SKIP、
 * 多表部分完成续跑、DB 里程碑异常重跑清 {@code nodeMilestones}、RocksDB 外存进程级重启恢复、
 * 重启清理旧 {@code BLOCKED} 心跳恢复态与 Prometheus 指标清理对照（MongoDB 副本集真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#113} 10 条 MongoDB 用例：
 * {@code ENG-01-04}、{@code ENG-01-05}、{@code ENG-01-07}、{@code ENG-01.3-01}、{@code ENG-01.3-02}、
 * {@code ENG-01.3-03}、{@code ENG-01.3-04}、{@code ENG-01.3-08}、{@code ENG-01.3-09}、{@code ENG-01.3-10}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.3 停机重启恢复、全量中途防误标 SKIP 与外存进程级重启（MongoDB 真库）")
class TaskRestartAndMilestoneRecoveryMongoIT {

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
    @DisplayName("ENG-01-04 D1.3 正常停机无重置再启动（SNAPSHOT=SKIP 保留历史耗时、不重扫全量并无缝续跑 CDC）")
    void eng01_04_normalStopRestartSetsSnapshotSkipPreservesDurationAndResumesCdc() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("restart_skip");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", 1).append("name", "seed_1"),
                new Document("_id", 2).append("name", "seed_2")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng01-04-restart-skip",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);

        String taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 预置目标哨兵行（红线 #11）：无重置重启不得重跑 dropTable/全量将其抹掉
            pair.targetMongo().collection(coll).insertOne(new Document("_id", -1).append("name", "sentinel_keep"));

            // 记录首轮 SNAPSHOT 历史 begin/end 耗时
            Map<String, Object> firstSnapshotMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertNotNull(firstSnapshotMs);
            Number firstBegin = (Number) firstSnapshotMs.get("begin");
            Number firstEnd = (Number) firstSnapshotMs.get("end");
            assertNotNull(firstBegin, "首轮 SNAPSHOT 完成必须记录 begin");
            assertNotNull(firstEnd, "首轮 SNAPSHOT 完成必须记录 end");
            assertTrue(firstEnd.longValue() >= firstBegin.longValue(), "首轮 SNAPSHOT end 应 >= begin");

            // 正常停机并确认本地 TaskClient 已彻底释放（防止重启竞态）
            harness.stopCleanly(taskId);
            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> !scheduler.getTaskClientMap().containsKey(taskId),
                    "停机后本地 taskClientMap 必须彻底释放再执行无重置重启");

            // 停机窗口期间源库写入增量，且修改首轮行在目标端的哨兵值验证不重扫全量
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 3).append("name", "window_cdc_3"));
            pair.sourceMongo().collection(coll).updateOne(
                    new Document("_id", 2), new Document("$set", new Document("name", "window_upd_2")));

            // 无重置原地续跑
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

            // 断言 SNAPSHOT=SKIP 且保留首轮历史 begin/end
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "SKIP", Duration.ofSeconds(30));
            Map<String, Object> restartedMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertEquals("SKIP", String.valueOf(restartedMs.get("status")));
            assertEquals(firstBegin.longValue(), ((Number) restartedMs.get("begin")).longValue(),
                    "SNAPSHOT=SKIP 必须完整保留历史 begin 时间");
            assertEquals(firstEnd.longValue(), ((Number) restartedMs.get("end")).longValue(),
                    "SNAPSHOT=SKIP 必须完整保留历史 end 时间");

            // 断言停机窗口增量无缝落库，且目标哨兵行完好存活（证明未重扫全量/未 dropTable）
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d2 = pair.targetMongo().findFirstByField(coll, "_id", 2);
                Document d3 = pair.targetMongo().findFirstByField(coll, "_id", 3);
                return d2 != null && "window_upd_2".equals(d2.getString("name"))
                        && d3 != null && "window_cdc_3".equals(d3.getString("name"));
            }, "无重置重启应直接从断点恢复停机窗口增量");
            assertNotNull(pair.targetMongo().findFirstByField(coll, "_id", -1),
                    "红线 #11：无重置重启不得重扫全量或 dropTable 误删哨兵行 _id=-1");
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01-05 D1.4 重置（renew）清空旧位点后重新启动执行完整全量")
    void eng01_05_renewClearsSyncProgressAndReRunsFullSnapshot() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("renew_full");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", 1).append("name", "orig_1"),
                new Document("_id", 2).append("name", "orig_2")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng01-05-renew",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);

        String taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 停机并手动破坏目标端 + 预置旧哨兵行，验证 renew 后重新全量重写目标
            harness.stopCleanly(taskId);
            pair.targetMongo().collection(coll).deleteOne(new Document("_id", 1));
            pair.targetMongo().collection(coll).insertOne(new Document("_id", 999).append("name", "stale_before_renew"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 3).append("name", "orig_3"));

            // 模拟 TM renew：清空 syncProgress 与 attrs.syncProgress / attrs.milestone / attrs.nodeMilestones
            Map<String, Object> taskDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(taskDoc);
            taskDoc.remove("syncProgress");
            Object attrsObj = taskDoc.get("attrs");
            if (attrsObj instanceof Map<?, ?> attrs) {
                @SuppressWarnings("unchecked")
                Map<String, Object> mutableAttrs = new LinkedHashMap<>((Map<String, Object>) attrs);
                mutableAttrs.remove("syncProgress");
                mutableAttrs.remove("milestone");
                mutableAttrs.remove("nodeMilestones");
                taskDoc.put("attrs", mutableAttrs);
            }
            taskDoc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, taskDoc);

            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(45));

            // 断言目标被重新全量写入：3 条源数据全部恢复且旧哨兵行被 dropTable 清除
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().count(coll) == 3L
                            && pair.targetMongo().findFirstByField(coll, "_id", 1) != null
                            && pair.targetMongo().findFirstByField(coll, "_id", 3) != null
                            && pair.targetMongo().findFirstByField(coll, "_id", 999) == null,
                    "renew 重置清空位点后必须重新执行完整全量并重写目标集合");

            Map<String, Object> afterRenewMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertEquals("FINISH", String.valueOf(afterRenewMs.get("status")),
                    "renew 后 SNAPSHOT 里程碑必须为 FINISH 而非 SKIP");
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01-07 D1.6 全量中途停机再重启必须重跑全量不得误标 SNAPSHOT=SKIP")
    void eng01_07_midSnapshotStopRestartMustRerunFullAndNeverMarkSkip() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("mid_snap_stop");
        String coll = pair.table();
        int totalRows = 1500;
        List<Document> docs = new ArrayList<>(totalRows);
        for (int i = 1; i <= totalRows; i++) {
            docs.add(new Document("_id", i).append("name", "row_" + i));
        }
        pair.sourceMongo().collection(coll).insertMany(docs);

        // 用纯 JS 序列化循环控速 + 1500 行超过源队列默认 1000 上限，确保全量中途停机时目标行数严格小于 1500
        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.syncPipeline(
                        taskIdHex, "it-eng01-07-mid-snap",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .addStandardJs("js-throttle-mid",
                        "var out = ''; for (var i = 0; i < 800; i++) { out = JSON.stringify(record) + i; } return record;")
                .build();
        TaskDtoBuilder.configureBatchAndConcurrency(task, 5, 2, 50L, 1, 1);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            // 等待已有部分行落目标但远未完成全部 1500 行（确保已产生 syncProgress 且 SNAPSHOT 仍为 RUNNING）
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                    () -> pair.targetMongo().count(coll) >= 2L && pair.targetMongo().count(coll) < totalRows,
                    "全量中途应已有部分行写入目标但尚未完成全部 " + totalRows + " 行");

            harness.runtime().requestStopTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> !scheduler.getTaskClientMap().containsKey(taskId),
                    "中途停机后本地 taskClientMap 必须彻底释放");
            long countAfterStop = pair.targetMongo().count(coll);
            assertTrue(countAfterStop < totalRows,
                    "全量中途停机后目标行数必须小于总量 " + totalRows + "，实际=" + countAfterStop);

            // 移除 JS 限速（替换为完整 process 函数壳透传）以便重启快速跑完，保留原 syncProgress 与未完成的 SNAPSHOT 里程碑
            Map<String, Object> taskDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(taskDoc);
            replaceJsScriptInTaskDoc(taskDoc, "js-throttle-mid", "function process(record) { return record; }");
            taskDoc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, taskDoc);

            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, totalRows, Duration.ofSeconds(60));
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            Map<String, Object> msAfterRestart = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertNotEquals("SKIP", String.valueOf(msAfterRestart.get("status")),
                    "全量中途停机重启绝不得误标 SNAPSHOT=SKIP，实际=" + msAfterRestart);
            assertEquals("FINISH", String.valueOf(msAfterRestart.get("status")));
            assertEquals("row_" + totalRows,
                    pair.targetMongo().findFirstByField(coll, "_id", totalRows).getString("name"));
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.3-01 多表全量部分表完成（表 A OVER、表 B 未完）停机无重置重启仅续跑未完成表 B")
    void eng01_3_01_multiTablePartialSnapshotSkipsOverTableAndResumesUnfinishedTableOnly() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("partial_multi");
        String tableA = pair.table() + "_a";
        String tableB = pair.table() + "_b";

        pair.sourceMongo().collection(tableA).insertMany(List.of(
                new Document("_id", 1).append("name", "a_1"),
                new Document("_id", 2).append("name", "a_2")));
        pair.sourceMongo().collection(tableB).insertMany(List.of(
                new Document("_id", 10).append("name", "b_10"),
                new Document("_id", 20).append("name", "b_20")));
        // 预先将表 A 写入目标并额外写一条校验哨兵（证明重启后不再重扫表 A）
        pair.targetMongo().collection(tableA).insertMany(List.of(
                new Document("_id", 1).append("name", "a_1_already_synced"),
                new Document("_id", 2).append("name", "a_2_already_synced")));

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                taskId, "it-eng013-01-multi-partial",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tableA, tableB));
        TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, null, null);

        // 构造表 A 已 OVER、表 B 仍 RUNNING 的真实断点（使用 PdkUtil.encodeOffset 编码 batchOffset，对齐 readBatchOffset）
        String pairKey = "[\"" + TaskDtoBuilder.SOURCE_NODE_ID + "\",\"" + TaskDtoBuilder.TARGET_NODE_ID + "\"]";
        Map<String, Object> batchOffsetMap = new LinkedHashMap<>();
        Map<String, Object> tableAMarker = new LinkedHashMap<>();
        tableAMarker.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, TableBatchReadStatus.OVER.name());
        tableAMarker.put("batch_read_connector_offset", null);
        Map<String, Object> tableBMarker = new LinkedHashMap<>();
        tableBMarker.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, TableBatchReadStatus.RUNNING.name());
        tableBMarker.put("batch_read_connector_offset", null);
        batchOffsetMap.put(tableA, tableAMarker);
        batchOffsetMap.put(tableB, tableBMarker);
        String encodedBatchOffset = io.tapdata.flow.engine.V2.util.PdkUtil.encodeOffset(batchOffsetMap);
        String batchOffsetJson;
        try {
            batchOffsetJson = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(
                    Map.of("syncStage", "INITIAL_SYNC", "batchOffset", encodedBatchOffset));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("syncProgress", new LinkedHashMap<>(Map.of(pairKey, batchOffsetJson)));
        attrs.put("milestone", new LinkedHashMap<>(Map.of(
                "SNAPSHOT", new LinkedHashMap<>(Map.of("code", "SNAPSHOT", "status", "RUNNING", "begin", System.currentTimeMillis() - 5000L)))));
        task.setAttrs(attrs);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(tableA, Stage6ALifecycleSupport.mongoIntPkFields()),
                        TaskFixture.TableModelSpec.table(tableB, Stage6ALifecycleSupport.mongoIntPkFields()))));

        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine.V2.node.hazelcast.data.pdk", "job-file-log-" + taskId)) {
            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

            // 仅全量任务完成收口且表 B 完整补齐
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_COMPLETE);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), tableB, 2L, Duration.ofSeconds(30));

            // 断言表 A 未被重扫覆盖（目标仍保留 a_1_already_synced），而表 B 已精确同步
            assertEquals("a_1_already_synced", pair.targetMongo().findFirstByField(tableA, "_id", 1).getString("name"),
                    "表 A 已标记 OVER，重启后不得重扫覆盖表 A");
            assertEquals("a_2_already_synced", pair.targetMongo().findFirstByField(tableA, "_id", 2).getString("name"));
            assertEquals("b_10", pair.targetMongo().findFirstByField(tableB, "_id", 10).getString("name"));
            assertEquals("b_20", pair.targetMongo().findFirstByField(tableB, "_id", 20).getString("name"));

            // 断言日志命中 Skip table [A] in batch read、未对表 A 启动 batch read、且对表 B 执行了 batch read
            boolean skippedTableALogged = logs.events().stream().anyMatch(e ->
                    e.message() != null && e.message().contains("Skip table [" + tableA + "] in batch read"));
            boolean startedBatchReadA = logs.events().stream().anyMatch(e ->
                    e.message() != null && e.message().contains("Starting batch read from table: " + tableA));
            boolean startedBatchReadB = logs.events().stream().anyMatch(e ->
                    e.message() != null && e.message().contains("Starting batch read from table: " + tableB));
            assertTrue(skippedTableALogged, "日志必须命中 Skip table [" + tableA + "] in batch read");
            assertFalse(startedBatchReadA, "表 A 已完成全量，重启绝不应出现 Starting batch read from table: " + tableA);
            assertTrue(startedBatchReadB, "未完成表 B 重启必须触发 Starting batch read from table: " + tableB);

            // SNAPSHOT 里程碑绝不得误标 SKIP；且锁死真实缺陷：跳过已完成表未累加 snapshotTableProgress 致任务 complete 后 SNAPSHOT 仍卡在 RUNNING
            Map<String, Object> snapMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertNotNull(snapMs);
            assertNotEquals("SKIP", String.valueOf(snapMs.get("status")), "多表部分续跑 SNAPSHOT 绝不得误标 SKIP");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#113/ENG-DEF-TBD-6A-08",
                    "HazelcastSourcePdkDataNode#doSnapshot (L501-L508) 跳过已 OVER 表时未触发 SnapshotReadTableEndAspect，致 MilestoneAspectTask (L233) snapshotTableProgress < snapshotTableCounts，任务 complete 后 SNAPSHOT 里程碑永久卡在 RUNNING",
                    "SNAPSHOT milestone must reach FINISH after task completes",
                    () -> assertEquals("FINISH", String.valueOf(snapMs.get("status")),
                            "SNAPSHOT milestone must reach FINISH after task completes, actual=" + snapMs));
        } finally {
            harness.stopIfRunning(taskId);
            pair.sourceMongo().dropCollection(tableA);
            pair.sourceMongo().dropCollection(tableB);
            pair.targetMongo().dropCollection(tableA);
            pair.targetMongo().dropCollection(tableB);
        }
    }

    @Test
    @DisplayName("ENG-01.3-02 带 syncProgress 但 DB SNAPSHOT 里程碑为 ERROR/缺失时重启重跑全量并清空 nodeMilestones")
    void eng01_3_02_errorOrMissingSnapshotMilestoneWithSyncProgressClearsNodeMilestonesAndReruns() {
        // 1. 直接验证 MilestoneAspectTask#onStart 对 ERROR 与缺失两种场景均置 isSkipSnapshot=false 并清空 nodeMilestones
        for (String scenario : List.of("ERROR", "MISSING")) {
            EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("err_ms_" + scenario.toLowerCase());
            String coll = pair.table();
            pair.sourceMongo().collection(coll).insertMany(List.of(
                    new Document("_id", 1).append("name", "ms_" + scenario + "_1"),
                    new Document("_id", 2).append("name", "ms_" + scenario + "_2")));

            String taskId = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng013-02-" + scenario,
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));

            String pairKey = "[\"" + TaskDtoBuilder.SOURCE_NODE_ID + "\",\"" + TaskDtoBuilder.TARGET_NODE_ID + "\"]";
            Map<String, Object> attrs = new LinkedHashMap<>();
            // 带 syncProgress（但表未 OVER，模拟全量异常中断后留下的 syncProgress）
            attrs.put("syncProgress", new LinkedHashMap<>(Map.of(
                    pairKey, "{\"syncStage\":\"INITIAL_SYNC\",\"batchOffsetObj\":{}}")));
            Map<String, Object> staleNodeMs = new LinkedHashMap<>();
            staleNodeMs.put("stale-ghost-node", Map.of(
                    "SNAPSHOT_READ", Map.of("code", "SNAPSHOT_READ", "status", "ERROR", "begin", 1000L, "end", 2000L)));
            attrs.put("nodeMilestones", staleNodeMs);
            if ("ERROR".equals(scenario)) {
                attrs.put("milestone", new LinkedHashMap<>(Map.of(
                        "SNAPSHOT", Map.of("code", "SNAPSHOT", "status", "ERROR", "begin", 1000L, "end", 2000L))));
            }
            task.setAttrs(attrs);

            TaskFixture.prepareCustom(harness.runtime(), task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

            try {
                harness.runtime().submitTask(task);
                harness.trackTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
                Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

                Map<String, Object> snapMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
                assertEquals("FINISH", String.valueOf(snapMs.get("status")),
                        "场景 " + scenario + " 下 SNAPSHOT 必须重跑达到 FINISH 而非 SKIP");

                // 核对旧的 stale-ghost-node 已被 onStart 清空（nodeMilestones.clear()）
                Map<String, Object> savedTask = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                assertNotNull(savedTask);
                @SuppressWarnings("unchecked")
                Map<String, Object> savedAttrs = (Map<String, Object>) savedTask.get("attrs");
                assertNotNull(savedAttrs);
                @SuppressWarnings("unchecked")
                Map<String, Object> savedNodeMs = (Map<String, Object>) savedAttrs.get("nodeMilestones");
                assertNotNull(savedNodeMs);
                assertFalse(savedNodeMs.containsKey("stale-ghost-node"),
                        "场景 " + scenario + " 重启时原 nodeMilestones 必须被 clear()，不得残留 stale-ghost-node");
            } finally {
                harness.stopIfRunning(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-01.3-03 续跑 SNAPSHOT=SKIP 状态下 setRunning/setFinish 守卫不覆写且保留历史耗时")
    void eng01_3_03_snapshotSkipGuardsPreventOverwriteBySetRunningOrSetFinish() {
        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng013-03-skip-guard",
                harness.newObjectIdHex(), harness.newObjectIdHex(), List.of("t_guard"));

        long historicalBegin = 1_700_000_000_000L;
        long historicalEnd = 1_700_000_012_345L;
        long nodeBegin = 1_700_000_001_000L;
        long nodeEnd = 1_700_000_011_000L;

        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("syncProgress", Map.of("source-db-node,target-db-node", "{\"syncStage\":\"CDC\",\"streamOffset\":\"o1\"}"));
        attrs.put("milestone", Map.of(
                "SNAPSHOT", Map.of("code", "SNAPSHOT", "status", "FINISH", "begin", historicalBegin, "end", historicalEnd)));
        attrs.put("nodeMilestones", Map.of(
                TaskDtoBuilder.SOURCE_NODE_ID, Map.of(
                        "SNAPSHOT_READ", Map.of("code", "SNAPSHOT_READ", "status", "FINISH", "begin", nodeBegin, "end", nodeEnd)),
                TaskDtoBuilder.TARGET_NODE_ID, Map.of(
                        "SNAPSHOT_WRITE", Map.of("code", "SNAPSHOT_WRITE", "status", "FINISH", "begin", nodeBegin, "end", nodeEnd))));
        task.setAttrs(attrs);

        Map<String, Object> taskDoc = harness.runtime().toMap(task);
        taskDoc.put("_id", taskIdHex);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, taskDoc);

        MilestoneAspectTask aspectTask = new MilestoneAspectTask();
        aspectTask.setTask(task);
        aspectTask.setLog(org.mockito.Mockito.mock(io.tapdata.entity.logger.Log.class));
        try {
            aspectTask.onStart(new TaskStartAspect().task(task));

            @SuppressWarnings("unchecked")
            Map<String, MilestoneEntity> milestones =
                    (Map<String, MilestoneEntity>) ReflectionTestUtils.getField(aspectTask, "milestones");
            @SuppressWarnings("unchecked")
            Map<String, Map<String, MilestoneEntity>> nodeMilestones =
                    (Map<String, Map<String, MilestoneEntity>>) ReflectionTestUtils.getField(aspectTask, "nodeMilestones");
            assertNotNull(milestones);
            assertNotNull(nodeMilestones);

            MilestoneEntity taskSnap = milestones.get("SNAPSHOT");
            MilestoneEntity srcRead = nodeMilestones.get(TaskDtoBuilder.SOURCE_NODE_ID).get("SNAPSHOT_READ");
            MilestoneEntity tgtWrite = nodeMilestones.get(TaskDtoBuilder.TARGET_NODE_ID).get("SNAPSHOT_WRITE");

            assertEquals(MilestoneStatus.SKIP, taskSnap.getStatus());
            assertEquals(MilestoneStatus.SKIP, srcRead.getStatus());
            assertEquals(MilestoneStatus.SKIP, tgtWrite.getStatus());

            // 模拟后续切面回调试图对 SKIP 态执行 setRunning / setFinish
            ReflectionTestUtils.invokeMethod(aspectTask, "setRunning", taskSnap);
            ReflectionTestUtils.invokeMethod(aspectTask, "setFinish", taskSnap);
            ReflectionTestUtils.invokeMethod(aspectTask, "setRunning", srcRead);
            ReflectionTestUtils.invokeMethod(aspectTask, "setFinish", tgtWrite);

            assertEquals(MilestoneStatus.SKIP, taskSnap.getStatus(), "setRunning/setFinish 不得覆写 SNAPSHOT=SKIP");
            assertEquals(historicalBegin, taskSnap.getBegin(), "历史 begin 耗时必须保持完整");
            assertEquals(historicalEnd, taskSnap.getEnd(), "历史 end 耗时必须保持完整");
            assertEquals(MilestoneStatus.SKIP, srcRead.getStatus(), "SNAPSHOT_READ=SKIP 不得被改回 RUNNING");
            assertEquals(nodeBegin, srcRead.getBegin());
            assertEquals(nodeEnd, srcRead.getEnd());
            assertEquals(MilestoneStatus.SKIP, tgtWrite.getStatus(), "SNAPSHOT_WRITE=SKIP 不得被改回 FINISH");
            assertEquals(nodeBegin, tgtWrite.getBegin());
            assertEquals(nodeEnd, tgtWrite.getEnd());
        } finally {
            aspectTask.onStop(new TaskStopAspect().task(task));
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskIdHex);
        }
    }

    @Test
    @DisplayName("ENG-01.3-04 嵌入式 RocksDB 外存 EngineRuntime#restartWithSameStorage() 进程级重启续跑与停机窗口零丢失")
    void eng01_3_04_embeddedRocksDbRestartWithSameStorageRecoversWindowCdcWithoutLoss() throws Exception {
        // 使用独立 EngineRuntime（默认嵌入式 RocksDB 外存）避免干扰类级共享 harness
        MongoTestGate.IsolatedMongoDatabase srcDb = MongoTestGate.openReplicaSetDatabase("rocks_src");
        MongoTestGate.IsolatedMongoDatabase tgtDb = MongoTestGate.openReplicaSetDatabase("rocks_tgt");
        String srcUri = MongoTestGate.withDatabase(srcDb.uri(), srcDb.databaseName());
        String tgtUri = MongoTestGate.withDatabase(tgtDb.uri(), tgtDb.databaseName());
        DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(srcUri, srcDb.databaseName());
        DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(tgtUri, tgtDb.databaseName());

        // 暂停共享 harness 的引擎上下文以释放单 JVM Hazelcast/单例绑定，并在 finally 中重建
        EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
        cfg.connectorJarDir = io.tapdata.testsupport.RealConnectorGate.resolvePreferredJarDir().toFile();
        cfg.port = 0; // 自动分配临时 MockTM 端口，不与主 harness 端口冲突

        // 关闭主 harness 避免单 JVM 内双 Hazelcast 实例干扰静态 HazelcastUtil，结束后再无缝恢复
        harness.close();
        harness = null;

        EngineRuntime isolatedRt = null;
        String taskId = null;
        try {
            isolatedRt = EngineRuntime.start(cfg);
            String coll = "it_rocks_restart_" + new ObjectId().toHexString().substring(16);
            srcMongo.collection(coll).insertMany(List.of(
                    new Document("_id", 1).append("name", "init_1"),
                    new Document("_id", 2).append("name", "init_2"),
                    new Document("_id", 3).append("name", "init_3")));

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.mongodbUri(new ObjectId().toHexString(), srcUri, srcDb.databaseName())
                    .name("rocks-src-" + coll);
            TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.mongodbUri(new ObjectId().toHexString(), tgtUri, tgtDb.databaseName())
                    .name("rocks-tgt-" + coll);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    new ObjectId().toHexString(), "it-eng013-04-rocksdb-restart",
                    srcSpec.id, tgtSpec.id, List.of(coll));
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);
            TaskFixture.prepareCustom(isolatedRt, task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

            taskId = isolatedRt.submitTask(task);
            isolatedRt.awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            isolatedRt.awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitMongoCount(tgtMongo, coll, 3L, Duration.ofSeconds(45));
            Stage6ALifecycleSupport.awaitMilestoneStatus(isolatedRt.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 预置目标哨兵行验证重启不重扫全量
            tgtMongo.collection(coll).insertOne(new Document("_id", -10).append("name", "rocks_sentinel"));

            // 停机并调用 restartWithSameStorage（复用同一嵌入式 RocksDB 目录与同一 MockTM）
            isolatedRt.requestStopTask(taskId);
            isolatedRt.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");

            // 停机窗口写入 I/U/D 全量变更
            srcMongo.collection(coll).insertOne(new Document("_id", 4).append("name", "window_ins_4"));
            srcMongo.collection(coll).updateOne(
                    new Document("_id", 1), new Document("$set", new Document("name", "window_upd_1")));
            srcMongo.collection(coll).deleteOne(new Document("_id", 2));

            isolatedRt = isolatedRt.restartWithSameStorage();
            isolatedRt.resubmitExistingTask(taskId);
            isolatedRt.awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            Stage6ALifecycleSupport.awaitMilestoneStatus(isolatedRt.tm(), taskId, "SNAPSHOT", "SKIP", Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(200), () -> {
                Document d1 = tgtMongo.findFirstByField(coll, "_id", 1);
                Document d2 = tgtMongo.findFirstByField(coll, "_id", 2);
                Document d4 = tgtMongo.findFirstByField(coll, "_id", 4);
                return d1 != null && "window_upd_1".equals(d1.getString("name"))
                        && d2 == null
                        && d4 != null && "window_ins_4".equals(d4.getString("name"));
            }, "RocksDB 同外存重启后停机窗口 I/U/D 变更必须 100% 落目标");

            assertNotNull(tgtMongo.findFirstByField(coll, "_id", -10),
                    "RocksDB 同外存重启不重扫全量，目标哨兵行 _id=-10 必须完好存活");

            isolatedRt.requestStopTask(taskId);
            isolatedRt.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
        } finally {
            if (isolatedRt != null) {
                isolatedRt.close();
            }
            srcMongo.close();
            tgtMongo.close();
            srcDb.close();
            tgtDb.close();
            harness = EngineFeatureHarness.openWithoutDbForge();
        }
    }

    @Test
    @DisplayName("ENG-01.3-08 引擎重启接管运行中任务前自动经 CAS 清理旧 JVM 残留的 BLOCKED 心跳恢复态")
    void eng01_3_08_engineStartClearsStaleBlockedHeartbeatRecoveryViaCasAndQueuesTask() {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        String taskIdHex = harness.newObjectIdHex();
        String recoveryId = "rec-stale-" + taskIdHex.substring(16);
        long now = System.currentTimeMillis();

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng013-08-stale-blocked",
                harness.newObjectIdHex(), harness.newObjectIdHex(), List.of("t_hb_resume"));
        task.setStatus(TaskDto.STATUS_RUNNING);
        task.setAgentId(harness.runtime().getInstanceNo());
        task.setTaskRecordId("rec-run-1");
        task.setLastStartDate(now - 60_000L);

        Map<String, Object> staleRecovery = new LinkedHashMap<>();
        staleRecovery.put("id", recoveryId);
        staleRecovery.put("state", "BLOCKED");
        staleRecovery.put("requestedAt", now - 30_000L);
        staleRecovery.put("updatedAt", now - 20_000L);
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put(HeartbeatWatchdog.RECOVERY, staleRecovery);
        task.setAttrs(attrs);

        Map<String, Object> doc = harness.runtime().toMap(task);
        doc.put("_id", taskIdHex);
        doc.put("status", TaskDto.STATUS_RUNNING);
        doc.put("agentId", harness.runtime().getInstanceNo());
        doc.put("taskRecordId", "rec-run-1");
        doc.put("lastStartDate", now - 60_000L);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);

        @SuppressWarnings("unchecked")
        Map<String, TaskDto> pendingMap =
                (Map<String, TaskDto>) ReflectionTestUtils.getField(scheduler, "engineStartPendingTaskMap");
        @SuppressWarnings("unchecked")
        BlockingQueue<TaskDto> startQueue =
                (BlockingQueue<TaskDto>) ReflectionTestUtils.getField(scheduler, "engineStartTaskQueue");
        assertNotNull(pendingMap);
        assertNotNull(startQueue);

        try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
            scheduler.runTaskIfNeedWhenEngineStart();

            // 断言 MockTM 中的 attrs.heartbeatRecovery.state 已被 CAS 置为 CANCELLED
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100), () -> {
                Map<String, Object> updated = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskIdHex);
                if (updated == null || !(updated.get("attrs") instanceof Map<?, ?> a)) {
                    return false;
                }
                Object rec = a.get(HeartbeatWatchdog.RECOVERY);
                return rec instanceof Map<?, ?> m
                        && recoveryId.equals(m.get("id"))
                        && "CANCELLED".equals(m.get("state"));
            }, "runTaskIfNeedWhenEngineStart 必须经 CAS 将旧 BLOCKED 心跳恢复态置为 CANCELLED");

            assertTrue(logs.contains("INFO", "Cleared stale heartbeat recovery state 'BLOCKED'"),
                    "应记录清理旧 BLOCKED 心跳恢复态日志");

            // 验证不再处于 pending 态，不会永久压制常规错误重试
            Map<String, Object> updatedDoc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskIdHex);
            @SuppressWarnings("unchecked")
            Map<String, Object> updatedRec = (Map<String, Object>) ((Map<String, Object>) updatedDoc.get("attrs"))
                    .get(HeartbeatWatchdog.RECOVERY);
            assertFalse(HeartbeatWatchdog.pending(updatedRec), "CANCELLED 不应再视为 pending 恢复态");
        } finally {
            pendingMap.remove(taskIdHex);
            startQueue.removeIf(t -> t != null && t.getId() != null && taskIdHex.equals(t.getId().toHexString()));
            harness.stopIfRunning(taskIdHex);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskIdHex);
        }
    }

    @Test
    @DisplayName("ENG-01.3-09 MilestoneAspectTask#onStop 无 ERROR 清理 Prometheus 指标与有 ERROR 保留现场指标对照")
    void eng01_3_09_onStopClearsPrometheusOnCleanStopAndRetainsOnError() {
        @SuppressWarnings("unchecked")
        Map<String, List<?>> promCache =
                (Map<String, List<?>>) ReflectionTestUtils.getField(MilestoneAspectTask.class, "PROMETHEUS_CACHE_MAP");
        assertNotNull(promCache);

        // 对照 A：正常完成无 ERROR → onStop 清除缓存并将 TASK_MILESTONE_STATUS / TASK_MILESTONE_TIME 复位为 -1
        String cleanId = harness.newObjectIdHex();
        TaskDto cleanTask = TaskDtoBuilder.buildFullSyncTask(
                cleanId, "it-eng013-09-clean", harness.newObjectIdHex(), harness.newObjectIdHex(), List.of("t_clean"));
        Map<String, Object> cleanDoc = harness.runtime().toMap(cleanTask);
        cleanDoc.put("_id", cleanId);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, cleanDoc);

        MilestoneAspectTask cleanAspect = new MilestoneAspectTask();
        cleanAspect.setTask(cleanTask);
        cleanAspect.setLog(org.mockito.Mockito.mock(io.tapdata.entity.logger.Log.class));
        try {
            cleanAspect.onStart(new TaskStartAspect().task(cleanTask));
            ReflectionTestUtils.invokeMethod(cleanAspect, "reportMilestoneStatus", "SNAPSHOT", MilestoneStatus.FINISH);
            ReflectionTestUtils.invokeMethod(cleanAspect, "reportMilestoneTime", "SNAPSHOT", MilestoneStatus.FINISH, 123L);

            assertTrue(promCache.containsKey(cleanId + "_status"), "停机前 status 缓存必须存在");
            assertTrue(promCache.containsKey(cleanId + "_time"), "停机前 time 缓存必须存在");

            cleanAspect.onStop(new TaskStopAspect().task(cleanTask));

            assertFalse(promCache.containsKey(cleanId + "_status"), "无 ERROR 停机后 status 缓存必须清除");
            assertFalse(promCache.containsKey(cleanId + "_time"), "无 ERROR 停机后 time 缓存必须清除");
            Gauge cleanStatusGauge = Metrics.globalRegistry.find(PrometheusName.TASK_MILESTONE_STATUS)
                    .tag("task_id", cleanId).tag("milestone", "SNAPSHOT").tag("milestone_status", "finish").gauge();
            Gauge cleanTimeGauge = Metrics.globalRegistry.find(PrometheusName.TASK_MILESTONE_TIME)
                    .tag("task_id", cleanId).tag("milestone", "SNAPSHOT").tag("milestone_status", "finish").gauge();
            assertNotNull(cleanStatusGauge);
            assertNotNull(cleanTimeGauge);
            assertEquals(-1.0d, cleanStatusGauge.value(), 0.001d, "无 ERROR 停机后 STATUS gauge 必须复位为 -1");
            assertEquals(-1.0d, cleanTimeGauge.value(), 0.001d, "无 ERROR 停机后 TIME gauge 必须复位为 -1");
        } finally {
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, cleanId);
        }

        // 对照 B：存在 ERROR 里程碑 → onStop 保留缓存与 ERROR 指标不被 -1 抹除
        String errId = harness.newObjectIdHex();
        TaskDto errTask = TaskDtoBuilder.buildFullSyncTask(
                errId, "it-eng013-09-error", harness.newObjectIdHex(), harness.newObjectIdHex(), List.of("t_err"));
        Map<String, Object> errDoc = harness.runtime().toMap(errTask);
        errDoc.put("_id", errId);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, errDoc);

        MilestoneAspectTask errAspect = new MilestoneAspectTask();
        errAspect.setTask(errTask);
        errAspect.setLog(org.mockito.Mockito.mock(io.tapdata.entity.logger.Log.class));
        try {
            errAspect.onStart(new TaskStartAspect().task(errTask));
            MilestoneEntity errEntity = new MilestoneEntity("SNAPSHOT", MilestoneStatus.RUNNING);
            errEntity.setBegin(System.currentTimeMillis() - 500L);
            ReflectionTestUtils.invokeMethod(errAspect, "setError", new RuntimeException("boom_09"), errEntity);

            errAspect.onStop(new TaskStopAspect().task(errTask));

            assertTrue(promCache.containsKey(errId + "_status"), "含 ERROR 停机后必须保留 status 缓存现场");
            assertTrue(promCache.containsKey(errId + "_time"), "含 ERROR 停机后必须保留 time 缓存现场");
            Gauge errStatusGauge = Metrics.globalRegistry.find(PrometheusName.TASK_MILESTONE_STATUS)
                    .tag("task_id", errId).tag("milestone", "SNAPSHOT").tag("milestone_status", "error").gauge();
            Gauge errTimeGauge = Metrics.globalRegistry.find(PrometheusName.TASK_MILESTONE_TIME)
                    .tag("task_id", errId).tag("milestone", "SNAPSHOT").tag("milestone_status", "error").gauge();
            assertNotNull(errStatusGauge);
            assertNotNull(errTimeGauge);
            assertEquals(1.0d, errStatusGauge.value(), 0.001d, "含 ERROR 停机后 ERROR 状态指标不得被 -1 抹除");
            assertTrue(errTimeGauge.value() >= 0.0d, "含 ERROR 停机后 ERROR 耗时指标不得被 -1 抹除，实际=" + errTimeGauge.value());
        } finally {
            promCache.remove(errId + "_status");
            promCache.remove(errId + "_time");
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, errId);
        }
    }

    @Test
    @DisplayName("ENG-01.3-10 大表分页全量中途触发 STOP_GRACEFUL 不得将当前未完表误标 OVER，无重置重启必补齐")
    void eng01_3_10_gracefulStopDuringPagedSnapshotDoesNotMarkTableOver() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("paged_stop_over");
        String coll = pair.table();
        int totalRows = 200;
        List<Document> docs = new ArrayList<>(totalRows);
        for (int i = 1; i <= totalRows; i++) {
            docs.add(new Document("_id", i).append("name", "paged_" + i));
        }
        pair.sourceMongo().collection(coll).insertMany(docs);

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.syncPipeline(
                        taskIdHex, "it-eng013-10-paged-stop",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .addStandardJs("js-paged-slow",
                        "var out = ''; for (var i = 0; i < 600; i++) { out = JSON.stringify(record) + i; } return record;")
                .build();
        TaskDtoBuilder.configureBatchAndConcurrency(task, 2, 2, 100L, 1, 1);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                    () -> pair.targetMongo().count(coll) >= 2L && pair.targetMongo().count(coll) < totalRows,
                    "分页全量中途应已部分写入但未完成全部 80 行");

            // 触发 STOP_GRACEFUL
            harness.runtime().requestStopTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");

            // 检查上报的 syncProgress：绝不可将该未完表标记为 OVER
            Map<String, Object> docAfterStop = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(docAfterStop);
            String progressRaw = String.valueOf(docAfterStop.get("syncProgress"));
            assertFalse(progressRaw.contains("\"" + coll + "\":{\"batch_read_connector_status\":\"OVER\"")
                            || progressRaw.contains("batch_read_connector_status\":\"OVER"),
                    "STOP_GRACEFUL 中途停机绝不得将未完表 " + coll + " 误标 TableBatchReadStatus.OVER，实际=" + progressRaw);

            // 去掉人工限速后无重置重启，验证必须完整重跑该表全量并逐行一致
            replaceJsScriptInTaskDoc(docAfterStop, "js-paged-slow", "function process(record) { return record; }");
            docAfterStop.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, docAfterStop);

            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, totalRows, Duration.ofSeconds(60));
            for (int probe : new int[]{1, 40, totalRows}) {
                Document d = pair.targetMongo().findFirstByField(coll, "_id", probe);
                assertNotNull(d, "重启后应补齐行 _id=" + probe);
                assertEquals("paged_" + probe, d.getString("name"));
            }
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @SuppressWarnings("unchecked")
    private static void replaceJsScriptInTaskDoc(Map<String, Object> taskDoc, String jsNodeId, String newScript) {
        Object dagObj = taskDoc.get("dag");
        if (!(dagObj instanceof Map<?, ?> dag)) {
            return;
        }
        Object nodesObj = dag.get("nodes");
        if (!(nodesObj instanceof List<?> nodes)) {
            return;
        }
        for (Object item : nodes) {
            if (item instanceof Map<?, ?> nodeMap && jsNodeId.equals(nodeMap.get("id"))) {
                ((Map<String, Object>) nodeMap).put("script", newScript);
            }
        }
    }
}
