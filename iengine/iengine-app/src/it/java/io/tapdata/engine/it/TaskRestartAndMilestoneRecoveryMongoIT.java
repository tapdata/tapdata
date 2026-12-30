package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Metrics;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadBeginAspect;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.firedome.PrometheusName;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.util.PdkUtil;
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
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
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

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng01-04-restart-skip",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);

        harness.trackTask(taskId);
        try {
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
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

            // 正常停机并确认本地 TaskClient 已彻底释放
            harness.stopCleanly(taskId);
            awaitTaskClientFullyReleased(taskId);

            // 停机窗口期间源库写入增量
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

            // 断言停机窗口增量无缝落库，且目标哨兵行完好存活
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

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng01-05-renew",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);

        harness.trackTask(taskId);
        try {
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 停机并手动破坏目标端 + 预置旧哨兵行，验证 renew 后重新全量重写目标
            harness.stopCleanly(taskId);
            awaitTaskClientFullyReleased(taskId);
            pair.targetMongo().collection(coll).deleteOne(new Document("_id", 1));
            pair.targetMongo().collection(coll).insertOne(new Document("_id", 999).append("name", "stale_before_renew"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 3).append("name", "orig_3"));

            // 记录首轮 SNAPSHOT 结束时间，并用 SnapshotReadBeginAspect 精准捕获 renew 重启实际触发全新全量（即使 3 行极快完成跨越 2s 轮询采样）
            Map<String, Object> firstSnapMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertNotNull(firstSnapMs);
            long firstSnapEnd = ((Number) firstSnapMs.get("end")).longValue();

            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            AtomicBoolean renewSnapshotBegan = new AtomicBoolean(false);
            AspectObserver<SnapshotReadBeginAspect> snapBeginObs = aspect -> {
                if (aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    renewSnapshotBegan.set(true);
                }
            };
            aspectManager.registerAspectObserver(SnapshotReadBeginAspect.class, 1, snapBeginObs);
            try {
                int msSnapshotsBeforeRenew = harness.tm().getMilestoneSnapshots(taskId).size();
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

                assertTrue(renewSnapshotBegan.get(),
                        "renew 重启必须真实触发 SnapshotReadBeginAspect 进入 SNAPSHOT=RUNNING 阶段");
                List<Map<String, Object>> afterSnapshots = harness.tm().getMilestoneSnapshots(taskId);
                List<Map<String, Object>> renewRound = afterSnapshots.size() > msSnapshotsBeforeRenew
                        ? afterSnapshots.subList(msSnapshotsBeforeRenew, afterSnapshots.size())
                        : afterSnapshots;
                boolean observedSkip = renewRound.stream().anyMatch(ms ->
                        ms.get("SNAPSHOT") instanceof Map<?, ?> m && "SKIP".equals(String.valueOf(m.get("status"))));
                assertFalse(observedSkip, "renew 后重跑全量绝不得出现 SNAPSHOT=SKIP");

                // 逐行断言目标被重新全量写入：3 条源数据逐行匹配且旧哨兵行被 dropTable 清除
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                        () -> pair.targetMongo().count(coll) == 3L
                                && pair.targetMongo().findFirstByField(coll, "_id", 999) == null,
                        "renew 重置清空位点后必须重新执行完整全量并重写目标集合");
                for (int i = 1; i <= 3; i++) {
                    Document d = pair.targetMongo().findFirstByField(coll, "_id", i);
                    assertNotNull(d, "renew 后必须恢复行 _id=" + i);
                    assertEquals("orig_" + i, d.getString("name"));
                }

                Map<String, Object> afterRenewMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
                assertEquals("FINISH", String.valueOf(afterRenewMs.get("status")),
                        "renew 后 SNAPSHOT 里程碑必须为 FINISH 而非 SKIP");
                assertTrue(((Number) afterRenewMs.get("begin")).longValue() >= firstSnapEnd,
                        "renew 后全新全量的 SNAPSHOT begin 必须晚于首轮结束时间（证明非复用旧历史耗时）");
            } finally {
                aspectManager.unregisterAspectObserver(SnapshotReadBeginAspect.class, snapBeginObs);
            }
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01-07 D1.6 全量中途停机再重启必须重跑全量不得误标 SNAPSHOT=SKIP")
    void eng01_07_midSnapshotStopRestartMustRerunFullAndNeverMarkSkip() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("mid_snap_stop");
        String coll = pair.table();
        int totalRows = 200;
        List<Document> docs = new ArrayList<>(totalRows);
        for (int i = 1; i <= totalRows; i++) {
            docs.add(new Document("_id", i).append("name", "row_" + i));
        }
        pair.sourceMongo().collection(coll).insertMany(docs);

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.syncPipeline(
                        taskId, "it-eng01-07-mid-snap",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .build();
        TaskDtoBuilder.configureBatchAndConcurrency(task, 20, 20, 50L, 1, 1);
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AtomicBoolean blockFirstRun = new AtomicBoolean(true);
        AtomicInteger batchReadStarts = new AtomicInteger(0);
        AtomicInteger firstRunReadCount = new AtomicInteger(0);
        AtomicInteger secondRunReadCount = new AtomicInteger(0);
        CountDownLatch firstBatchReached = new CountDownLatch(1);
        CountDownLatch releaseBlock = new CountDownLatch(1);

        AspectObserver<BatchReadFuncAspect> observer = aspect -> {
            if (aspect.getDataProcessorContext() == null
                    || aspect.getDataProcessorContext().getTaskDto() == null
                    || !taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                return;
            }
            int runNo = batchReadStarts.incrementAndGet();
            aspect.enqueuedConsumer(events -> {
                if (events != null) {
                    if (runNo == 1) {
                        firstRunReadCount.addAndGet(events.size());
                    } else {
                        secondRunReadCount.addAndGet(events.size());
                    }
                }
                if (runNo == 1 && blockFirstRun.get()) {
                    firstBatchReached.countDown();
                    try {
                        // 阻塞在首轮第 1 批之后，直到引擎真实停机中断当前源读线程或测试显式释放，防止停机前偷跑读完 200 行
                        releaseBlock.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
        };

        harness.trackTask(taskId);
        aspectManager.registerAspectObserver(BatchReadFuncAspect.class, 1, observer);
        try {
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

            // 等待源端读取首批进入阻塞点，确认目标仅落部分行且远未完成全部 200 行
            assertTrue(firstBatchReached.await(45, TimeUnit.SECONDS), "首轮全量必须进入源端 batchRead 回调");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> pair.targetMongo().count(coll) >= 1L && pair.targetMongo().count(coll) < totalRows,
                    "全量中途应已有部分行写入目标但尚未完成全部 " + totalRows + " 行");
            assertTrue(firstRunReadCount.get() < totalRows,
                    "首轮在源端阻塞点停机前不得读完全部 " + totalRows + " 行，实际=" + firstRunReadCount.get());

            // 触发停机（不提前释放 releaseBlock，让引擎停机链路直接中断阻塞中的源读线程收口，杜绝偷跑读完剩余 180 行）
            harness.runtime().requestStopTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
            releaseBlock.countDown();
            awaitTaskClientFullyReleased(taskId);

            long countAfterStop = pair.targetMongo().count(coll);
            assertTrue(countAfterStop < totalRows,
                    "全量中途停机后目标行数必须小于总量 " + totalRows + "，实际=" + countAfterStop);

            // 解除阻塞无重置重启，验证必须完整重读全表并逐行比对全部 200 行
            blockFirstRun.set(false);
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, totalRows, Duration.ofSeconds(60));
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            assertTrue(batchReadStarts.get() >= 2, "重启必须重新进入该表全量读取，实际 batchReadStarts=" + batchReadStarts.get());
            assertEquals(totalRows, secondRunReadCount.get(),
                    "重启后必须完整重读全部 " + totalRows + " 行，实际=" + secondRunReadCount.get());

            Map<String, Object> msAfterRestart = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
            assertNotEquals("SKIP", String.valueOf(msAfterRestart.get("status")),
                    "全量中途停机重启绝不得误标 SNAPSHOT=SKIP，实际=" + msAfterRestart);
            assertEquals("FINISH", String.valueOf(msAfterRestart.get("status")));

            for (int i = 1; i <= totalRows; i++) {
                Document d = pair.targetMongo().findFirstByField(coll, "_id", i);
                assertNotNull(d, "重启后目标缺行 _id=" + i);
                assertEquals("row_" + i, d.getString("name"), "重启后目标行内容不匹配 _id=" + i);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("ENG-01-07 被中断", e);
        } finally {
            releaseBlock.countDown();
            aspectManager.unregisterAspectObserver(BatchReadFuncAspect.class, observer);
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.3-01 多表全量部分表完成（表 A OVER、表 B 未完）停机无重置重启仅续跑未完成表 B")
    void eng01_3_01_multiTablePartialSnapshotSkipsOverTableAndResumesUnfinishedTableOnly() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("partial_multi");
        String tableA = pair.table() + "_a";
        String tableB = pair.table() + "_b";

        String taskId = harness.newObjectIdHex();
        harness.trackTask(taskId);
        try {
            pair.sourceMongo().collection(tableA).insertMany(List.of(
                    new Document("_id", 1).append("name", "a_1"),
                    new Document("_id", 2).append("name", "a_2")));
            pair.sourceMongo().collection(tableB).insertMany(List.of(
                    new Document("_id", 10).append("name", "b_10"),
                    new Document("_id", 20).append("name", "b_20")));
            // 预先将表 A 写入目标并保留特殊校验值，用于证明重启后未重扫覆盖表 A
            pair.targetMongo().collection(tableA).insertMany(List.of(
                    new Document("_id", 1).append("name", "a_1_already_synced"),
                    new Document("_id", 2).append("name", "a_2_already_synced")));

            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskId, "it-eng013-01-multi-partial",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tableA, tableB));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, null, null);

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
            String encodedBatchOffset = PdkUtil.encodeOffset(batchOffsetMap);
            String batchOffsetJson;
            try {
                batchOffsetJson = OBJECT_MAPPER.writeValueAsString(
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
                harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

                // 全量任务完成收口且表 B 完整补齐，等待本地 TaskClient 彻底释放保证最终里程碑已上报稳定
                harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_COMPLETE);
                awaitTaskClientFullyReleased(taskId);
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), tableB, 2L, Duration.ofSeconds(30));

                // 断言表 A 未被重扫覆盖，而表 B 已精确同步
                assertEquals("a_1_already_synced", pair.targetMongo().findFirstByField(tableA, "_id", 1).getString("name"),
                        "表 A 已标记 OVER，重启后不得重扫覆盖表 A");
                assertEquals("a_2_already_synced", pair.targetMongo().findFirstByField(tableA, "_id", 2).getString("name"));
                assertEquals("b_10", pair.targetMongo().findFirstByField(tableB, "_id", 10).getString("name"));
                assertEquals("b_20", pair.targetMongo().findFirstByField(tableB, "_id", 20).getString("name"));

                // 断言日志命中 Skip table [A]、未对表 A 启动 batch read、且对表 B 执行了 batch read
                boolean skippedTableALogged = logs.events().stream().anyMatch(e ->
                        e.message() != null && e.message().contains("Skip table [" + tableA + "] in batch read"));
                boolean startedBatchReadA = logs.events().stream().anyMatch(e ->
                        e.message() != null && e.message().contains("Starting batch read from table: " + tableA));
                boolean startedBatchReadB = logs.events().stream().anyMatch(e ->
                        e.message() != null && e.message().contains("Starting batch read from table: " + tableB));
                assertTrue(skippedTableALogged, "日志必须命中 Skip table [" + tableA + "] in batch read");
                assertFalse(startedBatchReadA, "表 A 已完成全量，重启绝不应出现 Starting batch read from table: " + tableA);
                assertTrue(startedBatchReadB, "未完成表 B 重启必须触发 Starting batch read from table: " + tableB);

                // 等待里程碑稳定落库后核对精确缺陷签名：任务正常 complete，SNAPSHOT 绝不为 SKIP；
                // 若未达 FINISH，必须严格命中 status=RUNNING && progress=1 && totals=2（排除 ERROR/缺失等其他故障被误吞）
                ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100), () -> {
                    Map<String, Object> ms = harness.tm().getLatestMilestone(taskId);
                    if (ms == null || !(ms.get("SNAPSHOT") instanceof Map<?, ?> sm)) {
                        return false;
                    }
                    return sm.get("progress") != null && sm.get("totals") != null;
                }, "任务完成后 SNAPSHOT 里程碑必须上报 progress/totals");

                Map<String, Object> snapMs = Stage6ALifecycleSupport.milestoneEntry(harness.tm(), taskId, "SNAPSHOT");
                assertNotNull(snapMs);
                String status = String.valueOf(snapMs.get("status"));
                long progress = ((Number) snapMs.get("progress")).longValue();
                long totals = ((Number) snapMs.get("totals")).longValue();
                assertNotEquals("SKIP", status, "多表部分续跑 SNAPSHOT 绝不得误标 SKIP");
                assertNotEquals("ERROR", status, "任务正常完成，SNAPSHOT 绝不得为 ERROR");
                assertEquals(2L, totals, "双表全量 SNAPSHOT totals 必须为 2");

                // 仅允许精确旧缺陷签名（RUNNING + progress=1/2）或修复后正确签名（FINISH + progress=2/2）
                boolean exactOldDefectSignature = "RUNNING".equals(status) && progress == 1L && totals == 2L;
                boolean exactFixedSignature = "FINISH".equals(status) && progress == 2L && totals == 2L;
                assertTrue(exactOldDefectSignature || exactFixedSignature,
                        "SNAPSHOT 里程碑出现预期外状态（既非已知缺陷 RUNNING 1/2 也非修复后 FINISH 2/2）: " + snapMs);

                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#113/ENG-DEF-TBD-6A-08",
                        "HazelcastSourcePdkDataNode#doSnapshot (L501-L508) 跳过已 OVER 表时未触发 SnapshotReadTableEndAspect，致 MilestoneAspectTask (L233) snapshotTableProgress=1 < snapshotTableCounts=2，任务 complete 后 SNAPSHOT 里程碑永久卡在 RUNNING",
                        "SNAPSHOT milestone must reach FINISH with progress=2/2 after task completes",
                        () -> assertTrue("FINISH".equals(status) && progress == 2L,
                                "SNAPSHOT milestone must reach FINISH with progress=2/2 after task completes, actual=" + snapMs));
            }
        } finally {
            harness.stopIfRunning(taskId);
            pair.sourceMongo().dropCollection(tableA);
            pair.sourceMongo().dropCollection(tableB);
            pair.targetMongo().dropCollection(tableA);
            pair.targetMongo().dropCollection(tableB);
        }
    }

    @Test
    @DisplayName("ENG-01.3-02 带 syncProgress 但 DB SNAPSHOT 里程碑为 ERROR/RUNNING/缺失时重启重跑全量并清空 nodeMilestones")
    void eng01_3_02_errorOrMissingSnapshotMilestoneWithSyncProgressClearsNodeMilestonesAndReruns() {
        for (String scenario : List.of("ERROR", "RUNNING", "MISSING")) {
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
            attrs.put("syncProgress", new LinkedHashMap<>(Map.of(
                    pairKey, "{\"syncStage\":\"INITIAL_SYNC\",\"batchOffsetObj\":{}}")));
            Map<String, Object> staleNodeMs = new LinkedHashMap<>();
            staleNodeMs.put("stale-ghost-node", Map.of(
                    "SNAPSHOT_READ", Map.of("code", "SNAPSHOT_READ", "status", "ERROR", "begin", 1000L, "end", 2000L)));
            attrs.put("nodeMilestones", staleNodeMs);
            if ("ERROR".equals(scenario) || "RUNNING".equals(scenario)) {
                attrs.put("milestone", new LinkedHashMap<>(Map.of(
                        "SNAPSHOT", new LinkedHashMap<>(Map.of("code", "SNAPSHOT", "status", scenario, "begin", 1000L, "end", 2000L)))));
            }
            task.setAttrs(attrs);

            TaskFixture.prepareCustom(harness.runtime(), task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

            harness.trackTask(taskId);
            try {
                harness.runtime().submitTask(task);
                harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
                Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

                // 逐行核对目标文档内容与源完全一致
                for (int i = 1; i <= 2; i++) {
                    Document d = pair.targetMongo().findFirstByField(coll, "_id", i);
                    assertNotNull(d, "场景 " + scenario + " 目标缺行 _id=" + i);
                    assertEquals("ms_" + scenario + "_" + i, d.getString("name"));
                }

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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try {
            MongoTestGate.IsolatedMongoDatabase srcDb = MongoTestGate.openReplicaSetDatabase("rocks_src");
            cleanup.register(srcDb::close);
            MongoTestGate.IsolatedMongoDatabase tgtDb = MongoTestGate.openReplicaSetDatabase("rocks_tgt");
            cleanup.register(tgtDb::close);

            String srcUri = MongoTestGate.withDatabase(srcDb.uri(), srcDb.databaseName());
            String tgtUri = MongoTestGate.withDatabase(tgtDb.uri(), tgtDb.databaseName());
            DirectDbVerifiers.DirectMongoVerifier srcMongo = DirectDbVerifiers.mongo(srcUri, srcDb.databaseName());
            cleanup.register(srcMongo::close);
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = DirectDbVerifiers.mongo(tgtUri, tgtDb.databaseName());
            cleanup.register(tgtMongo::close);

            // 关闭主 harness 避免单 JVM 内双 Hazelcast 实例干扰，并立即注册重建兜底
            harness.close();
            harness = null;
            cleanup.register(() -> {
                if (harness == null) {
                    harness = EngineFeatureHarness.openWithoutDbForge();
                }
            });

            EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
            cfg.connectorJarDir = io.tapdata.testsupport.RealConnectorGate.resolvePreferredJarDir().toFile();
            cfg.port = 0;

            final EngineRuntime[] rtHolder = new EngineRuntime[1];
            cleanup.register(() -> {
                if (rtHolder[0] != null) {
                    rtHolder[0].close();
                    rtHolder[0] = null;
                }
            });

            rtHolder[0] = EngineRuntime.start(cfg);
            String coll = "it_rocks_restart_" + new ObjectId().toHexString().substring(16);
            srcMongo.collection(coll).insertMany(List.of(
                    new Document("_id", 1).append("name", "init_1"),
                    new Document("_id", 2).append("name", "init_2"),
                    new Document("_id", 3).append("name", "init_3")));

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.mongodbUri(new ObjectId().toHexString(), srcUri, srcDb.databaseName())
                    .name("rocks-src-" + coll);
            TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.mongodbUri(new ObjectId().toHexString(), tgtUri, tgtDb.databaseName())
                    .name("rocks-tgt-" + coll);

            String taskId = new ObjectId().toHexString();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng013-04-rocksdb-restart",
                    srcSpec.id, tgtSpec.id, List.of(coll));
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);
            TaskFixture.prepareCustom(rtHolder[0], task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

            rtHolder[0].submitTask(task);
            rtHolder[0].awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            rtHolder[0].awaitSyncStage(taskId, "CDC", 90);
            EngineFeatureHarness.awaitMongoCount(tgtMongo, coll, 3L, Duration.ofSeconds(45));
            Stage6ALifecycleSupport.awaitMilestoneStatus(rtHolder[0].tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 预置目标哨兵行验证重启不重扫全量
            tgtMongo.collection(coll).insertOne(new Document("_id", -10).append("name", "rocks_sentinel"));

            // 停机并彻底关闭旧引擎进程上下文（保留 RocksDB 目录与 MockTM）
            rtHolder[0].requestStopTask(taskId);
            rtHolder[0].awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
            rtHolder[0].closeEngineOnly();

            // 在引擎完全关闭窗口内向源库写入 I/U/D 全量变更，确保证明引擎关闭窗口恢复而非关闭前预读
            srcMongo.collection(coll).insertOne(new Document("_id", 4).append("name", "window_ins_4"));
            srcMongo.collection(coll).updateOne(
                    new Document("_id", 1), new Document("$set", new Document("name", "window_upd_1")));
            srcMongo.collection(coll).deleteOne(new Document("_id", 2));

            // 进程级重启挂载同一嵌入式 RocksDB 外存并恢复任务
            rtHolder[0] = rtHolder[0].restartWithSameStorage();
            rtHolder[0].resubmitExistingTask(taskId);
            rtHolder[0].awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            Stage6ALifecycleSupport.awaitMilestoneStatus(rtHolder[0].tm(), taskId, "SNAPSHOT", "SKIP", Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(200), () -> {
                Document d1 = tgtMongo.findFirstByField(coll, "_id", 1);
                Document d2 = tgtMongo.findFirstByField(coll, "_id", 2);
                Document d4 = tgtMongo.findFirstByField(coll, "_id", 4);
                return d1 != null && "window_upd_1".equals(d1.getString("name"))
                        && d2 == null
                        && d4 != null && "window_ins_4".equals(d4.getString("name"));
            }, "RocksDB 同外存重启后引擎关闭窗口 I/U/D 变更必须 100% 落目标");

            assertNotNull(tgtMongo.findFirstByField(coll, "_id", -10),
                    "RocksDB 同外存重启不重扫全量，目标哨兵行 _id=-10 必须完好存活");

            rtHolder[0].requestStopTask(taskId);
            rtHolder[0].awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.3-08 引擎重启接管运行中任务前自动经 CAS 清理旧 JVM 残留的 BLOCKED 心跳恢复态")
    void eng01_3_08_engineStartClearsStaleBlockedHeartbeatRecoveryViaCasAndQueuesTask() {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("hb_stale_blocked");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertMany(List.of(
                new Document("_id", 1).append("name", "resume_1"),
                new Document("_id", 2).append("name", "resume_2")));

        String taskIdHex = harness.newObjectIdHex();
        String recoveryId = "rec-stale-" + taskIdHex.substring(16);
        long now = System.currentTimeMillis();

        // 通过 TaskFixture.prepareCustom 构建完整可执行任务（含连接、模型与 transformAllParam 转换上下文），
        // 避免残缺任务触发 TransformerWsMessageDto.getOptions() NPE 假绿
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng013-08-stale-blocked",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        task.setStatus(TaskDto.STATUS_RUNNING);
        task.setAgentId(harness.runtime().getInstanceNo());
        task.setTaskRecordId("rec-run-1");
        task.setStartTime(new java.util.Date(now - 60_000L));
        task.setLastStartDate(now - 60_000L);

        Map<String, Object> staleRecovery = new LinkedHashMap<>();
        staleRecovery.put("id", recoveryId);
        staleRecovery.put("state", "BLOCKED");
        staleRecovery.put("requestedAt", now - 30_000L);
        staleRecovery.put("updatedAt", now - 20_000L);
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put(HeartbeatWatchdog.RECOVERY, staleRecovery);
        task.setAttrs(attrs);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        Map<String, Object> doc = harness.runtime().toMap(task);
        doc.put("_id", taskIdHex);
        doc.put("status", TaskDto.STATUS_RUNNING);
        doc.put("agentId", harness.runtime().getInstanceNo());
        doc.put("taskRecordId", "rec-run-1");
        doc.put("startTime", now - 60_000L);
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

        AtomicInteger runErrorCalls = new AtomicInteger(0);
        harness.trackTask(taskIdHex);
        harness.tm().registerCustomEndpoint("POST", ConnectorConstant.TASK_COLLECTION + "/runError", (m, r, q, body) -> {
            String bodyStr = body != null ? new String(body, java.nio.charset.StandardCharsets.UTF_8) : "";
            if ((r != null && r.contains(taskIdHex)) || bodyStr.contains(taskIdHex)) {
                runErrorCalls.incrementAndGet();
            }
            return null;
        });

        try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
            scheduler.runTaskIfNeedWhenEngineStart();

            // 1. 断言 MockTM 中的 attrs.heartbeatRecovery.state 已被 CAS 置为 CANCELLED
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100), () -> {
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

            Map<String, Object> updatedDoc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskIdHex);
            @SuppressWarnings("unchecked")
            Map<String, Object> updatedRec = (Map<String, Object>) ((Map<String, Object>) updatedDoc.get("attrs"))
                    .get(HeartbeatWatchdog.RECOVERY);
            assertFalse(HeartbeatWatchdog.pending(updatedRec), "CANCELLED 不应再视为 pending 恢复态");

            // 2. 断言真实 TaskClient 被创建、任务恢复运行并实际将数据同步落入目标集合，且全程零 runError
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(150),
                    () -> scheduler.getTaskClientMap().containsKey(taskIdHex),
                    "接管重启任务必须真实建立本地 TaskClient");
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(60));
            assertEquals("resume_1", pair.targetMongo().findFirstByField(coll, "_id", 1).getString("name"));
            assertEquals("resume_2", pair.targetMongo().findFirstByField(coll, "_id", 2).getString("name"));
            assertEquals(0, runErrorCalls.get(), "接管任务启动全过程严禁出现 POST Task/runError");
            assertEquals(TaskDto.STATUS_RUNNING,
                    harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskIdHex).get("status"),
                    "接管后任务必须稳定处于 running 状态");

            // 3. 后台启动队列已消化完后再干净停机释放
            harness.stopCleanly(taskIdHex);
            awaitTaskClientFullyReleased(taskIdHex);
        } finally {
            harness.tm().clearCustomEndpoints();
            pendingMap.remove(taskIdHex);
            startQueue.removeIf(t -> t != null && t.getId() != null && taskIdHex.equals(t.getId().toHexString()));
            harness.stopIfRunning(taskIdHex);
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
    void eng01_3_10_gracefulStopDuringPagedSnapshotDoesNotMarkTableOver() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("paged_stop_over");
        String coll = pair.table();
        int totalRows = 200;
        List<Document> docs = new ArrayList<>(totalRows);
        for (int i = 1; i <= totalRows; i++) {
            docs.add(new Document("_id", i).append("name", "paged_" + i));
        }
        pair.sourceMongo().collection(coll).insertMany(docs);

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.syncPipeline(
                        taskId, "it-eng013-10-paged-stop",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .build();
        TaskDtoBuilder.configureBatchAndConcurrency(task, 20, 20, 50L, 1, 1);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        // 在源端 BatchReadFuncAspect 读取回调中建立稳定阻塞点：确保首轮停机时绝对尚未读完全量且处于 INITIAL_SYNC
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        AtomicBoolean blockFirstRun = new AtomicBoolean(true);
        AtomicInteger readStartCount = new AtomicInteger(0);
        AtomicInteger firstRunReadRows = new AtomicInteger(0);
        AtomicInteger secondRunReadRows = new AtomicInteger(0);
        CountDownLatch firstBatchEnqueued = new CountDownLatch(1);
        CountDownLatch releaseSourceRead = new CountDownLatch(1);

        AspectObserver<BatchReadFuncAspect> observer = aspect -> {
            if (aspect.getDataProcessorContext() == null
                    || aspect.getDataProcessorContext().getTaskDto() == null
                    || !taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                return;
            }
            int runNo = readStartCount.incrementAndGet();
            aspect.enqueuedConsumer(enqueuedEvents -> {
                if (enqueuedEvents != null) {
                    if (runNo == 1) {
                        firstRunReadRows.addAndGet(enqueuedEvents.size());
                    } else {
                        secondRunReadRows.addAndGet(enqueuedEvents.size());
                    }
                }
                if (runNo == 1 && blockFirstRun.get()) {
                    firstBatchEnqueued.countDown();
                    try {
                        releaseSourceRead.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
        };

        harness.trackTask(taskId);
        aspectManager.registerAspectObserver(BatchReadFuncAspect.class, 1, observer);
        try {
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);

            // 等待首批进入源读阻塞点并落入目标，确认首轮未读完且远未完成全部 totalRows 行
            assertTrue(firstBatchEnqueued.await(45, TimeUnit.SECONDS), "首轮分页全量必须命中源端读取阻塞点");
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> pair.targetMongo().count(coll) >= 1L && pair.targetMongo().count(coll) < totalRows,
                    "分页全量中途应已部分写入但未完成全部 " + totalRows + " 行");
            assertTrue(firstRunReadRows.get() < totalRows,
                    "首轮在源端阻塞停机前读取行数必须严格小于 " + totalRows + "，实际=" + firstRunReadRows.get());

            // 触发 STOP_GRACEFUL（不提前释放 releaseSourceRead，由引擎停机链路直接中断源读线程，确保绝不读完 200 行进入 CDC）
            harness.runtime().requestStopTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
            releaseSourceRead.countDown();
            awaitTaskClientFullyReleased(taskId);

            // 解析并解码真实上报的 attrs.syncProgress / syncProgress（解码 _tap_encode_...，严禁对密文搜明文）
            Map<String, Object> docAfterStop = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(docAfterStop);
            Map<String, Object> decodedProgress = extractAndDecodeSingleProgress(docAfterStop);
            assertNotNull(decodedProgress, "停机后必须存在上报的 syncProgress 记录");
            assertEquals("INITIAL_SYNC", String.valueOf(decodedProgress.get("syncStage")),
                    "全量中途 STOP_GRACEFUL 停机时 syncStage 必须仍为 INITIAL_SYNC 而非 CDC，实际=" + decodedProgress);

            Object decodedBatchOffset = decodedProgress.get("decodedBatchOffset");
            assertNotNull(decodedBatchOffset, "全量中途停机必须存在已解码的 batchOffset 对象");
            assertTrue(decodedBatchOffset instanceof Map<?, ?>, "解码后的 batchOffset 必须为 Map，实际=" + decodedBatchOffset);
            @SuppressWarnings("unchecked")
            Map<String, Object> tableOffsets = (Map<String, Object>) decodedBatchOffset;
            Object tableEntry = tableOffsets.get(coll);
            assertNotNull(tableEntry, "解码后的 batchOffset 必须包含表 " + coll + " 的断点记录，实际=" + tableOffsets);
            assertTrue(tableEntry instanceof Map<?, ?>, "表断点记录必须为 Map，实际=" + tableEntry);
            @SuppressWarnings("unchecked")
            Object statusObj = ((Map<String, Object>) tableEntry).get(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS);
            assertNotEquals(TableBatchReadStatus.OVER.name(), String.valueOf(statusObj),
                    "STOP_GRACEFUL 中途停机绝不得将未完表 " + coll + " 误标 OVER，实际=" + tableEntry);

            // 解除首轮阻塞，无重置重启，验证再次进入该表全量读取并逐行比对全部 200 行
            blockFirstRun.set(false);
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, totalRows, Duration.ofSeconds(60));
            Stage6ALifecycleSupport.awaitMilestoneStatus(harness.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            assertTrue(readStartCount.get() >= 2,
                    "无重置重启必须再次进入表 " + coll + " 执行全量读取，实际 readStartCount=" + readStartCount.get());
            assertEquals(totalRows, secondRunReadRows.get(),
                    "重启第二轮源端必须完整重读全部 " + totalRows + " 行，实际 secondRunReadRows=" + secondRunReadRows.get());
            for (int i = 1; i <= totalRows; i++) {
                Document d = pair.targetMongo().findFirstByField(coll, "_id", i);
                assertNotNull(d, "重启后应补齐行 _id=" + i);
                assertEquals("paged_" + i, d.getString("name"), "重启后逐行校验不匹配 _id=" + i);
            }
        } finally {
            releaseSourceRead.countDown();
            aspectManager.unregisterAspectObserver(BatchReadFuncAspect.class, observer);
            harness.stopIfRunning(taskId);
        }
    }

    private static void awaitTaskClientFullyReleased(String taskId) {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        @SuppressWarnings("unchecked")
        Map<String, ?> internalStopMap =
                (Map<String, ?>) ReflectionTestUtils.getField(scheduler, "internalStopTaskClientMap");
        ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(100),
                () -> !scheduler.getTaskClientMap().containsKey(taskId)
                        && (internalStopMap == null || !internalStopMap.containsKey(taskId)),
                "停机后主 taskClientMap 与 internalStopTaskClientMap 均必须彻底释放: " + taskId);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> extractAndDecodeSingleProgress(Map<String, Object> taskDoc) throws Exception {
        Object progressHolder = null;
        if (taskDoc.get("attrs") instanceof Map<?, ?> attrs && attrs.get("syncProgress") instanceof Map<?, ?> sp && !sp.isEmpty()) {
            progressHolder = sp;
        } else if (taskDoc.get("syncProgress") instanceof Map<?, ?> sp && !sp.isEmpty()) {
            progressHolder = sp;
        }
        if (!(progressHolder instanceof Map<?, ?> progressMap)) {
            return null;
        }
        Object rawValue = progressMap.values().iterator().next();
        Map<String, Object> parsed;
        if (rawValue instanceof String s) {
            parsed = OBJECT_MAPPER.readValue(s, Map.class);
        } else if (rawValue instanceof Map<?, ?> m) {
            parsed = new LinkedHashMap<>((Map<String, Object>) m);
        } else {
            return null;
        }
        Object rawBatchOffset = parsed.get("batchOffset");
        if (rawBatchOffset instanceof String encoded && encoded.startsWith(PdkUtil.ENCODE_PREFIX)) {
            io.tapdata.entity.utils.ObjectSerializable serializer =
                    InstanceFactory.instance(io.tapdata.entity.utils.ObjectSerializable.class);
            String base64 = encoded.substring(PdkUtil.ENCODE_PREFIX.length()).replaceAll("\\s+", "");
            Object decoded = serializer.toObject(
                    java.util.Base64.getDecoder().decode(base64),
                    new io.tapdata.entity.utils.ObjectSerializable.ToObjectOptions()
                            .classLoader(TaskRestartAndMilestoneRecoveryMongoIT.class.getClassLoader()),
                    true);
            parsed.put("decodedBatchOffset", decoded);
        } else if (parsed.get("batchOffsetObj") != null) {
            parsed.put("decodedBatchOffset", parsed.get("batchOffsetObj"));
        }
        return parsed;
    }
}
