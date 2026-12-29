package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.utils.RetryLifeCycle;
import io.tapdata.pdk.core.utils.RetryUtils;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-08.1 目标端有界断连重试与告警补写、重试耗尽转 error、重试中人工 stop 不复活、
 * {@code attrs.syncProgress} 异常态拒重试、任务删除安全退出与 {@link PDKMethodInvoker#cancelRetry()} 语义（MongoDB 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#148} 6 条 MongoDB 用例：
 * {@code ENG-05-03}、{@code ENG-05-05}、{@code ENG-05-07}、{@code ENG-08.1-03}、{@code ENG-08.1-04}、{@code ENG-08.1-05}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.1 目标断连重试告警、耗尽转错、重试中停机与 syncProgress 边界（MongoDB）")
class FaultRetryControlAndRecoveryMongoIT {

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
    @DisplayName("ENG-05-03 目标端有界临时断连自动重试、触发重试告警并在恢复后补写缓冲事件")
    void eng05_03_targetTransientDisconnectAutoRetriesAlarmsAndFlushesBufferedEvents() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("tgt_retry_ok");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_1"));

        TaskFixture.ConnSpec directTargetSpec = directMongoTargetSpec(pair.targetSpec());
        try (CuttableLink targetLink = CuttableLink.wrap(directTargetSpec)) {
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng05-03-tgt-retry",
                    pair.sourceSpec().id, targetLink.proxiedSpec().id, List.of(coll));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(2L);

            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), targetLink.proxiedSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                // 切断目标 TCP 代理并在断连期间持续向源库写入 3 条实时变更
                targetLink.cut();
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "during_cut_2"));
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 3).append("name", "during_cut_3"));
                pair.sourceMongo().collection(coll).updateOne(
                        new Document("_id", 1), new Document("$set", new Document("name", "updated_during_cut")));

                // 等待进入真实目标端有界重试并触发 MilestoneAspectTask#taskRetryAlarm
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                    boolean retryRunning = doc != null && TaskDto.RETRY_STATUS_RUNNING.equals(doc.get("functionRetryStatus"));
                    boolean alarmReported = !harness.tm().getRetryAlarmUpdates(taskId).isEmpty();
                    return retryRunning && alarmReported;
                }, "断目标链路后任务应进入 functionRetryStatus=running 并通过 taskRetryAlarm 上报重试告警");

                // 恢复目标链路，验证自动收敛并补写全部故障期缓冲事件
                targetLink.restore();

                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                    Document d1 = pair.targetMongo().findFirstByField(coll, "_id", 1);
                    Document d2 = pair.targetMongo().findFirstByField(coll, "_id", 2);
                    Document d3 = pair.targetMongo().findFirstByField(coll, "_id", 3);
                    return pair.targetMongo().count(coll) == 3L
                            && d1 != null && "updated_during_cut".equals(d1.getString("name"))
                            && d2 != null && "during_cut_2".equals(d2.getString("name"))
                            && d3 != null && "during_cut_3".equals(d3.getString("name"));
                }, "目标链路恢复后必须自动收敛并补齐故障期全部 3 条变更");

                // 重试成功后 functionRetryStatus 必须清除为 none
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                    Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                    return doc != null && TaskDto.RETRY_STATUS_NONE.equals(doc.get("functionRetryStatus"));
                }, "目标重试恢复后 functionRetryStatus 必须重置为 none");
                assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            } finally {
                targetLink.restore();
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-05-05 重试耗尽精确转 error 上报（不无限空转）")
    void eng05_05_retryExhaustedTransitionsPreciselyToError() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("tgt_retry_exhaust");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_1"));

        TaskFixture.ConnSpec directTargetSpec = directMongoTargetSpec(pair.targetSpec());
        try (CuttableLink targetLink = CuttableLink.wrap(directTargetSpec)) {
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng05-05-exhaust",
                    pair.sourceSpec().id, targetLink.proxiedSpec().id, List.of(coll));
            // 仅给 1 次方法重试窗口：retryIntervalSecond=60 + maxRetryTimeMinute=1 -> 1*60/60=1 次重试太慢；
            // 用 retryIntervalSecond=2, maxRetryTimeMinute=1 并配合缩短 TaskRetryService.endRetryTimeMs 或直接设 maxRetryTimeMinute=0（不可续窗），
            // 为确保真实经历多次重试且在 ~20s 内耗尽：设 retryIntervalSecond=15, maxRetryTimeMinute=1 -> 60/15=4 次，但 4*15=60s 偏久；
            // 最佳实践：设 retryIntervalSecond=30, maxRetryTimeMinute=1（2 次重试）或启动后把 TaskRetryService 窗口收敛到 8s，
            // 这样既有真实重试，又确保超过 maxRetryTimeMinute 后准时终止。
            task.setRetryIntervalSecond(20L);
            task.setMaxRetryTimeMinute(1L);

            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), targetLink.proxiedSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                // 将该任务 TaskRetryService 的总重试窗口收紧为 6 秒（验证超窗耗尽不无限空转），并持续切断目标链路
                TaskRetryService retryService = TaskRetryFactory.getInstance().getTaskRetryService(taskId).orElse(null);
                assertNotNull(retryService, "运行中任务必须已创建 TaskRetryService");
                Object retryCtx = retryService.getRetryContext();
                ReflectionTestUtils.setField(retryCtx, "retryDurationMs", 6_000L);

                targetLink.cut();
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "trigger_exhaust"));

                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                        () -> retryService.getStartRetryTimeMs() != null,
                        "断链后应触发 TaskRetryService.start()");

                // PDKMethodInvoker 按 1 分钟保底算出 retryTimes=60/20=3 次，持续断链耗尽且超窗后必精确转 error
                harness.awaitTaskError(taskId, 120);
                List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                assertFalse(errors.isEmpty(), "重试耗尽转 error 时必须上报失败原因");

                TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                        () -> !scheduler.getTaskClientMap().containsKey(taskId),
                        "重试耗尽转 error 后必须释放 TaskClient 不无限空转");
            } finally {
                targetLink.restore();
                harness.stopIfRunning(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-05-07 重试进行中人工下发 stop 干脆终止异步重试无 RetryLifeCycle NPE 且不后台复活")
    void eng05_07_manualStopDuringActiveRetryCancelsCleanlyWithoutNpeOrResurrection() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("tgt_stop_retrying");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_1"));

        TaskFixture.ConnSpec directTargetSpec = directMongoTargetSpec(pair.targetSpec());
        try (CuttableLink targetLink = CuttableLink.wrap(directTargetSpec);
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine.V2", "io.tapdata.pdk.core")) {
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng05-07-stop-retrying",
                    pair.sourceSpec().id, targetLink.proxiedSpec().id, List.of(coll));
            task.setRetryIntervalSecond(10L);
            task.setMaxRetryTimeMinute(5L);

            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), targetLink.proxiedSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                // 断链并写入一条事件让目标端进入 10s 间隔重试等待
                targetLink.cut();
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "retrying_doc"));
                ItAwait.awaitUntil(Duration.ofSeconds(40), Duration.ofMillis(200), () -> {
                    Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                    return doc != null && TaskDto.RETRY_STATUS_RUNNING.equals(doc.get("functionRetryStatus"));
                }, "断链后任务必须进入 functionRetryStatus=running 活跃重试态");

                // 重试进行中人工下发 stop：必须在远小于重试总窗时间内干脆停止
                long stopBegin = System.currentTimeMillis();
                harness.runtime().requestStopTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 30, TaskDto.STATUS_STOP, "stopped");
                long stopCost = System.currentTimeMillis() - stopBegin;
                assertTrue(stopCost < 25_000L, "重试中人工 stop 必须立即打断重试等待，实际耗时=" + stopCost + "ms");

                TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                        () -> !scheduler.getTaskClientMap().containsKey(taskId),
                        "停止后 taskClientMap 必须彻底移除该任务");

                // 恢复网络后持续观测 3 秒，确认任务绝不会后台复活重启
                targetLink.restore();
                ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), Duration.ofMillis(200), () -> {
                    String st = harness.runtime().getTaskStatus(taskId);
                    return (TaskDto.STATUS_STOP.equals(st) || "stopped".equals(st))
                            && !scheduler.getTaskClientMap().containsKey(taskId);
                }, "重试中停机后任务绝不可后台复活重启");

                logs.assertNeverContains("NullPointerException", "RetryLifeCycle");
            } finally {
                targetLink.restore();
                harness.stopIfRunning(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-08.1-03 非纯增量任务 attrs.syncProgress 异常态拒重试与 || 判定边界")
    void eng08_1_03_invalidSyncProgressRejectsTaskRetryAndReportsRunError() {
        TaskRetryFactory factory = TaskRetryFactory.getInstance();
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);

        // 1. 逐项覆盖 attrs.syncProgress 5 种异常态
        List<SyncProgressCase> badCases = List.of(
                new SyncProgressCase("missing_attrs", null, "Sync progress is empty"),
                new SyncProgressCase("non_string_value", Map.of("k1", 12345), "Sync progress key or value not string type"),
                new SyncProgressCase("malformed_json", Map.of("[\"s\",\"t\"]", "{not-json"), "Check sync progress if can do task retry error"),
                new SyncProgressCase("null_syncStage", Map.of("[\"s\",\"t\"]", "{\"streamOffset\":\"abc\"}"), "Sync stage is null"),
                new SyncProgressCase("cdc_blank_streamOffset",
                        Map.of("[\"s\",\"t\"]", "{\"syncStage\":\"CDC\",\"streamOffset\":\"   \"}"),
                        "Sync stage is not CDC and stream offset is empty"),
                new SyncProgressCase("initial_stage_with_offset",
                        Map.of("[\"s\",\"t\"]", "{\"syncStage\":\"INITIAL_SYNC\",\"streamOffset\":\"valid_off\"}"),
                        "Sync stage is not CDC and stream offset is empty")
        );

        for (SyncProgressCase sc : badCases) {
            String taskId = harness.newObjectIdHex();
            TaskDto dto = stubMigrateTask(taskId, "it-eng081-03-" + sc.label());
            Map<String, Object> doc = harness.runtime().toMap(dto);
            doc.put("_id", taskId);
            doc.put("status", TaskDto.STATUS_RUNNING);
            if (sc.syncProgressMap() != null) {
                doc.put("attrs", new LinkedHashMap<>(Map.of("syncProgress", sc.syncProgressMap())));
            } else {
                doc.remove("attrs");
            }
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);
            try {
                TaskRetryService svc = factory.getTaskRetryService(dto, 60_000L, 1_000L, 3L);
                svc.start();
                TaskRetryService.TaskRetryResult res = svc.canTaskRetry();
                assertFalse(res.isCanRetry(), "场景 [" + sc.label() + "] 必须拒绝任务级重试");
                assertNotNull(res.getCantRetryReason());
                assertTrue(res.getCantRetryReason().contains(sc.expectedReasonSnippet()),
                        "场景 [" + sc.label() + "] 原因应包含 [" + sc.expectedReasonSnippet() + "]，实际=" + res.getCantRetryReason());
            } finally {
                factory.removeTaskRetryService(taskId);
                harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
            }
        }

        // 2. 联动 TapdataTaskScheduler#errorOrStopTask：syncStage=CDC 但 streamOffset 为空白时上报 RUN_ERROR
        String e2eTaskId = harness.newObjectIdHex();
        TaskDto e2eDto = stubMigrateTask(e2eTaskId, "it-eng081-03-run-error");
        Map<String, Object> e2eDoc = harness.runtime().toMap(e2eDto);
        e2eDoc.put("_id", e2eTaskId);
        e2eDoc.put("status", TaskDto.STATUS_RUNNING);
        e2eDoc.put("agentId", harness.runtime().getInstanceNo());
        e2eDoc.put("attrs", new LinkedHashMap<>(Map.of(
                "syncProgress", Map.of("[\"s\",\"t\"]", "{\"syncStage\":\"CDC\",\"streamOffset\":\"\"}"))));
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, e2eDoc);

        TaskRetryService e2eRetrySvc = factory.getTaskRetryService(e2eDto, 60_000L, 1_000L, 3L);
        e2eRetrySvc.start();
        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> fakeClient = mock(TaskClient.class);
        when(fakeClient.getTask()).thenReturn(e2eDto);
        when(fakeClient.isRunning()).thenReturn(false);
        when(fakeClient.getTerminalMode()).thenReturn(TerminalMode.ERROR);
        when(fakeClient.stop()).thenReturn(true);
        scheduler.getTaskClientMap().put(e2eTaskId, fakeClient);
        try {
            scheduler.errorOrStopTask();
            harness.awaitTaskError(e2eTaskId, 15);
            assertFalse(scheduler.getTaskClientMap().containsKey(e2eTaskId),
                    "errorOrStopTask 上报 RUN_ERROR 后必须清理 taskClientMap");
        } finally {
            scheduler.getTaskClientMap().remove(e2eTaskId);
            factory.removeTaskRetryService(e2eTaskId);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, e2eTaskId);
        }
    }

    @Test
    @DisplayName("ENG-08.1-04 任务重试窗口内记录被删除时 canTaskRetry 安全退出且 errorOrStopTask 不复活")
    void eng08_1_04_deletedTaskDuringRetryWindowExitsSafelyWithoutRestart() {
        TaskRetryFactory factory = TaskRetryFactory.getInstance();
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);

        String deletedTaskId = harness.newObjectIdHex();
        TaskDto dto = stubMigrateTask(deletedTaskId, "it-eng081-04-deleted");
        // 确保 MockTM 中不存在该任务文档（模拟任务在重试窗口内已被删除）
        harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, deletedTaskId);

        TaskRetryService retryService = factory.getTaskRetryService(dto, 60_000L, 1_000L, 3L);
        retryService.start();
        try {
            TaskRetryService.TaskRetryResult res = retryService.canTaskRetry();
            assertFalse(res.isCanRetry(), "已删除任务 canTaskRetry 必须返回 false");
            assertEquals("Task not found, maybe deleted", res.getCantRetryReason());

            @SuppressWarnings("unchecked")
            TaskClient<TaskDto> fakeClient = mock(TaskClient.class);
            when(fakeClient.getTask()).thenReturn(dto);
            when(fakeClient.isRunning()).thenReturn(false);
            when(fakeClient.getTerminalMode()).thenReturn(TerminalMode.ERROR);
            when(fakeClient.stop()).thenReturn(true);
            scheduler.getTaskClientMap().put(deletedTaskId, fakeClient);

            scheduler.errorOrStopTask();

            org.mockito.Mockito.verify(fakeClient, org.mockito.Mockito.atLeastOnce()).stop();
            assertEquals(null, harness.tm().findById(ConnectorConstant.TASK_COLLECTION, deletedTaskId),
                    "已删除任务绝不得被 sendStartTask 复活或伪造任务文档");

            // 实证本仓生产缺陷 ENG-DEF-TBD-5D-9：已删除任务调用 Task/runError/{id} 时 TM 无法找到该任务
            // （真实 TM TaskController:977 抛 "task is empty"，MockTM 返回 successIds=[]），导致 stopTaskCallAssignApi 返回 false，
            // stopTaskAndClear:1413 永不执行 clearTaskCacheAfterStopped/clearTaskRetryCache，已删除任务永久残留于 taskClientMap 与 TaskRetryFactory
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#148/ENG-DEF-TBD-5D-9",
                    "TapdataTaskScheduler#stopTaskCallAssignApi(L1248-1265)/stopTaskAndClear(L1413) 对已删除任务上报 runError 失败时返回 false，导致已删除任务永久滞留 taskClientMap 与 TaskRetryFactory",
                    "ENG-DEF-TBD-5D-9 已删除任务应清理本地 TaskClient 与 TaskRetryService",
                    () -> {
                        assertFalse(scheduler.getTaskClientMap().containsKey(deletedTaskId),
                                "ENG-DEF-TBD-5D-9 已删除任务应清理本地 TaskClient 与 TaskRetryService");
                        assertFalse(factory.getTaskRetryService(deletedTaskId).isPresent(),
                                "ENG-DEF-TBD-5D-9 已删除任务应清理本地 TaskClient 与 TaskRetryService");
                    });
        } finally {
            scheduler.getTaskClientMap().remove(deletedTaskId);
            factory.removeTaskRetryService(deletedTaskId);
        }
    }

    @Test
    @DisplayName("ENG-08.1-05 PDKMethodInvoker#cancelRetry 同步唤醒 vs 异步调度收尾与 maxRetryTimeMinute 秒级语义核验")
    void eng08_1_05_pdkMethodInvokerCancelRetrySyncWakeupVsAsyncExceedAndUnitSemantics() throws Exception {
        // 1. 同步等待（async=false）：进入 60s wait 后调用 cancelRetry() 清零 retryTimes/maxRetryTimeMinute 并 notifyAll 立即唤醒退出
        CountDownLatch enteredWait = new CountDownLatch(1);
        AtomicInteger syncAttempts = new AtomicInteger(0);
        AtomicLong syncExceededArg = new AtomicLong(-1L);
        PDKMethodInvoker syncInvoker = PDKMethodInvoker.create()
                .async(false)
                .retryTimes(5)
                .maxRetryTimeMinute(5)
                .retryPeriodSeconds(60)
                .retryLifeCycle(new RetryLifeCycle() {
                    @Override
                    public void startRetry(long retryTimes, boolean async, long retryPeriod, TimeUnit timeUnit, String retryOp) {
                        enteredWait.countDown();
                    }

                    @Override
                    public void exceededRetries(long retryTimes) {
                        syncExceededArg.set(retryTimes);
                    }

                    @Override
                    public void success() {
                    }
                })
                .runnable(() -> {
                    syncAttempts.incrementAndGet();
                    throw new java.io.IOException("sync transient io err");
                });

        CompletableFuture<Throwable> syncFuture = CompletableFuture.supplyAsync(() -> {
            try {
                RetryUtils.autoRetry(PDKMethod.TARGET_WRITE_RECORD, syncInvoker);
                return null;
            } catch (Throwable t) {
                return t;
            }
        });

        assertTrue(enteredWait.await(10, TimeUnit.SECONDS), "同步重试线程应已进入 retryPeriodSeconds=60 的等待");
        long cancelStart = System.currentTimeMillis();
        syncInvoker.cancelRetry();
        Throwable syncThrown = syncFuture.get(5, TimeUnit.SECONDS);
        long cancelElapsed = System.currentTimeMillis() - cancelStart;

        assertNotNull(syncThrown, "同步 cancelRetry 唤醒后最终耗尽应抛出异常退出");
        assertTrue(cancelElapsed < 5_000L, "cancelRetry 必须通过 notifyAll() 立即唤醒 60s wait，实际耗时=" + cancelElapsed + "ms");
        assertEquals(0L, syncInvoker.getRetryTimes());
        assertEquals(0L, syncInvoker.getMaxRetryTimeMinute());
        assertEquals(0L, syncExceededArg.get(), "唤醒后因 while(retryTimes >= 0) 执行一次收尾并调 exceededRetries(0)");

        // 2. 异步调度（async=true）：首次失败调度 1s 后二次回调，期间调用 cancelRetry() ->
        //    二次回调因 while (invoker.getRetryTimes() >= 0) 仍执行收尾并调用 retryLifeCycle.exceededRetries(0)
        CountDownLatch asyncScheduled = new CountDownLatch(1);
        CountDownLatch asyncExceededLatch = new CountDownLatch(1);
        AtomicLong asyncExceededArg = new AtomicLong(-1L);
        PDKMethodInvoker asyncInvoker = PDKMethodInvoker.create()
                .async(true)
                .retryTimes(3)
                .maxRetryTimeMinute(3)
                .retryPeriodSeconds(1)
                .retryLifeCycle(new RetryLifeCycle() {
                    @Override
                    public void startRetry(long retryTimes, boolean async, long retryPeriod, TimeUnit timeUnit, String retryOp) {
                        asyncScheduled.countDown();
                    }

                    @Override
                    public void exceededRetries(long retryTimes) {
                        asyncExceededArg.set(retryTimes);
                        asyncExceededLatch.countDown();
                    }

                    @Override
                    public void success() {
                    }
                })
                .runnable(() -> {
                    throw new java.io.IOException("async transient io err");
                });

        RetryUtils.autoRetry(PDKMethod.TARGET_WRITE_RECORD, asyncInvoker);
        assertTrue(asyncScheduled.await(5, TimeUnit.SECONDS), "异步重试应已提交延迟调度");
        asyncInvoker.cancelRetry();
        assertEquals(0L, asyncInvoker.getRetryTimes());
        assertEquals(0L, asyncInvoker.getMaxRetryTimeMinute());
        assertTrue(asyncExceededLatch.await(10, TimeUnit.SECONDS),
                "异步调度回调因 while (invoker.getRetryTimes() >= 0) 仍进入收尾并调用 retryLifeCycle.exceededRetries(0)");
        assertEquals(0L, asyncExceededArg.get());

        // 3. 核验 PDKInvocationMonitor#invokerRetrySetter 在 maxRetryTimeMinute<=0 时写入 maxRetryTimeMinute = retryPeriodSeconds * retryTimes（秒级语义）
        PDKMethodInvoker unitInvoker = PDKMethodInvoker.create()
                .maxRetryTimeMinute(0L)
                .retryPeriodSeconds(5L)
                .retryTimes(4L);
        io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invokerRetrySetter(unitInvoker);
        assertEquals(20L, unitInvoker.getMaxRetryTimeMinute(),
                "PDKInvocationMonitor#invokerRetrySetter:301 将 maxRetryTimeMinute 设为 retryPeriodSeconds*retryTimes（秒级值=20）");
    }

    private static TaskFixture.ConnSpec directMongoTargetSpec(TaskFixture.ConnSpec orig) {
        Map<String, Object> cfg = new LinkedHashMap<>(orig.config);
        String rawUri = String.valueOf(cfg.get("uri"));
        String base = rawUri.contains("?") ? rawUri.substring(0, rawUri.indexOf('?')) : rawUri;
        cfg.put("uri", base + "?directConnection=true&serverSelectionTimeoutMS=1500&connectTimeoutMS=1500&socketTimeoutMS=1500");
        return new TaskFixture.ConnSpec()
                .id(orig.id)
                .name(orig.name)
                .connectionType(orig.connectionType)
                .databaseType(orig.databaseType)
                .pdkHash(orig.pdkHash)
                .pdkType(orig.pdkType)
                .config(cfg);
    }

    private static TaskDto stubMigrateTask(String idHex, String name) {
        TaskDto td = new TaskDto();
        td.setId(new ObjectId(idHex));
        td.setName(name);
        td.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        td.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        return td;
    }

    private static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }

    private record SyncProgressCase(String label, Map<String, Object> syncProgressMap, String expectedReasonSnippet) {
    }
}
