package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.JobNotFoundException;
import com.hazelcast.jet.core.JobStatus;
import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.entity.task.config.TaskGlobalVariable;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderController;
import io.tapdata.flow.engine.V2.node.hazelcast.controller.SnapshotOrderService;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.observable.logging.ObsLoggerFactory;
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

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-01.2 调度许可池、红线 #8 异常不吞没、慢连接器停机、{@code JobNotFoundException} / {@code Transition.Not.Supported}
 * 与共享缓存清理延后启动控制（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#112} 6 条 MongoDB 用例：
 * {@code ENG-01-10}、{@code ENG-01-11}、{@code ENG-01.2-06} ~ {@code ENG-01.2-09}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-01.2 调度许可池、优雅停防异常吞没与清理延后控制（MongoDB 真库端到端）")
class TaskSchedulerLifecycleControlMongoIT {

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
    @DisplayName("ENG-01-10 优雅停止防异常吞没守卫（STOP_GRACEFUL 不以 stopped 掩盖节点 ERROR，红线 #8）")
    void eng01_10_gracefulStopMustNotSwallowRealNodeError() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("err_swallow");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "ok_seed"));

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.syncPipeline(
                        taskIdHex, "it-eng01-10-error-not-swallowed",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .addStandardJs("js-bomb",
                        "if (record._id == 999 || record._id === '999') { throw new Error('eng01_10_forced_node_error'); } return record;")
                .build();

        String taskId = null;
        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine", "job-file-log-" + taskIdHex)) {
            taskId = harness.prepareAndStartCdc(pair, task, mongoIntPkFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 写入毒丸文档触发 JS 节点真实报错，并在报错上报后立即叠加优雅停机 STOP_GRACEFUL
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 999).append("name", "poison"));
            harness.awaitErrorEvents(taskId, Duration.ofSeconds(45));

            // 紧随触发优雅停止
            harness.runtime().requestStopTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR, "runError");

            // 红线 #8：同时硬断言（无 || 短路）：
            // (1) 优雅停止后 MockTM 中的 Task.errorEvents 仍非空且保留真实节点异常消息；
            // (2) 引擎日志中实际捕获到 ERROR 级别日志且 message 或 throwableMessage 包含强制错误标记。
            List<Map<String, Object>> afterStopErrorEvents = harness.tm().getErrorEvents(taskId);
            assertFalse(afterStopErrorEvents.isEmpty(),
                    "优雅停止后 Task.errorEvents 仍必须非空，不得被 STOP_GRACEFUL 清空或掩盖");
            String errorEventsText = String.valueOf(afterStopErrorEvents);
            assertTrue(errorEventsText.contains("eng01_10_forced_node_error"),
                    "优雅停止后 Task.errorEvents 必须保留真实节点异常消息，实际=" + errorEventsText);

            boolean errorLogged = logs.events().stream().anyMatch(e ->
                    "ERROR".equalsIgnoreCase(e.level())
                            && ((e.message() != null && e.message().contains("eng01_10_forced_node_error"))
                            || (e.throwableMessage() != null && e.throwableMessage().contains("eng01_10_forced_node_error"))));
            assertTrue(errorLogged,
                    "优雅停止后引擎日志必须实际捕获到包含 eng01_10_forced_node_error 的 ERROR 级别日志，已捕获 ERROR="
                            + logs.errors());
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01-11 批量并发启动许可池推进与单失败任务释放许可不阻塞后续任务")
    void eng01_11_batchConcurrentStartPermitPoolReleasesOnSingleFailureAndUnblocksHealthyTasks() {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        Semaphore semaphore = (Semaphore) ReflectionTestUtils.getField(scheduler, "startTaskSemaphore");
        assertNotNull(semaphore);
        int initialPermits = semaphore.availablePermits();

        EngineFeatureHarness.DbPair pair1 = harness.mongoToMongoWithGate("permit_ok1");
        EngineFeatureHarness.DbPair pair2 = harness.mongoToMongoWithGate("permit_ok2");
        EngineFeatureHarness.DbPair pair3 = harness.mongoToMongoWithGate("permit_ok3");
        EngineFeatureHarness.DbPair badPair = harness.mongoToMongoWithGate("permit_bad");

        pair1.sourceMongo().collection(pair1.table()).insertOne(new Document("_id", 1).append("name", "t1"));
        pair2.sourceMongo().collection(pair2.table()).insertOne(new Document("_id", 2).append("name", "t2"));
        pair3.sourceMongo().collection(pair3.table()).insertOne(new Document("_id", 3).append("name", "t3"));

        List<String> okTaskIds = new ArrayList<>();
        String badTaskId = harness.newObjectIdHex();
        try {
            // 坏源任务：注入 transformAllParam 获取失败，使 startTask 同步抛异常
            TaskDto badTask = TaskDtoBuilder.buildMigrateTask(
                    badTaskId, "it-eng01-11-bad", badPair.sourceSpec().id, badPair.targetSpec().id, List.of(badPair.table()));
            TaskFixture.prepareCustom(harness.runtime(), badTask,
                    List.of(badPair.sourceSpec(), badPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(badPair.table(), mongoIntPkFields()))));
            harness.tm().failTransformAllParam(badTaskId);

            // 3 个健康 MongoDB 任务（对齐生产 TM：每个并发任务拥有唯一 source/target 节点 ID，避免同毫秒 associateId 碰撞）
            List<EngineFeatureHarness.DbPair> okPairs = List.of(pair1, pair2, pair3);
            List<TaskDto> okTasks = new ArrayList<>();
            for (int i = 0; i < okPairs.size(); i++) {
                EngineFeatureHarness.DbPair p = okPairs.get(i);
                int idx = i + 1;
                String srcNodeId = "src-permit-ok-" + idx;
                String tgtNodeId = "tgt-permit-ok-" + idx;
                TaskDto okTask = TaskDtoBuilder.buildMigrateTask(
                        harness.newObjectIdHex(), "it-eng01-11-ok-" + idx,
                        p.sourceSpec().id, p.targetSpec().id, List.of(p.table()));
                TaskDtoBuilder.findNode(okTask, TaskDtoBuilder.SOURCE_NODE_ID).setId(srcNodeId);
                TaskDtoBuilder.findNode(okTask, TaskDtoBuilder.TARGET_NODE_ID).setId(tgtNodeId);
                okTask.getDag().getEdges().forEach(e -> {
                    if (TaskDtoBuilder.SOURCE_NODE_ID.equals(e.getSource())) e.setSource(srcNodeId);
                    if (TaskDtoBuilder.TARGET_NODE_ID.equals(e.getTarget())) e.setTarget(tgtNodeId);
                });
                okTask.setDag(DAG.build(okTask.getDag().toDag()));
                TaskFixture.prepareCustom(harness.runtime(), okTask,
                        List.of(p.sourceSpec(), p.targetSpec()),
                        Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(p.table(), mongoIntPkFields()))));
                okTasks.add(okTask);
            }

            // 短时并派：先投坏任务再连投 3 个正常任务
            harness.runtime().submitTask(badTask);
            harness.trackTask(badTaskId);
            for (TaskDto okTask : okTasks) {
                String id = harness.runtime().submitTask(okTask);
                harness.trackTask(id);
                okTaskIds.add(id);
            }

            // 1. 坏任务快速落 error/runError 并释放启动许可
            harness.awaitTaskError(badTaskId, 60);

            // 2. 其余 3 个正常任务全部顺利达到 running 并完成 MongoDB 同步逐行一致
            for (int i = 0; i < okTaskIds.size(); i++) {
                String okId = okTaskIds.get(i);
                EngineFeatureHarness.DbPair p = okPairs.get(i);
                harness.runtime().awaitTaskStatus(okId, 90, TaskDto.STATUS_RUNNING);
                EngineFeatureHarness.awaitMongoCount(p.targetMongo(), p.table(), 1L, Duration.ofSeconds(60));
                assertEquals("t" + (i + 1),
                        p.targetMongo().findFirstByField(p.table(), "_id", i + 1).getString("name"));
            }

            // 3. 许可数完整归还初值，零泄漏
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> semaphore.availablePermits() == initialPermits,
                    "批量并发启动全部完成后 startTaskSemaphore 许可必须完整归还初值 " + initialPermits
                            + "，当前=" + semaphore.availablePermits());
        } finally {
            for (String okId : okTaskIds) {
                harness.stopCleanly(okId);
            }
            harness.stopIfRunning(badTaskId);
        }
    }

    @Test
    @DisplayName("ENG-01.2-06 慢连接器 / STARTING 状态打断停机：suspend/cancel 单次幂等发送与 5s 等待上界")
    void eng01_2_06_startingBoundWait5sAndOneShotSuspendCancelIdempotency() {
        // 1. STARTING 状态最多等 WAIT_JET_JOB_RUNNING_WHEN_STARTING_STATUS_TIME=5s 后退出，不无限挂死
        Job startingJob = mock(Job.class);
        when(startingJob.getStatus()).thenReturn(JobStatus.STARTING);
        HazelcastTaskClient startingClient = newControlledClient("it-starting-bound", startingJob);
        long startNs = System.nanoTime();
        boolean stoppedWhileStarting = startingClient.stop();
        long elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        assertFalse(stoppedWhileStarting, "持续 STARTING 且未达终态时 stop() 应返回 false");
        assertTrue(elapsedMs >= 4_500L && elapsedMs < 12_000L,
                "STARTING 状态等待时间必须落在 5s 有界窗口内，实际耗时=" + elapsedMs + "ms");

        // 2. RUNNING/SUSPENDED 异步转换期反复调 stop()，suspend() 与 cancel() 各自严格仅发 1 次
        AtomicReference<JobStatus> statusRef = new AtomicReference<>(JobStatus.RUNNING);
        Job asyncJob = mock(Job.class);
        when(asyncJob.getStatus()).thenAnswer(inv -> statusRef.get());
        HazelcastTaskClient asyncClient = newControlledClient("it-oneshot-stop", asyncJob);

        assertFalse(asyncClient.stop());
        assertFalse(asyncClient.stop());
        assertFalse(asyncClient.stop());
        verify(asyncJob, times(1)).suspend();
        verify(asyncJob, times(0)).cancel();

        statusRef.set(JobStatus.SUSPENDED);
        assertFalse(asyncClient.stop());
        assertFalse(asyncClient.stop());
        assertFalse(asyncClient.stop());
        verify(asyncJob, times(1)).suspend();
        verify(asyncJob, times(1)).cancel();

        statusRef.set(JobStatus.FAILED);
        assertTrue(asyncClient.stop(), "进入终态 FAILED 后 stop() 应执行 close() 并返回 true");

        // 3. 真 MongoDB 迁移任务在运行中持续实时流写期间并发连续下发 sendStopTask，真实打断流写并干净收口（红线 #8）
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("slow_stop");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_live"));
        TaskDto task = TaskDtoBuilder.syncPipeline(
                        harness.newObjectIdHex(), "it-eng012-06-clean-stop",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .addStandardJs("js-live-stream",
                        "record.name = String(record.name) + '_ok'; return record;")
                .build();
        String taskId = null;
        java.util.concurrent.CountDownLatch stopWriter = new java.util.concurrent.CountDownLatch(1);
        CompletableFuture<Void> liveWriter = null;
        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            taskId = harness.prepareAndStartCdc(pair, task, mongoIntPkFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 后台持续向源集合流式写入 CDC 文档，模拟真实运行中活跃流写负载
            liveWriter = CompletableFuture.runAsync(() -> {
                for (int i = 2; i <= 200; i++) {
                    if (stopWriter.getCount() == 0) {
                        break;
                    }
                    try {
                        pair.sourceMongo().collection(coll).insertOne(new Document("_id", i).append("name", "stream_" + i));
                        if (stopWriter.await(15, java.util.concurrent.TimeUnit.MILLISECONDS)) {
                            break;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (Exception ignored) {
                        break;
                    }
                }
            });
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(50),
                    () -> pair.targetMongo().count(coll) >= 3L,
                    "实时 CDC 流写管线应已开始向目标持续落入增量记录");

            // 在真实持续流写进行中并发触发双 sendStopTask
            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            String runningTaskId = taskId;
            CompletableFuture<Void> stop1 = CompletableFuture.runAsync(() -> scheduler.sendStopTask(runningTaskId));
            CompletableFuture<Void> stop2 = CompletableFuture.runAsync(() -> scheduler.sendStopTask(runningTaskId));
            CompletableFuture.allOf(stop1, stop2).get(15, java.util.concurrent.TimeUnit.SECONDS);

            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
            harness.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        } catch (Exception e) {
            throw new RuntimeException("ENG-01.2-06 实时流写并发停机失败", e);
        } finally {
            stopWriter.countDown();
            if (liveWriter != null) {
                liveWriter.join();
            }
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.2-07 停机遇 JobNotFoundException 清理收口与 Transition.Not.Supported 防误报 runError（TAP-13143）")
    void eng01_2_07_jobNotFoundCleanupAndTransitionNotSupportedDoesNotReportRunError() {
        // 1. JobNotFoundException：stop() 仍执行 close() 释放 SnapshotOrderService / TaskGlobalVariable 并返回 true
        String ghostTaskId = harness.newObjectIdHex();
        TaskDto ghostTask = new TaskDto();
        ghostTask.setId(new ObjectId(ghostTaskId));
        ghostTask.setName("it-job-not-found");
        ghostTask.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
        ghostTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        ghostTask.setDag(DAG.build(new com.tapdata.tm.commons.task.dto.Dag(Collections.emptyList(), Collections.emptyList())));

        // 预置需要被 close() 清理的全局静态资源
        SnapshotOrderController registeredCtrl = SnapshotOrderService.getInstance().addController(ghostTask);
        assertNotNull(registeredCtrl);
        TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(ghostTaskId).put("probe", "alive");

        Job missingJob = mock(Job.class);
        when(missingJob.getId()).thenReturn(99887766L);
        when(missingJob.getStatus()).thenThrow(new JobNotFoundException(99887766L));

        HazelcastTaskClient ghostClient = new HazelcastTaskClient(
                missingJob, ghostTask,
                harness.runtime().getBean(ClientMongoOperator.class),
                harness.runtime().getBean(ConfigurationCenter.class),
                mock(HazelcastInstance.class));
        assertTrue(ghostClient.stop(), "遇到 JobNotFoundException 时 stop() 必须返回 true 收口");
        assertNull(SnapshotOrderService.getInstance().getController(ghostTaskId),
                "close() 必须清理 SnapshotOrderService 控制器");
        assertTrue(TaskGlobalVariable.INSTANCE.getTaskGlobalVariable(ghostTaskId).isEmpty(),
                "close() 必须移除 TaskGlobalVariable 条目");

        // 2. 真 MongoDB 任务停机时 MockTM 返回 Transition.Not.Supported：必须忽略并返回 true，严禁误报 runError
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("transition_guard");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "tap13143"));
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng012-07-transition-not-supported",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));

        String taskId = harness.prepareAndStartCdc(pair, task, mongoIntPkFields());
        EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

        AtomicInteger stoppedRejectHits = new AtomicInteger(0);
        AtomicInteger runErrorHits = new AtomicInteger(0);
        try {
            harness.tm().registerCustomEndpoint("POST", "Task/stopped/" + taskId, (m, r, q, body) -> {
                stoppedRejectHits.incrementAndGet();
                return ("{\"code\":\"Transition.Not.Supported\",\"message\":\"Transition.Not.Supported: task already rescheduled\"}")
                        .getBytes(StandardCharsets.UTF_8);
            });
            harness.tm().registerCustomEndpoint("POST", "Task/runError/" + taskId, (m, r, q, body) -> {
                runErrorHits.incrementAndGet();
                return ("{\"code\":\"ok\",\"data\":{\"successIds\":[\"" + taskId + "\"]}}")
                        .getBytes(StandardCharsets.UTF_8);
            });

            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            scheduler.sendStopTask(taskId);

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> stoppedRejectHits.get() >= 1 && !scheduler.getTaskClientMap().containsKey(taskId),
                    "收到 Transition.Not.Supported 后调度器应忽略该拒绝并完成本地清理（移除 taskClientMap）");

            // 确认持续观察期内未误发 Task/runError
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(2), Duration.ofMillis(200),
                    () -> runErrorHits.get() == 0,
                    "TAP-13143: 收到 Transition.Not.Supported 后严禁改报 Task/runError");
        } finally {
            harness.tm().clearCustomEndpoints();
            harness.tm().updateField(EngineRuntime.TASK_COLLECTION, taskId, "status", "stopped");
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.2-08 TM 置 running 拒收不误归还启动许可，与 errorHandle 仅 JobStatus.RUNNING 才 suspend")
    void eng01_2_08_runningRejectionDoesNotOverReleasePermitAndErrorHandleOnlySuspendsRunningJob() throws Exception {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        Semaphore semaphore = (Semaphore) ReflectionTestUtils.getField(scheduler, "startTaskSemaphore");
        assertNotNull(semaphore);
        int initialPermits = semaphore.availablePermits();

        // 1. TM 置 running 返回空 successIds 拒收：permitAcquired==false，许可不增加，不建幻影 Jet 作业，上报 runError
        String rejectTaskId = harness.newObjectIdHex();
        TaskDto rejectTask = TaskDtoBuilder.buildMigrateTask(
                rejectTaskId, "it-eng012-08-reject-running",
                harness.newObjectIdHex(), harness.newObjectIdHex(), List.of("t_dummy"));
        Map<String, Object> rejectDoc = harness.runtime().toMap(rejectTask);
        rejectDoc.put("_id", rejectTaskId);
        rejectDoc.put("status", TaskDto.STATUS_WAIT_RUN);
        rejectDoc.put("agentId", harness.runtime().getInstanceNo());
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, rejectDoc);

        AtomicInteger runningRejectCalls = new AtomicInteger(0);
        AtomicInteger runErrorCalls = new AtomicInteger(0);
        try {
            harness.tm().registerCustomEndpoint("POST", "Task/running/" + rejectTaskId, (m, r, q, body) -> {
                runningRejectCalls.incrementAndGet();
                return "{\"code\":\"ok\",\"data\":{\"successIds\":[]}}".getBytes(StandardCharsets.UTF_8);
            });
            harness.tm().registerCustomEndpoint("POST", "Task/runError/" + rejectTaskId, (m, r, q, body) -> {
                runErrorCalls.incrementAndGet();
                harness.tm().updateField(EngineRuntime.TASK_COLLECTION, rejectTaskId, "status", "runError");
                return ("{\"code\":\"ok\",\"data\":{\"successIds\":[\"" + rejectTaskId + "\"]}}").getBytes(StandardCharsets.UTF_8);
            });

            Method startTaskMethod = TapdataTaskScheduler.class.getDeclaredMethod("startTask", TaskDto.class);
            startTaskMethod.setAccessible(true);
            startTaskMethod.invoke(scheduler, rejectTask);

            assertEquals(1, runningRejectCalls.get(), "startTask 必须先请求 TM Task/running/{taskId}");
            assertNull(scheduler.getTaskClientMap().get(rejectTaskId),
                    "TM 拒收 running 时严禁创建幻影 Jet 作业");
            assertEquals(initialPermits, semaphore.availablePermits(),
                    "permitAcquired==false 时严禁多调 release() 导致 startTaskSemaphore 许可膨胀");
            assertEquals(1, runErrorCalls.get(), "TM 拒收 running 后应上报 runError");
        } finally {
            harness.tm().clearCustomEndpoints();
        }

        // 2A. 在独立隔离的 TaskClient 上验证 stopJetJobIfStatusIsRunning 仅在 JobStatus.RUNNING 时置 ERROR 并 suspend()
        // （使用 SYNC_TYPE_TEST_RUN 避免启动 TaskPingTimeMonitor 误触发 INTERNAL_STOP，绝不反射污染运行中真实任务的 TaskClient）
        String isolatedTaskId = harness.newObjectIdHex();
        TaskDto isolatedTask = TaskDtoBuilder.buildMigrateTask(
                isolatedTaskId, "it-eng012-08-isolated-suspend-guard",
                harness.newObjectIdHex(), harness.newObjectIdHex(), List.of("t_isolated"));
        isolatedTask.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
        Job spyJob = mock(Job.class);
        when(spyJob.isLightJob()).thenReturn(false);
        when(spyJob.getStatus()).thenReturn(JobStatus.RUNNING);
        HazelcastTaskClient isolatedClient = new HazelcastTaskClient(
                spyJob, isolatedTask,
                harness.runtime().getBean(ClientMongoOperator.class),
                harness.runtime().getBean(ConfigurationCenter.class),
                mock(HazelcastInstance.class));
        scheduler.getTaskClientMap().put(isolatedTaskId, isolatedClient);
        try {
            StopJetProbeNode probeNode = new StopJetProbeNode(isolatedTask);
            TapCodeException simulatedErr = new TapCodeException("11999", "simulated-running-error");
            probeNode.setError(simulatedErr);

            // 非 RUNNING 三态（STARTING / SUSPENDED / COMPLETED）：严禁置 TerminalMode.ERROR 或调 suspend()
            for (JobStatus nonRunning : List.of(JobStatus.STARTING, JobStatus.SUSPENDED, JobStatus.COMPLETED)) {
                probeNode.callStopJetJob(nonRunning, isolatedTask, spyJob);
                assertNull(isolatedClient.getTerminalMode(), "非 RUNNING 状态 " + nonRunning + " 不得置 TerminalMode.ERROR");
                verify(spyJob, times(0)).suspend();
            }

            // 仅 JobStatus.RUNNING 才置 TerminalMode.ERROR、绑定 error 并调 suspend()
            probeNode.callStopJetJob(JobStatus.RUNNING, isolatedTask, spyJob);
            assertEquals(TerminalMode.ERROR, isolatedClient.getTerminalMode(),
                    "JobStatus.RUNNING 必须将 TaskClient 置为 TerminalMode.ERROR");
            assertEquals(simulatedErr, isolatedClient.getError(), "JobStatus.RUNNING 必须将首错挂到 TaskClient");
            verify(spyJob, times(1)).suspend();
        } finally {
            scheduler.getTaskClientMap().remove(isolatedTaskId, isolatedClient);
            isolatedClient.close();
        }

        // 2B. 真 MongoDB 运行任务触发真实节点异常 -> 端到端验证 ERROR 终态、Jet suspend 收口与启动许可完整归还
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("suspend_only_running");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "ok"));
        TaskDto realErrTask = TaskDtoBuilder.syncPipeline(
                        harness.newObjectIdHex(), "it-eng012-08-e2e-running-error",
                        pair.sourceSpec().id, coll,
                        pair.targetSpec().id, coll)
                .addStandardJs("js-real-err",
                        "if (record._id == 999 || record._id === '999') { throw new Error('eng012_08_real_running_error'); } return record;")
                .build();

        String taskId = harness.prepareAndStartCdc(pair, realErrTask, mongoIntPkFields());
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));
            TaskClient<TaskDto> realClient = scheduler.getTaskClientMap().get(taskId);
            assertNotNull(realClient);
            assertNull(realClient.getTerminalMode());

            // 注入毒丸触发运行中节点真实报错 -> 经 errorHandle -> stopJetJobIfStatusIsRunning(RUNNING) 置 ERROR 并 suspend
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 999).append("name", "boom"));
            harness.awaitTaskError(taskId, 60);

            assertEquals(TerminalMode.ERROR, realClient.getTerminalMode(),
                    "运行中真实节点异常必须将真实 TaskClient 置为 TerminalMode.ERROR");
            assertNotNull(realClient.getError(), "真实节点异常必须挂到 TaskClient.error");
            List<Map<String, Object>> errEvents = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
            assertTrue(String.valueOf(errEvents).contains("eng012_08_real_running_error"),
                    "真实运行异常必须上报 errorEvents，实际=" + errEvents);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(taskId),
                    "异常收口后 taskClientMap 必须清理完毕");
        } finally {
            harness.stopIfRunning(taskId);
        }
        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                () -> semaphore.availablePermits() == initialPermits,
                "真实任务异常收口后 startTaskSemaphore 许可必须完整归还初值 " + initialPermits);
    }

    @Test
    @DisplayName("ENG-01.2-09 共享缓存清理未完时新启动延后（deferStartUntilCacheCleanupCompletes）与等待期 stopTask 取消待启")
    void eng01_2_09_deferStartUntilCacheCleanupCompletesAndCancelOnStop() throws Exception {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        @SuppressWarnings("unchecked")
        Map<String, CompletableFuture<Void>> cacheCleanupFutures =
                (Map<String, CompletableFuture<Void>>) ReflectionTestUtils.getField(scheduler, "cacheCleanupFutures");
        @SuppressWarnings("unchecked")
        Map<String, TaskDto> startsWaiting =
                (Map<String, TaskDto>) ReflectionTestUtils.getField(scheduler, "startsWaitingForCacheCleanup");
        assertNotNull(cacheCleanupFutures);
        assertNotNull(startsWaiting);

        Method startTaskMethod = TapdataTaskScheduler.class.getDeclaredMethod("startTask", TaskDto.class);
        startTaskMethod.setAccessible(true);

        // 路径 A：存在未完清理 future -> startTask 延后入 startsWaitingForCacheCleanup -> 清理完成后自动重发 sendStartTask 拉起真 MongoDB 任务
        EngineFeatureHarness.DbPair pairA = harness.mongoToMongoWithGate("defer_start_a");
        String collA = pairA.table();
        pairA.sourceMongo().collection(collA).insertOne(new Document("_id", 1).append("name", "after_cleanup"));
        String taskIdA = harness.newObjectIdHex();
        TaskDto taskA = TaskDtoBuilder.buildMigrateTask(
                taskIdA, "it-eng012-09-defer-a", pairA.sourceSpec().id, pairA.targetSpec().id, List.of(collA));
        taskA.setAgentId(harness.runtime().getInstanceNo());
        TaskFixture.prepareCustom(harness.runtime(), taskA,
                List.of(pairA.sourceSpec(), pairA.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(collA, mongoIntPkFields()))));
        // 写入 MockTM 但先不置 wait_run（避免定时轮询抢跑），改用 status=scheduling 模拟已受理状态，再手动触发 startTask
        Map<String, Object> docA = harness.runtime().toMap(taskA);
        docA.put("_id", taskIdA);
        docA.put("status", TaskDto.STATUS_SCHEDULING);
        docA.put("agentId", harness.runtime().getInstanceNo());
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, docA);
        harness.trackTask(taskIdA);

        CompletableFuture<Void> cleanupA = new CompletableFuture<>();
        cacheCleanupFutures.put(taskIdA, cleanupA);
        try {
            startTaskMethod.invoke(scheduler, taskA);
            assertTrue(startsWaiting.containsKey(taskIdA),
                    "存在未完缓存清理时 startTask 必须将任务挂入 startsWaitingForCacheCleanup");
            assertNull(scheduler.getTaskClientMap().get(taskIdA),
                    "缓存清理未完成前严禁抢跑拉起 Jet 作业");

            // 模拟清理完成：严格按 runCacheDestroy 顺序先移除 future 再 complete
            cacheCleanupFutures.remove(taskIdA, cleanupA);
            cleanupA.complete(null);

            harness.runtime().awaitTaskStatus(taskIdA, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitMongoCount(pairA.targetMongo(), collA, 1L, Duration.ofSeconds(60));
            assertEquals("after_cleanup", pairA.targetMongo().findFirstByField(collA, "_id", 1).getString("name"));
            assertFalse(startsWaiting.containsKey(taskIdA), "自动拉起后 startsWaitingForCacheCleanup 应已移除该任务");
        } finally {
            cacheCleanupFutures.remove(taskIdA, cleanupA);
            startsWaiting.remove(taskIdA);
            harness.stopCleanly(taskIdA);
        }

        // 路径 B：等待期收到 sendStopTask -> 立即移除待启项，清理完成后不再拉起
        EngineFeatureHarness.DbPair pairB = harness.mongoToMongoWithGate("defer_start_b");
        String taskIdB = harness.newObjectIdHex();
        TaskDto taskB = TaskDtoBuilder.buildMigrateTask(
                taskIdB, "it-eng012-09-defer-b", pairB.sourceSpec().id, pairB.targetSpec().id, List.of(pairB.table()));
        taskB.setAgentId(harness.runtime().getInstanceNo());
        TaskFixture.prepareCustom(harness.runtime(), taskB,
                List.of(pairB.sourceSpec(), pairB.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(pairB.table(), mongoIntPkFields()))));
        Map<String, Object> docB = harness.runtime().toMap(taskB);
        docB.put("_id", taskIdB);
        docB.put("status", TaskDto.STATUS_SCHEDULING);
        docB.put("agentId", harness.runtime().getInstanceNo());
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, docB);

        CompletableFuture<Void> cleanupB = new CompletableFuture<>();
        cacheCleanupFutures.put(taskIdB, cleanupB);
        try {
            startTaskMethod.invoke(scheduler, taskB);
            assertTrue(startsWaiting.containsKey(taskIdB), "任务 B 必须已进入等待缓存清理队列");

            // 等待期内调用 sendStopTask 取消待启
            scheduler.sendStopTask(taskIdB);
            assertFalse(startsWaiting.containsKey(taskIdB),
                    "等待期调用 sendStopTask 必须立即移除 startsWaitingForCacheCleanup 中的待启任务");

            // 清理完成后，持续观察 2 秒确认绝不再拉起任务 B
            cacheCleanupFutures.remove(taskIdB, cleanupB);
            cleanupB.complete(null);
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(2), Duration.ofMillis(200),
                    () -> scheduler.getTaskClientMap().get(taskIdB) == null
                            && !TaskDto.STATUS_RUNNING.equals(harness.runtime().getTaskStatus(taskIdB)),
                    "等待期已取消的待启任务在清理完成后绝不得再次拉起");
        } finally {
            cacheCleanupFutures.remove(taskIdB, cleanupB);
            startsWaiting.remove(taskIdB);
            harness.stopIfRunning(taskIdB);
        }
    }

    private HazelcastTaskClient newControlledClient(String name, Job job) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName(name);
        task.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        task.setDag(DAG.build(new com.tapdata.tm.commons.task.dto.Dag(Collections.emptyList(), Collections.emptyList())));
        return new HazelcastTaskClient(
                job, task,
                harness.runtime().getBean(ClientMongoOperator.class),
                harness.runtime().getBean(ConfigurationCenter.class),
                mock(HazelcastInstance.class));
    }

    private static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }

    private static final class StopJetProbeNode extends HazelcastBaseNode {
        StopJetProbeNode(TaskDto taskDto) {
            super(buildCtx(taskDto));
            ReflectionTestUtils.setField(this, "obsLogger", ObsLoggerFactory.getInstance().getObsLogger(taskDto));
        }

        private static ProcessorBaseContext buildCtx(TaskDto taskDto) {
            TableNode n = new TableNode();
            n.setId("stop-jet-probe");
            n.setName("stop-jet-probe");
            ProcessorBaseContext ctx = mock(ProcessorBaseContext.class);
            when(ctx.getTaskDto()).thenReturn(taskDto);
            org.mockito.Mockito.doReturn(n).when(ctx).getNode();
            return ctx;
        }

        void setError(TapCodeException err) {
            this.error = err;
        }

        void callStopJetJob(JobStatus status, TaskDto taskDto, Job job) {
            stopJetJobIfStatusIsRunning(status, taskDto, job);
        }
    }
}
