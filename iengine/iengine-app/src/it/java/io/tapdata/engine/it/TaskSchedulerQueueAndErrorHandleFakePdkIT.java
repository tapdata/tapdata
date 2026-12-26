package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.ErrorEvent;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkOffsetOutOfLogEx;
import io.tapdata.exception.TapPdkReadMissingPrivilegesEx;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.OpType;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.flow.engine.V2.task.operation.StartTaskOperation;
import io.tapdata.flow.engine.V2.task.operation.StopTaskOperation;
import io.tapdata.flow.engine.V2.task.operation.TaskOperation;
import io.tapdata.flow.engine.V2.util.TaskOperationQueue;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-01.2 任务操作队列、幂等启停、终态优先级矩阵与 {@link HazelcastBaseNode#errorHandle}（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#112} 6 条零外库用例：
 * {@code ENG-01-09}、{@code ENG-01.2-01} ~ {@code ENG-01.2-05}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-01.2 调度队列优先级、幂等启停、终态覆盖矩阵与节点 errorHandle（Fake-PDK）")
class TaskSchedulerQueueAndErrorHandleFakePdkIT {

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
    @DisplayName("ENG-01-09 D1.8 幂等重复启停与非法 taskId 命令防御")
    void eng01_09_idempotentStartStopAndUnknownTaskIdGuard() throws Exception {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("idem_startstop");
        String table = pair.table();
        pair.source()
                .seedBatchRow(table, row(1, "alpha"))
                .seedBatchRow(table, row(2, "beta"));

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng01-09-idempotent",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskFixture.prepareCustom(
                harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));

        // 写入 MockTM 后通过调度器对同一 taskId 并发双 sendStartTask
        Map<String, Object> doc = harness.runtime().toMap(task);
        doc.put("_id", taskIdHex);
        doc.put("status", TaskDto.STATUS_WAIT_RUN);
        doc.put("agentId", harness.runtime().getInstanceNo());
        doc.put("pingTime", System.currentTimeMillis());
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, doc);
        harness.trackTask(taskIdHex);

        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            Runnable triggerStart = () -> {
                ready.countDown();
                try {
                    go.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                scheduler.sendStartTask(task);
            };
            Future<?> f1 = pool.submit(triggerStart);
            Future<?> f2 = pool.submit(triggerStart);
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            f1.get(15, TimeUnit.SECONDS);
            f2.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        harness.runtime().awaitTaskStatus(taskIdHex, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskIdHex, "CDC", 120);
        pair.target().awaitTargetRowCount(table, 2L, Duration.ofSeconds(30));

        TaskClient<TaskDto> runningClient = scheduler.getTaskClientMap().get(taskIdHex);
        assertNotNull(runningClient, "并发双 start 后必须存在且仅维护 1 个运行中的 TaskClient");
        assertEquals(1, scheduler.getTaskClientMap().keySet().stream().filter(taskIdHex::equals).count());

        // 连续重复 sendStopTask 幂等收敛，不抛 NPE
        scheduler.sendStopTask(taskIdHex);
        scheduler.sendStopTask(taskIdHex);
        harness.runtime().awaitTaskStatus(taskIdHex, 60, TaskDto.STATUS_STOP, "stopped");
        harness.stopCleanly(taskIdHex);
        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                () -> !scheduler.getTaskClientMap().containsKey(taskIdHex),
                "重复 stop 后 taskClientMap 应已清理该任务");

        // 未知 taskId 停机命令防御：安全返回不抛 NPE，且不向 taskClientMap 写入脏条目
        String unknownTaskId = harness.newObjectIdHex();
        Method stopTaskMethod = TapdataTaskScheduler.class.getDeclaredMethod("stopTask", String.class);
        stopTaskMethod.setAccessible(true);
        stopTaskMethod.invoke(scheduler, unknownTaskId);
        scheduler.sendStopTask(unknownTaskId);
        assertFalse(scheduler.getTaskClientMap().containsKey(unknownTaskId),
                "未知 taskId 停止后不得在 taskClientMap 残留脏项");
        assertNull(harness.tm().findById(EngineRuntime.TASK_COLLECTION, unknownTaskId),
                "未知 taskId 停止不得在 TM 中伪造任务文档");
    }

    @Test
    @DisplayName("ENG-01.2-01 TaskOperationQueue 同 taskId 同类操作去重与容量上限（100）背压拒绝")
    void eng01_2_01_taskOperationQueueDeduplicationCapacity100AndNullTaskIdGuard() {
        TaskOperationQueue queue = new TaskOperationQueue(100);

        // 1. taskId == null 安全返回 false
        assertFalse(queue.offer(StopTaskOperation.create().taskId(null)),
                "taskId 为 null 时 offer 必须安全返回 false");
        assertNull(queue.poll(), "拒绝 null taskId 后队列必须保持为空");

        // 2. 同 taskId 连续 offer 相同 OpType（START / STOP）去重：返回 true 但队列仅存 1 项
        TaskDto t1 = stubTaskDto(new ObjectId(), "dedup-start");
        assertTrue(queue.offer(StartTaskOperation.create().taskDto(t1)));
        assertTrue(queue.offer(StartTaskOperation.create().taskDto(t1)),
                "同 taskId 重复 offer 相同 START 操作必须幂等返回 true");
        TaskOperation firstStart = queue.poll();
        assertNotNull(firstStart);
        assertEquals(OpType.START, firstStart.getOpType());
        assertEquals(t1.getId().toHexString(), firstStart.getTaskId());
        assertNull(queue.poll(), "去重后队列不得残留第二条相同 START 操作");

        String stopId = new ObjectId().toHexString();
        assertTrue(queue.offer(StopTaskOperation.create().taskId(stopId)));
        assertTrue(queue.offer(StopTaskOperation.create().taskId(stopId)),
                "同 taskId 重复 offer 相同 STOP 操作必须幂等返回 true");
        assertNotNull(queue.poll());
        assertNull(queue.poll(), "去重后队列不得残留第二条相同 STOP 操作");

        // 3. 填满至 capacity=100 后第 101 个新任务背压拒绝且不覆写已有操作
        List<String> acceptedIds = new ArrayList<>(100);
        for (int i = 0; i < 100; i++) {
            TaskDto td = stubTaskDto(new ObjectId(), "cap-" + i);
            assertTrue(queue.offer(StartTaskOperation.create().taskDto(td)),
                    "第 " + (i + 1) + " 个任务在容量 100 内必须入队成功");
            acceptedIds.add(td.getId().toHexString());
        }
        TaskDto overflow = stubTaskDto(new ObjectId(), "cap-overflow");
        assertFalse(queue.offer(StartTaskOperation.create().taskDto(overflow)),
                "容量满 100 后第 101 个新任务 offer 必须返回 false 背压拒绝");

        List<String> drainedIds = new ArrayList<>(100);
        TaskOperation op;
        while ((op = queue.poll()) != null) {
            drainedIds.add(op.getTaskId());
        }
        assertEquals(acceptedIds, drainedIds, "背压拒绝不得覆写已有 100 项操作，且必须严格 FIFO 出队");
    }

    @Test
    @DisplayName("ENG-01.2-02 TaskOperationQueue 停止等非启动操作（otherIds）优先于 START（startIds）出队防饥饿")
    void eng01_2_02_taskOperationQueuePrioritizesNonStartOverStartFifo() {
        TaskOperationQueue queue = new TaskOperationQueue(100);
        List<String> startIds = List.of("start-1", "start-2", "start-3", "start-4");
        List<String> stopIds = List.of("stop-1", "stop-2", "stop-3");

        for (String id : startIds) {
            ObjectId oid = new ObjectId();
            TaskDto td = stubTaskDto(oid, id);
            assertTrue(queue.offer(StartTaskOperation.create().taskDto(td)));
        }
        for (String id : stopIds) {
            assertTrue(queue.offer(StopTaskOperation.create().taskId(id)));
        }

        // 必须先按 FIFO 弹出全部 otherIds（STOP），再按 FIFO 弹出 startIds（START）
        List<String> polledStopIds = new ArrayList<>();
        for (int i = 0; i < stopIds.size(); i++) {
            TaskOperation op = queue.poll();
            assertNotNull(op);
            assertEquals(OpType.STOP, op.getOpType(), "非启动操作（STOP）必须优先于 START 出队");
            polledStopIds.add(op.getTaskId());
        }
        assertEquals(stopIds, polledStopIds, "otherIds 内部必须保持 FIFO 顺序");

        List<String> polledStartNames = new ArrayList<>();
        for (int i = 0; i < startIds.size(); i++) {
            TaskOperation op = queue.poll();
            assertNotNull(op);
            assertEquals(OpType.START, op.getOpType(), "全部 STOP 出队后才应轮到 START");
            polledStartNames.add(((StartTaskOperation) op).getTaskDto().getName());
        }
        assertEquals(startIds, polledStartNames, "startIds 内部必须保持 FIFO 顺序");
        assertNull(queue.poll());
    }

    @Test
    @DisplayName("ENG-01.2-03 TaskOperationQueue 同 taskId 异类操作互斥拒收与 taskOpEnqueue 自旋重试放行")
    void eng01_2_03_differentOpTypeRejectedAndTaskOpEnqueueSpinRetriesUntilConsumed() throws Exception {
        // 使用独立 TapdataTaskScheduler 实例以驱动其真实 taskOpEnqueue(500ms 自旋) 与私有 TaskOperationQueue，绝不污染运行中单例
        TapdataTaskScheduler isolatedScheduler = new TapdataTaskScheduler();
        TaskOperationQueue queue = (TaskOperationQueue) ReflectionTestUtils.getField(isolatedScheduler, "taskOperationQueue");
        assertNotNull(queue);

        TaskDto task = stubTaskDto(new ObjectId(), "spin-retry-task");
        String taskId = task.getId().toHexString();
        StartTaskOperation startOp = StartTaskOperation.create().taskDto(task);
        StopTaskOperation stopOp = StopTaskOperation.create().taskId(taskId);

        // 1. 队内已有 START 时，异类操作 STOP 直接 offer 必须返回 false 且保留原 START
        assertTrue(queue.offer(startOp));
        assertFalse(queue.offer(stopOp), "同 taskId 已有 START 时 offer STOP 必须互斥返回 false");

        // 2. 启动后台线程调用生产方法 TapdataTaskScheduler#taskOpEnqueue(STOP) 进入 500ms 自旋等待
        Method enqueueMethod = TapdataTaskScheduler.class.getDeclaredMethod("taskOpEnqueue", TaskOperation.class);
        enqueueMethod.setAccessible(true);
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> enqueueFuture = CompletableFuture.runAsync(() -> {
            started.countDown();
            try {
                enqueueMethod.invoke(isolatedScheduler, stopOp);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        assertTrue(started.await(5, TimeUnit.SECONDS));

        // 确认在 START 未被消费前，taskOpEnqueue 保持阻塞自旋且原 START 仍在队内
        ItAssertions.assertRemainsTrue(Duration.ofMillis(200), Duration.ofMillis(50),
                () -> !enqueueFuture.isDone(),
                "原 START 未被消费前，同 taskId 的 STOP 自旋入队必须保持等待");

        TaskOperation consumed = queue.poll();
        assertNotNull(consumed);
        assertEquals(OpType.START, consumed.getOpType(), "互斥拒收期间原 START 操作不得被覆写或丢失");
        assertEquals(taskId, consumed.getTaskId());

        // 3. 消费 START 后，taskOpEnqueue 500ms 自旋应在下一轮成功将 STOP 入队并结束
        enqueueFuture.get(5, TimeUnit.SECONDS);
        TaskOperation next = queue.poll();
        assertNotNull(next, "消费 START 后自旋中的 STOP 必须成功入队");
        assertEquals(OpType.STOP, next.getOpType());
        assertEquals(taskId, next.getTaskId());
    }

    @Test
    @DisplayName("ENG-01.2-04 HazelcastTaskClient#terminalMode 四态覆盖优先级矩阵验证")
    void eng01_2_04_hazelcastTaskClientTerminalModePrecedenceMatrix() {
        // 1. STOP_GRACEFUL 不被后续 ERROR / COMPLETE 覆盖，但会被 INTERNAL_STOP 覆盖
        HazelcastTaskClient fromStopGraceful = newTestTaskClient("tm-stop-graceful");
        fromStopGraceful.terminalMode(TerminalMode.STOP_GRACEFUL);
        fromStopGraceful.terminalMode(TerminalMode.ERROR);
        assertEquals(TerminalMode.STOP_GRACEFUL, fromStopGraceful.getTerminalMode(),
                "STOP_GRACEFUL 不得被 ERROR 覆盖");
        fromStopGraceful.terminalMode(TerminalMode.COMPLETE);
        assertEquals(TerminalMode.STOP_GRACEFUL, fromStopGraceful.getTerminalMode(),
                "STOP_GRACEFUL 不得被 COMPLETE 覆盖");
        fromStopGraceful.terminalMode(TerminalMode.INTERNAL_STOP);
        assertEquals(TerminalMode.INTERNAL_STOP, fromStopGraceful.getTerminalMode(),
                "STOP_GRACEFUL 可被 INTERNAL_STOP 覆盖");

        // 2. ERROR 不被后续 COMPLETE 覆盖，但会被 STOP_GRACEFUL 与 INTERNAL_STOP 覆盖（红线 #8 根因锁死）
        HazelcastTaskClient fromErrorToStop = newTestTaskClient("tm-error-stop");
        fromErrorToStop.terminalMode(TerminalMode.ERROR);
        fromErrorToStop.terminalMode(TerminalMode.COMPLETE);
        assertEquals(TerminalMode.ERROR, fromErrorToStop.getTerminalMode(),
                "ERROR 不得被 COMPLETE 覆盖");
        fromErrorToStop.terminalMode(TerminalMode.STOP_GRACEFUL);
        assertEquals(TerminalMode.STOP_GRACEFUL, fromErrorToStop.getTerminalMode(),
                "ERROR 会被 STOP_GRACEFUL 覆盖（红线 #8 需独立守卫异常日志与 errorEvents）");

        HazelcastTaskClient fromErrorToInternal = newTestTaskClient("tm-error-internal");
        fromErrorToInternal.terminalMode(TerminalMode.ERROR);
        fromErrorToInternal.terminalMode(TerminalMode.INTERNAL_STOP);
        assertEquals(TerminalMode.INTERNAL_STOP, fromErrorToInternal.getTerminalMode(),
                "ERROR 会被 INTERNAL_STOP 覆盖");

        // 3. COMPLETE 可被 ERROR / STOP_GRACEFUL / INTERNAL_STOP 全部覆盖
        for (TerminalMode override : List.of(TerminalMode.ERROR, TerminalMode.STOP_GRACEFUL, TerminalMode.INTERNAL_STOP)) {
            HazelcastTaskClient fromComplete = newTestTaskClient("tm-complete-" + override.name());
            fromComplete.terminalMode(TerminalMode.COMPLETE);
            assertEquals(TerminalMode.COMPLETE, fromComplete.getTerminalMode());
            fromComplete.terminalMode(override);
            assertEquals(override, fromComplete.getTerminalMode(),
                    "COMPLETE 必须允许被 " + override + " 覆盖");
        }
    }

    @Test
    @DisplayName("ENG-01.2-05 HazelcastBaseNode#errorHandle 跳过策略命中不断任务、首错锁定与 beforeStop 语义")
    void eng01_2_05_hazelcastBaseNodeErrorHandleSkipFirstErrorLockAndSpecialExceptions() {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        // (1) 命中 errorEvents 中 skip=true：返回 null、不执行 beforeStop、任务继续 running
        String skipTaskId = harness.newObjectIdHex();
        TaskDto skipTask = stubTaskDto(new ObjectId(skipTaskId), "err-skip-task");
        ErrorEvent skipRule = new ErrorEvent("skippable-duplicate-key", "11001", "seed-stack");
        skipRule.setSkip(true);
        skipTask.setErrorEvents(new ArrayList<>(List.of(skipRule)));
        seedTaskInMockTm(skipTask);

        ErrorHandleProbeNode skipNode = new ErrorHandleProbeNode(skipTask, operator);
        AtomicInteger skipBeforeStopCount = new AtomicInteger(0);
        TapCodeException skipResult = skipNode.errorHandle(
                new TapCodeException("11001", "skippable-duplicate-key"),
                "fallback-msg",
                skipBeforeStopCount::incrementAndGet);

        assertNull(skipResult, "命中 skip=true 策略时 errorHandle 必须返回 null");
        assertEquals(0, skipBeforeStopCount.get(), "命中跳过策略时严禁执行 beforeStop");
        assertTrue(skipNode.isNodeRunning(), "命中跳过策略时节点 running 状态必须保持 true");
        assertNull(skipNode.capturedError(), "命中跳过策略时不得锁定 node.error");

        // 源码实证缺陷（ENG-DEF-73）：HazelcastBaseNode:756 调用 errorEvents.remove(errorEvent.get())，
        // 但 ErrorEvent 使用 Lombok @Data 默认 equals 比对随机 ObjectId 与 skip 字段，导致已命中的 skip=true 规则永远无法从列表中移除
        int remainingSkipRuleCount = skipTask.getErrorEvents().size();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#112/ENG-DEF-73",
                "HazelcastBaseNode#errorHandle:756 使用 List.remove(new ErrorEvent(...))，而 ErrorEvent(@Data) 默认 equals 比对随机 ObjectId/skip/stacks，导致命中 skip=true 的规则永远无法移除",
                "ENG-DEF-73 命中跳过项移除",
                () -> assertEquals(0, remainingSkipRuleCount,
                        "ENG-DEF-73 命中跳过项移除: 命中 skip=true 策略后应从 taskDto.errorEvents 移除该项"));

        // (2) 非跳过首错：执行 beforeStop 1 次、锁定 this.error、保存 errorEvent；二次不同异常不重复执行 beforeStop
        String fatalTaskId = harness.newObjectIdHex();
        TaskDto fatalTask = stubTaskDto(new ObjectId(fatalTaskId), "err-fatal-task");
        fatalTask.setErrorEvents(new ArrayList<>());
        seedTaskInMockTm(fatalTask);

        ErrorHandleProbeNode fatalNode = new ErrorHandleProbeNode(fatalTask, operator);
        AtomicInteger fatalBeforeStopCount = new AtomicInteger(0);
        TapCodeException firstEx = new TapCodeException("11002", "first-fatal-root-cause");
        TapCodeException firstReturned = fatalNode.errorHandle(firstEx, "first-msg", fatalBeforeStopCount::incrementAndGet);

        assertSame(firstEx, firstReturned, "非跳过首错必须返回包装/原始 TapCodeException");
        assertEquals(1, fatalBeforeStopCount.get(), "非跳过首错必须精确执行 1 次 beforeStop");
        assertFalse(fatalNode.isNodeRunning(), "非跳过首错后 running 必须置 false");
        assertSame(firstEx, fatalNode.capturedError(), "this.error 必须锁定首错");
        List<Map<String, Object>> persistedFatalErrors = harness.tm().getErrorEvents(fatalTaskId);
        assertEquals(1, persistedFatalErrors.size(), "首错必须持久化写入 MockTM Task.errorEvents");
        assertEquals("first-fatal-root-cause", persistedFatalErrors.get(0).get("message"));

        TapCodeException secondEx = new TapCodeException("11003", "second-cascade-error");
        TapCodeException secondReturned = fatalNode.errorHandle(secondEx, "second-msg", fatalBeforeStopCount::incrementAndGet);
        assertSame(secondEx, secondReturned);
        assertEquals(1, fatalBeforeStopCount.get(), "二次不同异常严禁重复触发 beforeStop");
        assertSame(firstEx, fatalNode.capturedError(), "二次不同异常不得覆写已锁定的首错 this.error");

        // (3) TapPdkOffsetOutOfLogEx 与 TapPdkReadMissingPrivilegesEx 走 errorEvent=null，不写入错误列表
        String offsetTaskId = harness.newObjectIdHex();
        TaskDto offsetTask = stubTaskDto(new ObjectId(offsetTaskId), "err-offset-task");
        offsetTask.setErrorEvents(new ArrayList<>());
        seedTaskInMockTm(offsetTask);
        ErrorHandleProbeNode offsetNode = new ErrorHandleProbeNode(offsetTask, operator);
        AtomicInteger offsetBeforeStop = new AtomicInteger(0);
        offsetNode.errorHandle(new TapPdkOffsetOutOfLogEx("fake-pdk", "seq-0", new RuntimeException("log purged")),
                "offset-expired", offsetBeforeStop::incrementAndGet);
        assertEquals(1, offsetBeforeStop.get(), "TapPdkOffsetOutOfLogEx 仍是非跳过异常，应执行 beforeStop");
        assertTrue(harness.tm().getErrorEvents(offsetTaskId).isEmpty(),
                "TapPdkOffsetOutOfLogEx 必须走 errorEvent=null，不得写入 Task.errorEvents");

        String privTaskId = harness.newObjectIdHex();
        TaskDto privTask = stubTaskDto(new ObjectId(privTaskId), "err-priv-task");
        privTask.setErrorEvents(new ArrayList<>());
        seedTaskInMockTm(privTask);
        ErrorHandleProbeNode privNode = new ErrorHandleProbeNode(privTask, operator);
        AtomicInteger privBeforeStop = new AtomicInteger(0);
        privNode.errorHandle(new TapPdkReadMissingPrivilegesEx("fake-pdk", "t1", List.of("SELECT"), new RuntimeException("denied")),
                "missing-priv", privBeforeStop::incrementAndGet);
        assertEquals(1, privBeforeStop.get(), "TapPdkReadMissingPrivilegesEx 仍是非跳过异常，应执行 beforeStop");
        assertTrue(harness.tm().getErrorEvents(privTaskId).isEmpty(),
                "TapPdkReadMissingPrivilegesEx 必须走 errorEvent=null，不得写入 Task.errorEvents");
    }

    private HazelcastTaskClient newTestTaskClient(String name) {
        TaskDto task = stubTaskDto(new ObjectId(), name);
        task.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
        TableNode node = new TableNode();
        node.setId("n1");
        node.setName("n1");
        task.setDag(com.tapdata.tm.commons.dag.DAG.build(
                new com.tapdata.tm.commons.task.dto.Dag(Collections.emptyList(), Collections.emptyList())));
        Job mockJob = mock(Job.class);
        return new HazelcastTaskClient(
                mockJob,
                task,
                harness.runtime().getBean(ClientMongoOperator.class),
                harness.runtime().getBean(ConfigurationCenter.class),
                mock(HazelcastInstance.class));
    }

    private void seedTaskInMockTm(TaskDto task) {
        Map<String, Object> doc = harness.runtime().toMap(task);
        doc.put("_id", task.getId().toHexString());
        doc.put("status", TaskDto.STATUS_RUNNING);
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, doc);
    }

    private static TaskDto stubTaskDto(ObjectId id, String name) {
        TaskDto td = new TaskDto();
        td.setId(id);
        td.setName(name);
        td.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        td.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        return td;
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    /** 真实继承 {@link HazelcastBaseNode} 的最小探针，不 mock errorHandle / whetherToSkip / saveErrorEvent 任何生产方法。 */
    private static final class ErrorHandleProbeNode extends HazelcastBaseNode {
        ErrorHandleProbeNode(TaskDto taskDto, ClientMongoOperator operator) {
            super(buildContext(taskDto));
            this.clientMongoOperator = operator;
            ObsLogger obs = ObsLoggerFactory.getInstance().getObsLogger(taskDto);
            ReflectionTestUtils.setField(this, "obsLogger", obs);
            this.running.set(true);
        }

        private static ProcessorBaseContext buildContext(TaskDto taskDto) {
            TableNode node = new TableNode();
            node.setId("probe-node");
            node.setName("probe-node");
            ProcessorBaseContext ctx = mock(ProcessorBaseContext.class);
            when(ctx.getTaskDto()).thenReturn(taskDto);
            org.mockito.Mockito.doReturn(node).when(ctx).getNode();
            return ctx;
        }

        boolean isNodeRunning() {
            return this.running.get();
        }

        Throwable capturedError() {
            return this.error;
        }
    }
}
