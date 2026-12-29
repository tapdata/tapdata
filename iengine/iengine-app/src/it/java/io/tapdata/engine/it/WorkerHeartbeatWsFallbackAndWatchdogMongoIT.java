package io.tapdata.engine.it;

import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import io.tapdata.Schedule.ConnectorManager;
import io.tapdata.Schedule.Stage6AWorkerExitHook;
import io.tapdata.Schedule.WorkerHeatBeatReports;
import io.tapdata.flow.engine.V2.monitor.heartbeat.HeartbeatProgressRegistry;
import io.tapdata.flow.engine.V2.monitor.heartbeat.HeartbeatProgressWatchdog;
import io.tapdata.flow.engine.V2.monitor.impl.TaskPingTimeMonitor;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.util.ConsumerImpl;
import io.tapdata.flow.engine.V2.util.SupplierImpl;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.utils.AppType;
import io.tapdata.websocket.ManagementWebsocketHandler;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * ENG-16.6 引擎心跳优雅退出 {@code ping_time=1} 摘除与非 DAAS 不误退出、{@link ManagementWebsocketHandler}
 * 断连切 HTTP 轮询 / 多 URL 轮转 / 握手超时 / Nginx 退避 / 重连对账，以及
 * {@link HeartbeatProgressWatchdog} 状态机（{@code REQUESTED -> STOPPING -> VERIFYING -> RECOVERED / FAILED / CIRCUIT_OPEN}）、
 * {@code blockCurrentRecovery} 分流与 {@code scan()} 异常隔离（MongoDB 副本集真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#216} 6 条 MongoDB 用例：
 * {@code ENG-14-01}、{@code ENG-14-05}、{@code ENG-14-06}、{@code ENG-16.6-03}、{@code ENG-16.6-04}、{@code ENG-16.6-05}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-16.6 引擎心跳优雅摘除、WS 降级轮询与看门狗熔断（MongoDB 真库）")
class WorkerHeartbeatWsFallbackAndWatchdogMongoIT {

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
    @DisplayName("ENG-14-01 引擎优雅退出 ping_time=1 摘除 + 任务心跳连续超时自停与 Cloud 仅告警容忍")
    void eng14_01_gracefulExitPingTime1TaskHeartbeatTimeoutStopAndCloudTolerance() throws Exception {
        // 1. 优雅退出写入 ping_time=1 摘除（拦截 ConnectorManager.exit 避免 System.exit 杀死测试 JVM）
        ConnectorManager connectorManager = harness.runtime().getBean(ConnectorManager.class);
        ConfigurationCenter configCenter = harness.runtime().getBean(ConfigurationCenter.class);
        ClientMongoOperator op = harness.runtime().getBean(ClientMongoOperator.class);

        WorkerHeatBeatReports reports = new WorkerHeatBeatReports();
        reports.init(connectorManager, configCenter, op);
        int beforeHealthCount = harness.tm().find("Workers/health").size();
        Stage6AWorkerExitHook.runAndVerifyExitCalled(
                harness.runtime().getInstanceNo(), () -> reports.report(true));
        List<Map<String, Object>> healthDocs = harness.tm().find("Workers/health");
        assertTrue(healthDocs.size() > beforeHealthCount);
        Map<String, Object> exitDoc = healthDocs.get(healthDocs.size() - 1);
        assertEquals(1, ((Number) exitDoc.get("ping_time")).intValue(), "优雅退出必须上报 ping_time=1 供 TM 即刻摘除");

        // 2. 任务心跳连续超时自停（DAAS）vs Cloud 仅告警容忍
        HttpClientMongoOperator httpOp = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
        String taskId = harness.newObjectIdHex();
        Map<String, Object> taskDoc = new LinkedHashMap<>();
        taskDoc.put("_id", taskId);
        taskDoc.put("name", "it-eng14-01-hb");
        taskDoc.put("status", TaskDto.STATUS_RUNNING);
        taskDoc.put("agentId", harness.runtime().getInstanceNo());
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, taskDoc);

        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId(taskId));
        dto.setName("it-eng14-01-hb");
        dto.setAgentId(harness.runtime().getInstanceNo());

        AtomicBoolean cloudStopped = new AtomicBoolean(false);
        TaskPingTimeMonitor cloudMonitor = new TaskPingTimeMonitor(
                dto, httpOp,
                new SupplierImpl<>(() -> {
                    cloudStopped.set(true);
                    return true;
                }),
                new ConsumerImpl<>(m -> { }));
        ReflectionTestUtils.setField(cloudMonitor, "latestSuccessPingTime", System.currentTimeMillis() - 120_000L);

        AtomicBoolean daasStopped = new AtomicBoolean(false);
        AtomicReference<TerminalMode> daasMode = new AtomicReference<>();
        TaskPingTimeMonitor daasMonitor = new TaskPingTimeMonitor(
                dto, httpOp,
                new SupplierImpl<>(() -> {
                    daasStopped.set(true);
                    return true;
                }),
                new ConsumerImpl<>(daasMode::set));
        ReflectionTestUtils.setField(daasMonitor, "latestSuccessPingTime", System.currentTimeMillis() - 120_000L);

        Query q = new Query(where("_id").is(dto.getId()).and("agentId").is(dto.getAgentId()));
        Update u = new Update().set("pingTime", System.currentTimeMillis());
        try (LogCapture logs = LogCapture.start(TaskPingTimeMonitor.class)) {
            harness.tm().injectHttpFault("Task/update", 500, 2);
            Stage6ALifecycleSupport.withAppType(AppType.DFS, () -> cloudMonitor.taskPingTimeUseHttp(q, u));
            assertFalse(cloudStopped.get(), "Cloud 模式下心跳连续超窗仅告警绝不自停");
            assertTrue(logs.contains("WARN", "ping_failed_cloud_keep_running"));

            daasMonitor.taskPingTimeUseHttp(q, u);
            assertTrue(daasStopped.get(), "DAAS 模式下心跳连续超窗必须自停");
            assertEquals(TerminalMode.INTERNAL_STOP, daasMode.get());
            assertTrue(logs.contains("WARN", "ping_failed_giveup"));
        } finally {
            harness.tm().clearHttpFaults();
            cloudMonitor.close();
            daasMonitor.close();
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
        }
    }

    @Test
    @DisplayName("ENG-14-05 ManagementWebsocketHandler 启动轮询、WS 稳 10s 停轮询、断连 2s 切轮询+CAS 重连与重连对账")
    void eng14_05_wsFallbackPollingDisconnectCasReconnectAndReconcileAssignedTasks() {
        ManagementWebsocketHandler wsHandler = harness.runtime().getBean(ManagementWebsocketHandler.class);
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        @SuppressWarnings("unchecked")
        Map<String, ScheduledFuture<?>> scheduleMap =
                (Map<String, ScheduledFuture<?>>) ReflectionTestUtils.getField(scheduler, "scheduledFutureMap");
        assertNotNull(scheduleMap);

        // 1. 启动即开轮询：验证 startHttpFallbackBeforeWsReady 启动 start/stop 轮询调度
        ApplicationReadyEvent readyEvent = mock(ApplicationReadyEvent.class);
        when(readyEvent.getApplicationContext()).thenReturn(harness.runtime().getContext());
        wsHandler.startHttpFallbackBeforeWsReady(readyEvent);
        assertTrue(isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME),
                "启动期应开启 HTTP startTask 轮询兜底");
        assertTrue(isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME),
                "启动期应开启 HTTP stopTask 轮询兜底");

        // 2. 经 MockTM 真实断开 WS 会话（触发生产 afterConnectionClosed -> handleWhenPingFailed）→ 2s 防抖自动开启 HTTP 轮询
        scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
        scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
        harness.tm().disconnectAllAgents();
        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                () -> isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME)
                        && isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME),
                "WS 真实断连 2s 防抖后必须自动切回 HTTP 轮询");

        // 验证 CAS triggerReconnect 去重（并发重复触发期间 reconnectInFlight 保护）与断连后自动恢复 WS 连接
        ReflectionTestUtils.invokeMethod(wsHandler, "triggerReconnect");
        ReflectionTestUtils.invokeMethod(wsHandler, "triggerReconnect");
        ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                () -> harness.tm().getWsConnectedAgentIds().contains(harness.runtime().getInstanceNo()),
                "WS 断连触发异步 CAS 重连后必须恢复 /ws/agent 长连接");

        // 3. 验证重连恢复 afterConnectionEstablished 触发 reconcileAssignedTasksAsync("ws-connected") 主动拉起 wait_run 任务
        //    先停掉轮询以证明是由 afterConnectionEstablished 触发的 reconcile 拉起任务，而非轮询碰巧拉起
        scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("ws_reconcile");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "reconciled_by_ws"));
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng14-05-ws-reconcile",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
            wsHandler.afterConnectionEstablished(mock(WebSocketSession.class));

            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> logs.contains("INFO", "Reconcile assigned tasks triggered by: ws-connected"),
                    "WS 重连建立后必须立即触发 reconcileAssignedTasksAsync(\"ws-connected\")");
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, pair.targetMongo().count(coll), "WS 重连对账必须成功拉起 wait_run 任务并完成同步");

            // 4. 真实生产缺陷回归：PING_INTERVAL 从 10s 缩短至 5s 后，handleWhenPingSucceed() 仍使用 10s DebounceUtil.debounce，
            //    健康 WS 每 5s 收到 pong 都会 cancel 并重排 10s 定时器，导致 HTTP 轮询在 WS 稳定超过 12s 后永远无法自动停止！
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            ReflectionTestUtils.invokeMethod(wsHandler, "handleWhenPingSucceed");
            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#216/ENG-DEF-TBD-6A-06",
                    "ManagementWebsocketHandler 将 PING_INTERVAL 缩至 5s 后，handleWhenPingSucceed() 的 10s DebounceUtil 每次 pong 均被取消重置，导致 WS 稳定后 HTTP 轮询永不停止",
                    "HTTP polling must stop after 10s of stable WS",
                    () -> {
                        try {
                            ItAwait.awaitUntil(Duration.ofSeconds(12), Duration.ofMillis(250),
                                    () -> !isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME),
                                    "HTTP polling must stop after 10s of stable WS");
                        } catch (AssertionError e) {
                            throw new AssertionError("HTTP polling must stop after 10s of stable WS (still active="
                                    + isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME) + ")", e);
                        }
                    });
        } finally {
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-14-06 心跳进度看门狗完整状态机（REQUESTED->STOPPING->VERIFYING->RECOVERED）、VERIFYING 无主快败与 1h 3 次 CIRCUIT_OPEN 熔断")
    void eng14_06_watchdogStateMachineVerifyingNoOwnerFailFastAndCircuitOpenBudget() throws Exception {
        ClientMongoOperator op = harness.runtime().getBean(ClientMongoOperator.class);
        String agentId = harness.runtime().getInstanceNo();

        // --- 场景 A：完整闭环 REQUESTED -> STOPPING -> VERIFYING -> RECOVERED ---
        String taskIdA = harness.newObjectIdHex();
        TaskDto taskA = seedWatchdogTaskInTm(taskIdA, agentId, "rec-a-1", 100L, "{\"syncStage\":\"CDC\",\"streamOffset\":\"1\"}");
        AtomicLong clock = new AtomicLong(10_000_000L);

        TapdataTaskScheduler mockSchedA = mock(TapdataTaskScheduler.class);
        when(mockSchedA.getTaskClientMap()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        HeartbeatProgressWatchdog wdA = new HeartbeatProgressWatchdog() {
            @Override
            protected long observationTime() {
                return clock.get();
            }
        };
        ReflectionTestUtils.setField(wdA, "scheduler", mockSchedA);
        ReflectionTestUtils.setField(wdA, "mongo", op);

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> clientA = mock(TaskClient.class);
        when(clientA.getTask()).thenReturn(taskA);

        HeartbeatProgressRegistry.State localA = HeartbeatProgressRegistry.open(taskA);
        assertNotNull(localA);
        try {
            // T0 初始观测
            ReflectionTestUtils.setField(localA, "detector", new HeartbeatWatchdog.Detector(clock.get()));
            invokeWatchdogInspect(wdA, clientA);
            assertEquals("OBSERVING", readHealthState(taskIdA));

            // 模拟 recoverHeartbeatTask 执行 claim(REQUESTED->STOPPING) + allowRestart(STOPPING->VERIFYING) 并推进位点
            when(mockSchedA.recoverHeartbeatTask(eq(clientA), any(BooleanSupplier.class), any(BooleanSupplier.class)))
                    .thenAnswer(inv -> {
                        BooleanSupplier claim = inv.getArgument(1);
                        BooleanSupplier allowRestart = inv.getArgument(2);
                        assertTrue(claim.getAsBoolean(), "必须通过 CAS 将 REQUESTED 推进为 STOPPING");
                        assertEquals("STOPPING", readRecoveryState(taskIdA));
                        assertTrue(allowRestart.getAsBoolean(), "必须通过 CAS 将 STOPPING 推进为 VERIFYING");
                        assertEquals("VERIFYING", readRecoveryState(taskIdA));

                        // 新 run 落盘推进后的位点
                        String advancedCp = "{\"syncStage\":\"CDC\",\"streamOffset\":\"2\"}";
                        updateTaskProgressInTm(taskIdA, advancedCp);
                        HeartbeatProgressRegistry.persisted(taskA, Map.of("edge", advancedCp));
                        localA.lastPersistedAt = System.currentTimeMillis() + 10L;
                        return true;
                    });

            // 单调时钟推进超过 graceMs(15s)+timeoutMs(60s)，检出 STALLED 并自动提交恢复工作线程
            clock.addAndGet(80_000L);
            invokeWatchdogInspect(wdA, clientA);

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> "VERIFYING".equals(readRecoveryState(taskIdA)),
                    "看门狗检测到 STALLED 后必须推进至 VERIFYING");

            // 再次扫描检测到新位点且 lastPersistedAt > startedAt → RECOVERED
            clock.addAndGet(1_000L);
            invokeWatchdogInspect(wdA, clientA);
            assertEquals("RECOVERED", readRecoveryState(taskIdA), "位点恢复推进后必须收敛至 RECOVERED");
        } finally {
            wdA.close();
            HeartbeatProgressRegistry.close(taskA, localA);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskIdA);
        }

        // --- 场景 B：VERIFYING 无主快败（recoverHeartbeatTask 返回 false 且 taskClientMap 无归属 → 立即置 FAILED）---
        String taskIdB = harness.newObjectIdHex();
        TaskDto taskB = seedWatchdogTaskInTm(taskIdB, agentId, "rec-b-1", 200L, "{\"syncStage\":\"CDC\",\"streamOffset\":\"10\"}");
        TapdataTaskScheduler mockSchedB = mock(TapdataTaskScheduler.class);
        when(mockSchedB.getTaskClientMap()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        HeartbeatProgressWatchdog wdB = new HeartbeatProgressWatchdog();
        ReflectionTestUtils.setField(wdB, "scheduler", mockSchedB);
        ReflectionTestUtils.setField(wdB, "mongo", op);

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> clientB = mock(TaskClient.class);
        when(clientB.getTask()).thenReturn(taskB);
        HeartbeatProgressRegistry.State localB = HeartbeatProgressRegistry.open(taskB);
        try {
            String cp10 = "{\"syncStage\":\"CDC\",\"streamOffset\":\"10\"}";
            String fp10 = HeartbeatWatchdog.fingerprint(cp10);
            Map<String, Object> reqB = HeartbeatWatchdog.request(taskB, Map.of("edge", fp10), "ENGINE", System.currentTimeMillis());
            updateTaskRecoveryInTm(taskIdB, reqB);
            when(mockSchedB.recoverHeartbeatTask(eq(clientB), any(BooleanSupplier.class), any(BooleanSupplier.class)))
                    .thenAnswer(inv -> {
                        assertTrue(((BooleanSupplier) inv.getArgument(1)).getAsBoolean());
                        assertTrue(((BooleanSupplier) inv.getArgument(2)).getAsBoolean());
                        // 模拟 startTask 未附着 client 返回 false
                        return false;
                    });

            invokeWatchdogRecover(wdB, clientB, taskB, reqB, localB);
            assertEquals("FAILED", readRecoveryState(taskIdB),
                    "VERIFYING 状态无主时 failFastIfVerifyingWithoutOwner 必须立即快败为 FAILED");
        } finally {
            wdB.close();
            HeartbeatProgressRegistry.close(taskB, localB);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskIdB);
        }

        // --- 场景 C：1 小时内已有 3 次恢复记录 → 第 4 次直接进 CIRCUIT_OPEN 熔断 ---
        String taskIdC = harness.newObjectIdHex();
        TaskDto taskC = seedWatchdogTaskInTm(taskIdC, agentId, "rec-c-1", 300L, "{\"syncStage\":\"CDC\",\"streamOffset\":\"20\"}");
        TapdataTaskScheduler mockSchedC = mock(TapdataTaskScheduler.class);
        when(mockSchedC.getTaskClientMap()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        HeartbeatProgressWatchdog wdC = new HeartbeatProgressWatchdog();
        ReflectionTestUtils.setField(wdC, "scheduler", mockSchedC);
        ReflectionTestUtils.setField(wdC, "mongo", op);

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> clientC = mock(TaskClient.class);
        when(clientC.getTask()).thenReturn(taskC);
        HeartbeatProgressRegistry.State localC = HeartbeatProgressRegistry.open(taskC);
        try {
            long now = System.currentTimeMillis();
            Map<String, Object> reqC = new LinkedHashMap<>();
            reqC.put("id", "req-circuit-3");
            reqC.put("state", "REQUESTED");
            reqC.put("requestedAt", now);
            reqC.put("origin", "ENGINE");
            reqC.put("fingerprints", Map.of("edge", "fp20"));
            reqC.put("attempts", List.of(now - 600_000L, now - 300_000L, now - 60_000L));
            updateTaskRecoveryInTm(taskIdC, reqC);

            invokeWatchdogRecover(wdC, clientC, taskC, reqC, localC);
            assertEquals("CIRCUIT_OPEN", readRecoveryState(taskIdC),
                    "1 小时内已达 3 次恢复预算时必须熔断转 CIRCUIT_OPEN");
            org.mockito.Mockito.verify(mockSchedC, never()).recoverHeartbeatTask(any(), any(), any());
        } finally {
            wdC.close();
            HeartbeatProgressRegistry.close(taskC, localC);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskIdC);
        }
    }

    @Test
    @DisplayName("ENG-16.6-03 WorkerHeatBeatReports#report(true) 退出字段完整性与 DAAS vs 非 DAAS 退出分流")
    void eng16_6_03_workerHeatBeatReportsExitFieldsIntegrityAndNonDaasDoesNotExit() throws Exception {
        ConnectorManager connectorManager = harness.runtime().getBean(ConnectorManager.class);
        ConfigurationCenter configCenter = harness.runtime().getBean(ConfigurationCenter.class);
        ClientMongoOperator op = harness.runtime().getBean(ClientMongoOperator.class);

        configCenter.putConfig("version", "4.8.0-it");
        configCenter.putConfig("gitCommitId", "abc1234it");

        WorkerHeatBeatReports reports = new WorkerHeatBeatReports();
        reports.init(connectorManager, configCenter, op);

        // 1. DAAS 模式：写入完整退出字段并调用 ConnectorManager.exit(instanceNo)
        int beforeDaas = harness.tm().find("Workers/health").size();
        Stage6AWorkerExitHook.runAndVerifyExitCalled(
                harness.runtime().getInstanceNo(), () -> reports.report(true));
        List<Map<String, Object>> afterDaasList = harness.tm().find("Workers/health");
        assertTrue(afterDaasList.size() > beforeDaas);
        Map<String, Object> doc = afterDaasList.get(afterDaasList.size() - 1);
        assertEquals(1, ((Number) doc.get("ping_time")).intValue());
        assertEquals(harness.runtime().getInstanceNo(), doc.get("process_id"));
        assertNotNull(doc.get("singletonLock"), "退出心跳必须含 singletonLock");
        assertNotNull(doc.get("metricValues"), "退出心跳必须含 metricValues");
        assertEquals("4.8.0-it", doc.get("version"));
        assertEquals("abc1234it", doc.get("gitCommitId"));

        // 2. 非 DAAS 模式（AppType.DFS）：仍上报 ping_time=1，但绝不调用 ConnectorManager.exit
        int beforeDfs = harness.tm().find("Workers/health").size();
        Stage6AWorkerExitHook.runAndVerifyExitNotCalled(
                () -> Stage6ALifecycleSupport.withAppType(AppType.DFS, () -> reports.report(true)));
        List<Map<String, Object>> afterDfsList = harness.tm().find("Workers/health");
        assertTrue(afterDfsList.size() > beforeDfs);
        assertEquals(1, ((Number) afterDfsList.get(afterDfsList.size() - 1).get("ping_time")).intValue());
    }

    @Test
    @DisplayName("ENG-16.6-04 ManagementWebsocketHandler 多 URL 轮转、握手超时取消 future 与单 URL Nginx 退避")
    void eng16_6_04_wsMultiUrlRotationHandshakeTimeoutAndSingleUrlNginxBackoff() throws Exception {
        // 1. 构造本地黑洞 TCP 端口（accept 但永不响应 HTTP 101 握手）触发真实 WS_HANDSHAKE_TIMEOUT_MS 超时
        List<Socket> acceptedSockets = new ArrayList<>();
        try (ServerSocket blackhole = new ServerSocket(0)) {
            int blackholePort = blackhole.getLocalPort();
            Thread acceptor = new Thread(() -> {
                try {
                    Socket s = blackhole.accept();
                    acceptedSockets.add(s);
                } catch (Exception ignored) {
                }
            }, "it-ws-blackhole-acceptor");
            acceptor.setDaemon(true);
            acceptor.start();

            ManagementWebsocketHandler isolatedHandler = new ManagementWebsocketHandler();
            ConfigurationCenter cfg = new ConfigurationCenter();
            cfg.putConfig(ConfigurationCenter.TOKEN, "tok-ws");
            ReflectionTestUtils.setField(isolatedHandler, "configCenter", cfg);
            ReflectionTestUtils.setField(isolatedHandler, "agentId", "agent-rot-test");

            String blackholeUrl = "http://127.0.0.1:" + blackholePort + "/api/";
            String healthyUrl = harness.tm().getBaseUrl();

            // A. 验证多 URL 按 lastSuccessfulUrlIndex 起始轮转 + 黑洞 URL 握手超 HANDSHAKE_TIMEOUT_MS(5s) 取消 future 后切至健康 MockTM
            List<String> urls = List.of("http://127.0.0.1:1/api/", blackholeUrl, healthyUrl);
            ReflectionTestUtils.setField(isolatedHandler, "baseURLs", urls);
            AtomicInteger lastIdx = (AtomicInteger) ReflectionTestUtils.getField(
                    ManagementWebsocketHandler.class, "lastSuccessfulUrlIndex");
            assertNotNull(lastIdx);
            int savedIdx = lastIdx.get();
            Object sessionOption = ReflectionTestUtils.getField(isolatedHandler, "session");
            assertNotNull(sessionOption);

            java.util.concurrent.CompletableFuture<WebSocketSession> hungFuture = new java.util.concurrent.CompletableFuture<>();
            org.springframework.web.socket.client.WebSocketClient realWsClient =
                    new org.springframework.web.socket.client.standard.StandardWebSocketClient();
            org.springframework.web.socket.client.WebSocketClient routingClient =
                    mock(org.springframework.web.socket.client.WebSocketClient.class);
            when(routingClient.execute(any(org.springframework.web.socket.WebSocketHandler.class),
                    any(org.springframework.web.socket.WebSocketHttpHeaders.class), any(java.net.URI.class)))
                    .thenAnswer(inv -> {
                        java.net.URI uri = inv.getArgument(2);
                        if (uri.getPort() == blackholePort) {
                            return hungFuture;
                        }
                        return realWsClient.execute(inv.getArgument(0), inv.getArgument(1), uri);
                    });

            try (LogCapture logs = LogCapture.start(ManagementWebsocketHandler.class);
                 MockedStatic<ManagementWebsocketHandler> wsStatic = mockStatic(
                         ManagementWebsocketHandler.class, org.mockito.Answers.CALLS_REAL_METHODS)) {
                wsStatic.when(ManagementWebsocketHandler::createWebSocketClient).thenReturn(routingClient);
                lastIdx.set(1); // 从索引 1（黑洞端口）开始轮转 → 超 5s 取消 hungFuture → 切到索引 2（健康 MockTM）成功建连
                ReflectionTestUtils.invokeMethod(sessionOption, "connect");

                assertTrue(hungFuture.isCancelled(), "单 URL 握手超 WS_HANDSHAKE_TIMEOUT_MS 必须取消 listenableFuture");
                assertTrue(Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(sessionOption, "isOpen")),
                        "黑洞 URL 握手超时后必须按序切换至下一健康 URL 并成功建连");
                assertEquals(2, lastIdx.get(), "成功建连后必须更新 lastSuccessfulUrlIndex=2");
                assertTrue(logs.contains("WARN", "timed out after") && logs.contains("WARN", "will try next URL"),
                        "握手超时必须取消 future 并打印 timed out after ... will try next URL");
            } finally {
                ReflectionTestUtils.invokeMethod(sessionOption, "release");
                lastIdx.set(savedIdx);
            }

            // B. 验证单 URL 失败且未超 RECONNECT_TOTAL_BUDGET_MS 时等待 WS_NGINX_FAIL_TIMEOUT_MS (默认 1500ms)
            int closedPort;
            try (ServerSocket ss = new ServerSocket(0)) {
                closedPort = ss.getLocalPort();
            }
            ReflectionTestUtils.setField(isolatedHandler, "baseURLs",
                    List.of("http://127.0.0.1:" + closedPort + "/api/"));
            long beginNs = System.nanoTime();
            RuntimeException connFail = assertThrows(RuntimeException.class,
                    () -> ReflectionTestUtils.invokeMethod(sessionOption, "connect"));
            long elapsedMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - beginNs);
            assertTrue(connFail.getMessage().contains("can not connect any of TM URLs"));
            assertTrue(elapsedMs >= 1_200L,
                    "单 URL 失败后必须等待 WS_NGINX_FAIL_TIMEOUT_MS(~1500ms) 退避，实际耗时=" + elapsedMs + "ms");
        } finally {
            for (Socket s : acceptedSockets) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-16.6-05 HeartbeatProgressWatchdog#blockCurrentRecovery 状态分流与 scan() Error/异常隔离")
    void eng16_6_05_blockCurrentRecoveryStateSplitAndScanErrorIsolation() {
        ClientMongoOperator op = harness.runtime().getBean(ClientMongoOperator.class);
        String agentId = harness.runtime().getInstanceNo();

        // 1. blockCurrentRecovery 分流：STOPPING / VERIFYING 转 BLOCKED；REQUESTED 保持 REQUESTED 供下轮重试
        for (String initialState : List.of("REQUESTED", "STOPPING", "VERIFYING")) {
            String tid = harness.newObjectIdHex();
            TaskDto task = seedWatchdogTaskInTm(tid, agentId, "rec-blk-" + initialState, 400L,
                    "{\"syncStage\":\"CDC\",\"streamOffset\":\"1\"}");
            Map<String, Object> req = new LinkedHashMap<>();
            req.put("id", "req-" + initialState);
            req.put("state", initialState);
            req.put("requestedAt", System.currentTimeMillis());
            updateTaskRecoveryInTm(tid, req);

            HeartbeatProgressWatchdog wd = new HeartbeatProgressWatchdog();
            ReflectionTestUtils.setField(wd, "mongo", op);
            try {
                Boolean blocked = ReflectionTestUtils.invokeMethod(
                        wd, "blockCurrentRecovery", task, req, System.currentTimeMillis());
                if ("REQUESTED".equals(initialState)) {
                    assertFalse(Boolean.TRUE.equals(blocked), "REQUESTED 尚未停机，blockCurrentRecovery 必须返回 false");
                    assertEquals("REQUESTED", readRecoveryState(tid), "REQUESTED 必须保留供下轮扫描重试");
                } else {
                    assertTrue(Boolean.TRUE.equals(blocked), initialState + " 异常时必须转 BLOCKED");
                    assertEquals("BLOCKED", readRecoveryState(tid), initialState + " 必须转为 BLOCKED 防旧写者残留");
                }
            } finally {
                wd.close();
                harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, tid);
            }
        }

        // 2. scan() 异常隔离：首任务抛 Error（AssertionError）被捕获打 warn，第二个正常任务继续扫描更新 heartbeatHealth
        String badId = harness.newObjectIdHex();
        String goodId = harness.newObjectIdHex();
        TaskDto goodTask = seedWatchdogTaskInTm(goodId, agentId, "rec-good", 500L,
                "{\"syncStage\":\"CDC\",\"streamOffset\":\"50\"}");

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> badClient = mock(TaskClient.class);
        when(badClient.getTask()).thenThrow(new AssertionError("simulated_fatal_error_in_scan"));
        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> goodClient = mock(TaskClient.class);
        when(goodClient.getTask()).thenReturn(goodTask);

        Map<String, TaskClient<TaskDto>> orderedClients = new LinkedHashMap<>();
        orderedClients.put(badId, badClient);
        orderedClients.put(goodId, goodClient);

        TapdataTaskScheduler mockSched = mock(TapdataTaskScheduler.class);
        when(mockSched.getTaskClientMap()).thenReturn(orderedClients);
        HeartbeatProgressWatchdog wdScan = new HeartbeatProgressWatchdog();
        ReflectionTestUtils.setField(wdScan, "scheduler", mockSched);
        ReflectionTestUtils.setField(wdScan, "mongo", op);

        HeartbeatProgressRegistry.State goodLocal = HeartbeatProgressRegistry.open(goodTask);
        try (LogCapture logs = LogCapture.start(HeartbeatProgressWatchdog.class)) {
            ReflectionTestUtils.invokeMethod(wdScan, "scan");

            assertTrue(logs.contains("WARN", "Heartbeat watchdog scan failed"),
                    "scan() 必须捕获 Error 并打 warn 不外泄终止 ScheduledExecutorService");
            assertEquals("OBSERVING", readHealthState(goodId),
                    "首任务抛 Error 后第二个正常任务仍必须继续完成扫描并上报 heartbeatHealth=OBSERVING");
        } finally {
            wdScan.close();
            HeartbeatProgressRegistry.close(goodTask, goodLocal);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, goodId);
        }
    }

    private static boolean isScheduleActive(Map<String, ScheduledFuture<?>> map, String key) {
        ScheduledFuture<?> future = map.get(key);
        return future != null && !future.isCancelled() && !future.isDone();
    }

    private TaskDto seedWatchdogTaskInTm(String taskId, String agentId, String recordId, long lastStartDate, String cpJson) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-wd-" + taskId.substring(16));
        task.setStatus(TaskDto.STATUS_RUNNING);
        task.setAgentId(agentId);
        task.setTaskRecordId(recordId);
        task.setLastStartDate(lastStartDate);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put(HeartbeatWatchdog.CONFIG, new LinkedHashMap<>(Map.of(
                "enabled", true, "units", List.of("edge"), "timeoutMs", 60_000L, "graceMs", 15_000L)));
        attrs.put("syncProgress", new LinkedHashMap<>(Map.of("edge", cpJson)));
        task.setAttrs(attrs);

        Map<String, Object> doc = harness.runtime().toMap(task);
        doc.put("_id", taskId);
        doc.put("status", TaskDto.STATUS_RUNNING);
        doc.put("agentId", agentId);
        doc.put("taskRecordId", recordId);
        doc.put("lastStartDate", lastStartDate);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);
        return task;
    }

    @SuppressWarnings("unchecked")
    private void updateTaskProgressInTm(String taskId, String cpJson) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        Map<String, Object> attrs = new LinkedHashMap<>((Map<String, Object>) doc.get("attrs"));
        attrs.put("syncProgress", new LinkedHashMap<>(Map.of("edge", cpJson)));
        doc.put("attrs", attrs);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);
    }

    @SuppressWarnings("unchecked")
    private void updateTaskRecoveryInTm(String taskId, Map<String, Object> recovery) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        Map<String, Object> attrs = new LinkedHashMap<>((Map<String, Object>) doc.get("attrs"));
        attrs.put(HeartbeatWatchdog.RECOVERY, new LinkedHashMap<>(recovery));
        doc.put("attrs", attrs);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);
    }

    @SuppressWarnings("unchecked")
    private String readHealthState(String taskId) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        if (doc == null || !(doc.get("attrs") instanceof Map<?, ?> attrs)) {
            return null;
        }
        Object h = attrs.get(HeartbeatWatchdog.HEALTH);
        return h instanceof Map<?, ?> hm ? String.valueOf(hm.get("state")) : null;
    }

    @SuppressWarnings("unchecked")
    private String readRecoveryState(String taskId) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        if (doc == null || !(doc.get("attrs") instanceof Map<?, ?> attrs)) {
            return null;
        }
        Object r = attrs.get(HeartbeatWatchdog.RECOVERY);
        return r instanceof Map<?, ?> rm ? String.valueOf(rm.get("state")) : null;
    }

    private static void invokeWatchdogInspect(HeartbeatProgressWatchdog wd, TaskClient<TaskDto> client) {
        ReflectionTestUtils.invokeMethod(wd, "inspect", client);
    }

    private static void invokeWatchdogRecover(
            HeartbeatProgressWatchdog wd,
            TaskClient<TaskDto> client,
            TaskDto task,
            Map<String, Object> req,
            HeartbeatProgressRegistry.State local) {
        ReflectionTestUtils.invokeMethod(wd, "recover", client, task, req, local);
    }
}
