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
import io.tapdata.engine.it.mock.MockTM;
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
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.utils.AppType;
import io.tapdata.websocket.DebounceUtil;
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
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.WebSocketClient;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;

import java.net.ServerSocket;
import java.net.URI;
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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * ENG-16.6 引擎心跳优雅退出 {@code ping_time=1} 摘除与非 DAAS 不误退出、{@link ManagementWebsocketHandler}
 * 断连切 HTTP 轮询 / 多 URL 轮转 / 握手超时 / Nginx 退避 / 重连对账，以及
 * {@link HeartbeatProgressWatchdog} 状态机（{@code REQUESTED -> STOPPING -> VERIFYING -> RECOVERED / FAILED / CIRCUIT_OPEN}）、
 * {@code blockCurrentRecovery} 异常路径分流与 {@code scan()} 异常隔离（MongoDB 副本集真库）。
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

    private static final String DEBOUNCE_STOP_ON_DISCONNECT = "StopTaskSchedulerOnWSDisconnect";
    private static final String DEBOUNCE_START_ON_CONNECTED = "StartTaskSchedulerOnWSConnected";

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
    @DisplayName("ENG-14-05 ManagementWebsocketHandler 启动轮询、两次丢 Pong/CAS 去重/30s 预算、断连 2s 切轮询、重连对账与 6A-06 回归")
    void eng14_05_wsFallbackPollingDisconnectCasReconnectAndReconcileAssignedTasks() throws Exception {
        ManagementWebsocketHandler wsHandler = harness.runtime().getBean(ManagementWebsocketHandler.class);
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        @SuppressWarnings("unchecked")
        Map<String, ScheduledFuture<?>> scheduleMap =
                (Map<String, ScheduledFuture<?>>) ReflectionTestUtils.getField(scheduler, "scheduledFutureMap");
        AtomicBoolean reconnectInFlight =
                (AtomicBoolean) ReflectionTestUtils.getField(wsHandler, "reconnectInFlight");
        assertNotNull(scheduleMap);
        assertNotNull(reconnectInFlight);

        // 首次修改轮询前保存原始状态并立即进入 try/finally 保护窗口（B15）
        boolean origStartActive = isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
        boolean origStopActive = isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
        String reconcileTaskId = harness.newObjectIdHex();
        harness.trackTask(reconcileTaskId);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        // 拆分为 3 个独立 CleanupScope 动作（逆序执行：先停任务与等在飞重连，再取消两个静态防抖键，最后按原值恢复轮询状态），
        // 避免等待在飞重连异常跳过后两项全局状态恢复（B15）。
        cleanup.register(() -> {
            if (origStartActive) {
                scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            } else {
                scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            }
            if (origStopActive) {
                scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
            } else {
                scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
            }
        });
        cleanup.register(() -> {
            DebounceUtil.cancel(DEBOUNCE_STOP_ON_DISCONNECT, true);
            DebounceUtil.cancel(DEBOUNCE_START_ON_CONNECTED, true);
        });
        cleanup.register(() -> ItAwait.awaitUntil(Duration.ofSeconds(35), Duration.ofMillis(100),
                () -> !reconnectInFlight.get(),
                "清理退出前应等待 WS 异步重连任务结束（覆盖 30s 重连预算）"));
        cleanup.register(() -> harness.stopIfRunning(reconcileTaskId));

        try {
            // 1. 核验关键契约阈值：连续 2 次丢 Pong (MAX_PING_FAIL_TIME=2) 与 30s 重连预算 (RECONNECT_TOTAL_BUDGET_MS=30000)
            Number maxPingFail = (Number) ReflectionTestUtils.getField(ManagementWebsocketHandler.class, "MAX_PING_FAIL_TIME");
            Number budgetMs = (Number) ReflectionTestUtils.getField(ManagementWebsocketHandler.class, "RECONNECT_TOTAL_BUDGET_MS");
            assertEquals(2, maxPingFail.intValue(), "连续丢 Pong 触发异步重连阈值必须为 2");
            assertEquals(30_000L, budgetMs.longValue(), "重连总预算 RECONNECT_TOTAL_BUDGET_MS 必须为 30000ms");

            // 验证隔离 handler 的 CAS reconnectInFlight 去重：并发 3 次 triggerReconnect() 在飞请求严格只执行 1 次
            verifyIsolatedCasReconnectDeduplication();

            // 2. 启动期即开轮询：验证 startHttpFallbackBeforeWsReady 启动 start/stop 双路轮询
            ApplicationReadyEvent readyEvent = mock(ApplicationReadyEvent.class);
            when(readyEvent.getApplicationContext()).thenReturn(harness.runtime().getContext());
            wsHandler.startHttpFallbackBeforeWsReady(readyEvent);
            assertTrue(isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME),
                    "启动期应开启 HTTP startTask 轮询兜底");
            assertTrue(isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME),
                    "启动期应开启 HTTP stopTask 轮询兜底");

            // 3. 经 MockTM 真实断开 WS 会话 → 触发真实 afterConnectionClosed -> handleWhenPingFailed 2s 防抖自动开启双路轮询
            scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
            harness.tm().disconnectAllAgents();
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME)
                            && isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME),
                    "WS 真实断连 2s 防抖后必须自动切回 HTTP start/stop 双路轮询");

            // 4. 在再次断连窗口内预置 wait_run 任务，暂停 HTTP startTask 轮询，仅依赖生产 WS 异步重连后的真实
            //    afterConnectionEstablished 回调触发 reconcileAssignedTasksAsync("ws-connected") 自动拉起任务（禁止手动伪造回调，B11）
            EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("ws_reconcile");
            String coll = pair.table();
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "reconciled_by_ws"));
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    reconcileTaskId, "it-eng14-05-ws-reconcile",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

            try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
                // 先等待当前已开启的断连防抖与在飞重连平稳后，停掉 startTask 轮询、断开 WS、预置 wait_run 任务并触发真实重连
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                        () -> harness.tm().getWsConnectedAgentIds().contains(harness.runtime().getInstanceNo())
                                && !reconnectInFlight.get(),
                        "等待首次 WS 重连恢复就绪");
                DebounceUtil.cancel(DEBOUNCE_STOP_ON_DISCONNECT, true);
                scheduler.stopScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);

                // 真实断开并立即预置 wait_run 任务，让生产重连线程自动建连后执行真实 afterConnectionEstablished -> reconcile
                harness.tm().disconnectAllAgents();
                harness.runtime().submitTask(task);
                ReflectionTestUtils.invokeMethod(wsHandler, "triggerReconnect");

                ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                        () -> harness.tm().getWsConnectedAgentIds().contains(harness.runtime().getInstanceNo())
                                && logs.contains("INFO", "Reconcile assigned tasks triggered by: ws-connected"),
                        "生产 WS 异步重连成功后必须经真实 afterConnectionEstablished 自动触发 ws-connected 对账");
                harness.runtime().awaitTaskStatus(reconcileTaskId, 60, TaskDto.STATUS_COMPLETE);
                assertEquals(1L, pair.targetMongo().count(coll), "真实 WS 重连对账必须拉起断连前预置的 wait_run 任务并完成同步");
            }

            // 5. 6A-06 生产缺陷回归（B12 收窄）：等待与健康 Pong 条件全部放在 XFAIL 之外，XFAIL 内只断言最终确定状态！
            //    历史背景备注：EngineRuntime.java:198-206 已明确记录并依赖该持续轮询现象，未来修复 6A-06 时须同步核验底座调度。
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            scheduler.startScheduleTask(TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
            assertTrue(isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME));
            assertTrue(isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME));

            AtomicInteger pingFailTime = (AtomicInteger) ReflectionTestUtils.getField(wsHandler, "pingFailTime");
            assertNotNull(pingFailTime);
            // 触发一次 handleWhenPingSucceed 后等待持续不间断健康 WS 超过 11.5s，且要求期间真实经历至少 2 次连续成功的 WEBSOCKET_HEALTH
            // ping/pong（若期间任意健康中断则重置连续计时与基准计数）
            ReflectionTestUtils.invokeMethod(wsHandler, "handleWhenPingSucceed");
            long[] continuousHealthyStartNs = {System.nanoTime()};
            int[] continuousPingBase = {countWsHealthPings(harness.tm())};
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(250), () -> {
                boolean wsHealthy = harness.tm().getWsConnectedAgentIds().contains(harness.runtime().getInstanceNo())
                        && pingFailTime.get() == 0;
                if (!wsHealthy) {
                    continuousHealthyStartNs[0] = System.nanoTime();
                    continuousPingBase[0] = countWsHealthPings(harness.tm());
                    return false;
                }
                int consecutivePings = countWsHealthPings(harness.tm()) - continuousPingBase[0];
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - continuousHealthyStartNs[0]);
                return consecutivePings >= 2 && elapsedMs >= 11_500L;
            }, "等待健康 WS 持续不间断超过 10s 防抖窗口且真实经历至少 2 次连续成功的 5s Pong");

            // 采集稳定窗口后的确定双路状态，并在 XFAIL 外明确区分双路均活跃、双路均停止与混合态（杜绝单路回归误匹配）
            boolean startActiveAfterStable = isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_START_TASK_NAME);
            boolean stopActiveAfterStable = isScheduleActive(scheduleMap, TapdataTaskScheduler.SCHEDULE_STOP_TASK_NAME);
            boolean bothStillActive = startActiveAfterStable && stopActiveAfterStable;
            boolean bothStopped = !startActiveAfterStable && !stopActiveAfterStable;
            assertTrue(bothStillActive || bothStopped,
                    "WS 持续健康超过 10s 后 start/stop 双路轮询出现异常混合态（非已知双路均未停缺陷亦非双路均停修复态）：startActive="
                            + startActiveAfterStable + ", stopActive=" + stopActiveAfterStable);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#216/ENG-DEF-TBD-6A-06",
                    "ManagementWebsocketHandler 将 PING_INTERVAL 缩至 5s 后，handleWhenPingSucceed() 的 10s DebounceUtil 每次 pong 均被取消重置，导致 WS 稳定后 HTTP start/stop 轮询永不停止（注：EngineRuntime.java:198-206 历史依赖该持续轮询，修复须同步验证底座调度）",
                    "HTTP polling must stop after 10s of stable WS",
                    () -> assertAll("HTTP polling must stop after 10s of stable WS",
                            () -> assertFalse(startActiveAfterStable, "WS 稳定超过 10s 后 startTask HTTP 轮询必须停止"),
                            () -> assertFalse(stopActiveAfterStable, "WS 稳定超过 10s 后 stopTask HTTP 轮询必须停止")));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    /** 独立验证 ManagementWebsocketHandler#triggerReconnect 的 CAS reconnectInFlight 去重与并发在飞计数严格为 1。 */
    private void verifyIsolatedCasReconnectDeduplication() throws Exception {
        CountDownLatch inFlightStarted = new CountDownLatch(1);
        CountDownLatch releaseInFlight = new CountDownLatch(1);
        AtomicInteger executeCalls = new AtomicInteger(0);
        // 覆写 protected connect(String) 跨 reconnectExecutor 子线程生效（避免 ThreadLocal MockedStatic 在子线程失效）
        ManagementWebsocketHandler isolated = new ManagementWebsocketHandler() {
            @Override
            public void afterConnectionEstablished(WebSocketSession session) {
                // 隔离实例不触发共享调度器 reconcile
            }

            @Override
            protected void connect(String baseURL) {
                executeCalls.incrementAndGet();
                inFlightStarted.countDown();
                try {
                    releaseInFlight.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new RuntimeException("controlled-cas-test-exit");
            }
        };
        ExecutorService reconnectExec = Executors.newSingleThreadExecutor(r -> new Thread(r, "it-ws-cas-dedup"));
        try {
            ConfigurationCenter cfg = new ConfigurationCenter();
            cfg.putConfig(ConfigurationCenter.TOKEN, "tok-cas");
            ReflectionTestUtils.setField(isolated, "configCenter", cfg);
            ReflectionTestUtils.setField(isolated, "agentId", "agent-cas-dedup");
            ReflectionTestUtils.setField(isolated, "baseURLs", List.of(harness.tm().getBaseUrl()));
            ReflectionTestUtils.setField(isolated, "reconnectExecutor", reconnectExec);

            // 第 1 次触发进入在飞重连，等待子线程进入 connect() 后再并发调用 2 次 triggerReconnect()
            ReflectionTestUtils.invokeMethod(isolated, "triggerReconnect");
            assertTrue(inFlightStarted.await(5, TimeUnit.SECONDS), "首次 triggerReconnect 应启动在飞重连");
            AtomicBoolean inFlightFlag = (AtomicBoolean) ReflectionTestUtils.getField(isolated, "reconnectInFlight");
            assertTrue(inFlightFlag.get(), "重连进行中 reconnectInFlight 必须为 true");

            ReflectionTestUtils.invokeMethod(isolated, "triggerReconnect");
            ReflectionTestUtils.invokeMethod(isolated, "triggerReconnect");
            assertEquals(1, executeCalls.get(), "CAS reconnectInFlight 去重期间并发重复调用绝不得增加在飞重连次数");

            releaseInFlight.countDown();
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> !inFlightFlag.get(),
                    "在飞重连结束后 finally 必须复位 reconnectInFlight=false");
            assertEquals(1, executeCalls.get(), "全程 3 次触发严格仅产生 1 次实际在飞重连请求");
        } finally {
            releaseInFlight.countDown();
            reconnectExec.shutdownNow();
            reconnectExec.awaitTermination(5, TimeUnit.SECONDS);
            Object sessionOption = ReflectionTestUtils.getField(isolated, "session");
            if (sessionOption != null) {
                ReflectionTestUtils.invokeMethod(sessionOption, "release");
            }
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
            ReflectionTestUtils.setField(localA, "detector", new HeartbeatWatchdog.Detector(clock.get()));
            invokeWatchdogInspect(wdA, clientA);
            assertEquals("OBSERVING", readHealthState(taskIdA));

            when(mockSchedA.recoverHeartbeatTask(eq(clientA), any(BooleanSupplier.class), any(BooleanSupplier.class)))
                    .thenAnswer(inv -> {
                        BooleanSupplier claim = inv.getArgument(1);
                        BooleanSupplier allowRestart = inv.getArgument(2);
                        assertTrue(claim.getAsBoolean(), "必须通过 CAS 将 REQUESTED 推进为 STOPPING");
                        assertEquals("STOPPING", readRecoveryState(taskIdA));
                        assertTrue(allowRestart.getAsBoolean(), "必须通过 CAS 将 STOPPING 推进为 VERIFYING");
                        assertEquals("VERIFYING", readRecoveryState(taskIdA));

                        String advancedCp = "{\"syncStage\":\"CDC\",\"streamOffset\":\"2\"}";
                        updateTaskProgressInTm(taskIdA, advancedCp);
                        HeartbeatProgressRegistry.persisted(taskA, Map.of("edge", advancedCp));
                        localA.lastPersistedAt = System.currentTimeMillis() + 10L;
                        return true;
                    });

            clock.addAndGet(80_000L);
            invokeWatchdogInspect(wdA, clientA);

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> "VERIFYING".equals(readRecoveryState(taskIdA)),
                    "看门狗检测到 STALLED 后必须推进至 VERIFYING");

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

        // --- 场景 C（B11 真实预算边界契约）：从 2 次历史尝试驱动第 3 次合法恢复尝试，待第 3 次失败用尽 MAX_ATTEMPTS=3 后
        //    下一轮卡死不再生成 REQUESTED 而直接转 CIRCUIT_OPEN 熔断（与 HeartbeatWatchdog.java:L119-124,L157-175 生产契约完全一致）---
        String taskIdC = harness.newObjectIdHex();
        String cp20 = "{\"syncStage\":\"CDC\",\"streamOffset\":\"20\"}";
        TaskDto taskC = seedWatchdogTaskInTm(taskIdC, agentId, "rec-c-1", 300L, cp20);
        AtomicLong clockC = new AtomicLong(20_000_000L);
        TapdataTaskScheduler mockSchedC = mock(TapdataTaskScheduler.class);
        when(mockSchedC.getTaskClientMap()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        HeartbeatProgressWatchdog wdC = new HeartbeatProgressWatchdog() {
            @Override
            protected long observationTime() {
                return clockC.get();
            }
        };
        ReflectionTestUtils.setField(wdC, "scheduler", mockSchedC);
        ReflectionTestUtils.setField(wdC, "mongo", op);

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> clientC = mock(TaskClient.class);
        when(clientC.getTask()).thenReturn(taskC);
        HeartbeatProgressRegistry.State localC = HeartbeatProgressRegistry.open(taskC);
        try {
            long now = System.currentTimeMillis();
            // 1. 预置 2 次 1 小时内失败记录（< MAX_ATTEMPTS=3）：允许驱动第 3 次恢复尝试
            Map<String, Object> prevTwoAttempts = new LinkedHashMap<>();
            prevTwoAttempts.put("id", "req-prev-2");
            prevTwoAttempts.put("state", "FAILED");
            prevTwoAttempts.put("updatedAt", now - 10_000L);
            prevTwoAttempts.put("attempts", List.of(now - 600_000L, now - 300_000L));
            updateTaskRecoveryInTm(taskIdC, prevTwoAttempts);

            AtomicInteger recoverInvocations = new AtomicInteger(0);
            when(mockSchedC.recoverHeartbeatTask(eq(clientC), any(BooleanSupplier.class), any(BooleanSupplier.class)))
                    .thenAnswer(inv -> {
                        recoverInvocations.incrementAndGet();
                        assertTrue(((BooleanSupplier) inv.getArgument(1)).getAsBoolean(), "第 3 次尝试应成功认领进入 STOPPING");
                        assertTrue(((BooleanSupplier) inv.getArgument(2)).getAsBoolean(), "第 3 次尝试应进入 VERIFYING");
                        return false; // 无主快败，记入第 3 次失败尝试
                    });

            ReflectionTestUtils.setField(localC, "detector", new HeartbeatWatchdog.Detector(clockC.get()));
            invokeWatchdogInspect(wdC, clientC); // T0 观测基线
            clockC.addAndGet(80_000L);
            invokeWatchdogInspect(wdC, clientC); // 检出 STALLED → 驱动第 3 次尝试

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> recoverInvocations.get() == 1 && "FAILED".equals(readRecoveryState(taskIdC)),
                    "2 次历史尝试后第 3 次卡死必须允许执行第 3 次恢复尝试并快败记入第 3 次预算");

            // 确认此时 attempts 恰好达到 3 次预算上限
            Map<String, Object> afterThird = readRecoveryMap(taskIdC);
            assertEquals(HeartbeatWatchdog.MAX_ATTEMPTS, HeartbeatWatchdog.recentAttempts(afterThird, System.currentTimeMillis()).size(),
                    "第 3 次恢复失败后 1 小时内尝试计数必须达到 MAX_ATTEMPTS=3");

            // 2. 第 3 次用尽预算后再次卡死：HeartbeatWatchdog.request() 返回 null，看门狗直接转 CIRCUIT_OPEN 且不再调用 recoverHeartbeatTask
            clockC.addAndGet(80_000L);
            invokeWatchdogInspect(wdC, clientC);
            assertEquals("CIRCUIT_OPEN", readRecoveryState(taskIdC),
                    "1 小时内 3 次恢复预算耗尽后，下一轮卡死必须直接进入 CIRCUIT_OPEN 熔断");
            assertEquals(1, recoverInvocations.get(), "CIRCUIT_OPEN 熔断后绝不得再触发第 4 次 recoverHeartbeatTask");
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

        // 保存共享 ConfigurationCenter 中的原始 version 与 gitCommitId，finally 精确恢复（B15）
        Object origVersion = configCenter.getConfig("version");
        Object origGitCommitId = configCenter.getConfig("gitCommitId");
        try {
            configCenter.putConfig("version", "4.8.0-it");
            configCenter.putConfig("gitCommitId", "abc1234it");

            WorkerHeatBeatReports reports = new WorkerHeatBeatReports();
            reports.init(connectorManager, configCenter, op);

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

            int beforeDfs = harness.tm().find("Workers/health").size();
            Stage6AWorkerExitHook.runAndVerifyExitNotCalled(
                    () -> Stage6ALifecycleSupport.withAppType(AppType.DFS, () -> reports.report(true)));
            List<Map<String, Object>> afterDfsList = harness.tm().find("Workers/health");
            assertTrue(afterDfsList.size() > beforeDfs);
            assertEquals(1, ((Number) afterDfsList.get(afterDfsList.size() - 1).get("ping_time")).intValue());
        } finally {
            configCenter.putConfig("version", origVersion);
            configCenter.putConfig("gitCommitId", origGitCommitId);
        }
    }

    @Test
    @DisplayName("ENG-16.6-04 ManagementWebsocketHandler 多 URL 轮转、握手超时取消 future 与单 URL Nginx 退避")
    void eng16_6_04_wsMultiUrlRotationHandshakeTimeoutAndSingleUrlNginxBackoff() throws Exception {
        // 隔离 WS 回调（覆写 afterConnectionEstablished 避免独立测试 Agent 污染共享 TapdataTaskScheduler，B15），
        // 且移除冗余的黑洞 TCP socket acceptor 线程（routingClient 对超时端口直接返回 hungFuture）
        ManagementWebsocketHandler isolatedHandler = new ManagementWebsocketHandler() {
            @Override
            public void afterConnectionEstablished(WebSocketSession session) {
                // 隔离测试 Agent，禁止触发共享调度器 reconcile
            }
        };
        ConfigurationCenter cfg = new ConfigurationCenter();
        cfg.putConfig(ConfigurationCenter.TOKEN, "tok-ws");
        ReflectionTestUtils.setField(isolatedHandler, "configCenter", cfg);
        ReflectionTestUtils.setField(isolatedHandler, "agentId", "agent-rot-test");

        int timeoutPort = 19999;
        String unreachableUrl0 = "http://127.0.0.1:1/api/";
        String timeoutUrl1 = "http://127.0.0.1:" + timeoutPort + "/api/";
        String healthyUrl2 = harness.tm().getBaseUrl();

        List<String> urls = List.of(unreachableUrl0, timeoutUrl1, healthyUrl2);
        ReflectionTestUtils.setField(isolatedHandler, "baseURLs", urls);
        AtomicInteger lastIdx = (AtomicInteger) ReflectionTestUtils.getField(
                ManagementWebsocketHandler.class, "lastSuccessfulUrlIndex");
        assertNotNull(lastIdx);
        int savedIdx = lastIdx.get();
        Object sessionOption = ReflectionTestUtils.getField(isolatedHandler, "session");
        assertNotNull(sessionOption);

        CompletableFuture<WebSocketSession> hungFuture = new CompletableFuture<>();
        WebSocketClient realWsClient = new StandardWebSocketClient();
        WebSocketClient routingClient = mock(WebSocketClient.class);
        List<Integer> attemptedPorts = Collections.synchronizedList(new ArrayList<>());
        int healthyPort = URI.create(healthyUrl2).getPort();

        when(routingClient.execute(any(WebSocketHandler.class), any(WebSocketHttpHeaders.class), any(URI.class)))
                .thenAnswer(inv -> {
                    URI uri = inv.getArgument(2);
                    attemptedPorts.add(uri.getPort());
                    if (uri.getPort() == timeoutPort) {
                        return hungFuture;
                    }
                    return realWsClient.execute(inv.getArgument(0), inv.getArgument(1), uri);
                });

        try (LogCapture logs = LogCapture.start(ManagementWebsocketHandler.class);
             MockedStatic<ManagementWebsocketHandler> wsStatic = mockStatic(
                     ManagementWebsocketHandler.class, org.mockito.Answers.CALLS_REAL_METHODS)) {
            wsStatic.when(ManagementWebsocketHandler::createWebSocketClient).thenReturn(routingClient);
            lastIdx.set(1); // 锁定起始索引为 1（timeoutPort），验证精确轮转顺序 [timeoutPort -> healthyPort]
            ReflectionTestUtils.invokeMethod(sessionOption, "connect");

            assertEquals(List.of(timeoutPort, healthyPort), attemptedPorts,
                    "必须严格从 lastSuccessfulUrlIndex=1 启动并按序轮转至索引 2，实际尝试端口顺序=" + attemptedPorts);
            assertTrue(hungFuture.isCancelled(), "单 URL 握手超 WS_HANDSHAKE_TIMEOUT_MS 必须取消 listenableFuture");
            assertTrue(Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(sessionOption, "isOpen")),
                    "超时 URL 后必须按序切换至下一健康 URL 并成功建连");
            assertEquals(2, lastIdx.get(), "成功建连后必须更新 lastSuccessfulUrlIndex=2");
            assertTrue(logs.contains("WARN", "timed out after") && logs.contains("WARN", "will try next URL"),
                    "握手超时必须取消 future 并打印 timed out after ... will try next URL");
        } finally {
            ReflectionTestUtils.invokeMethod(sessionOption, "release");
            lastIdx.set(savedIdx);
            DebounceUtil.cancel(DEBOUNCE_STOP_ON_DISCONNECT, true);
            DebounceUtil.cancel(DEBOUNCE_START_ON_CONNECTED, true);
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
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - beginNs);
        assertTrue(connFail.getMessage().contains("can not connect any of TM URLs"));
        assertTrue(elapsedMs >= 1_200L,
                "单 URL 失败后必须等待 WS_NGINX_FAIL_TIMEOUT_MS(~1500ms) 退避，实际耗时=" + elapsedMs + "ms");
    }

    @Test
    @DisplayName("ENG-16.6-05 HeartbeatProgressWatchdog#blockCurrentRecovery 真实恢复异常分流与 scan() Error 隔离及下轮续调")
    void eng16_6_05_blockCurrentRecoveryStateSplitAndScanErrorIsolation() throws Exception {
        ClientMongoOperator op = harness.runtime().getBean(ClientMongoOperator.class);
        String agentId = harness.runtime().getInstanceNo();

        // 1. 通过真实 recover(...) 执行路径注入异常，验证 blockCurrentRecovery 状态分流：
        //    - claim 之前（仍为 REQUESTED）抛异常 → 保留 REQUESTED 供下轮重试
        //    - claim 之后（已进入 STOPPING）抛异常 → 转 BLOCKED 防旧写者残留
        //    - allowRestart 之后（已进入 VERIFYING）抛异常 → 转 BLOCKED
        for (String failAtStage : List.of("REQUESTED", "STOPPING", "VERIFYING")) {
            String tid = harness.newObjectIdHex();
            TaskDto task = seedWatchdogTaskInTm(tid, agentId, "rec-blk-" + failAtStage, 400L,
                    "{\"syncStage\":\"CDC\",\"streamOffset\":\"1\"}");
            Map<String, Object> req = HeartbeatWatchdog.request(
                    task, Map.of("edge", HeartbeatWatchdog.fingerprint("{\"syncStage\":\"CDC\",\"streamOffset\":\"1\"}")),
                    "ENGINE", System.currentTimeMillis());
            updateTaskRecoveryInTm(tid, req);

            TapdataTaskScheduler mockSched = mock(TapdataTaskScheduler.class);
            when(mockSched.getTaskClientMap()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
            @SuppressWarnings("unchecked")
            TaskClient<TaskDto> client = mock(TaskClient.class);
            when(client.getTask()).thenReturn(task);

            when(mockSched.recoverHeartbeatTask(eq(client), any(BooleanSupplier.class), any(BooleanSupplier.class)))
                    .thenAnswer(inv -> {
                        BooleanSupplier claim = inv.getArgument(1);
                        BooleanSupplier allowRestart = inv.getArgument(2);
                        if ("REQUESTED".equals(failAtStage)) {
                            throw new RuntimeException("boom_before_claim");
                        }
                        assertTrue(claim.getAsBoolean());
                        if ("STOPPING".equals(failAtStage)) {
                            throw new RuntimeException("boom_during_stopping");
                        }
                        assertTrue(allowRestart.getAsBoolean());
                        throw new RuntimeException("boom_during_verifying");
                    });

            HeartbeatProgressWatchdog wd = new HeartbeatProgressWatchdog();
            ReflectionTestUtils.setField(wd, "scheduler", mockSched);
            ReflectionTestUtils.setField(wd, "mongo", op);
            HeartbeatProgressRegistry.State local = HeartbeatProgressRegistry.open(task);
            try {
                invokeWatchdogRecover(wd, client, task, req, local);
                if ("REQUESTED".equals(failAtStage)) {
                    assertEquals("REQUESTED", readRecoveryState(tid),
                            "claim 前异常尚未停机，必须保留 REQUESTED 供下轮扫描重试");
                } else {
                    assertEquals("BLOCKED", readRecoveryState(tid),
                            failAtStage + " 阶段抛异常必须经 blockCurrentRecovery 转为 BLOCKED 防旧写者残留");
                }
            } finally {
                wd.close();
                HeartbeatProgressRegistry.close(task, local);
                harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, tid);
            }
        }

        // 2. scan() 异常隔离 + ScheduledExecutorService 下一轮继续调度验证（B11）：
        //    首任务抛 Error（AssertionError）被捕获打 warn，同轮第二正常任务正常更新 heartbeatHealth，
        //    且定时调度线程未死亡，能够继续执行第 2 轮扫描！
        String badId = harness.newObjectIdHex();
        String goodId = harness.newObjectIdHex();
        TaskDto goodTask = seedWatchdogTaskInTm(goodId, agentId, "rec-good", 500L,
                "{\"syncStage\":\"CDC\",\"streamOffset\":\"50\"}");

        AtomicInteger badCalls = new AtomicInteger(0);
        AtomicInteger goodCalls = new AtomicInteger(0);
        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> badClient = mock(TaskClient.class);
        when(badClient.getTask()).thenAnswer(inv -> {
            badCalls.incrementAndGet();
            throw new AssertionError("simulated_fatal_error_in_scan");
        });
        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> goodClient = mock(TaskClient.class);
        when(goodClient.getTask()).thenAnswer(inv -> {
            goodCalls.incrementAndGet();
            return goodTask;
        });

        Map<String, TaskClient<TaskDto>> orderedClients = new LinkedHashMap<>();
        orderedClients.put(badId, badClient);
        orderedClients.put(goodId, goodClient);

        TapdataTaskScheduler mockSched = mock(TapdataTaskScheduler.class);
        when(mockSched.getTaskClientMap()).thenReturn(orderedClients);
        HeartbeatProgressWatchdog wdScan = new HeartbeatProgressWatchdog();
        ReflectionTestUtils.setField(wdScan, "scheduler", mockSched);
        ReflectionTestUtils.setField(wdScan, "mongo", op);

        HeartbeatProgressRegistry.State goodLocal = HeartbeatProgressRegistry.open(goodTask);
        ScheduledExecutorService testTimer = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "it-wd-scan-timer"));
        try (LogCapture logs = LogCapture.start(HeartbeatProgressWatchdog.class)) {
            ScheduledFuture<?> future = testTimer.scheduleWithFixedDelay(
                    () -> ReflectionTestUtils.invokeMethod(wdScan, "scan"),
                    0L, 100L, TimeUnit.MILLISECONDS);
            try {
                ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                        () -> badCalls.get() >= 2 && goodCalls.get() >= 2 && "OBSERVING".equals(readHealthState(goodId)),
                        "首任务连续抛出 Error 不得杀死 ScheduledExecutorService，下一轮调度必须继续执行并刷新健康任务");
                assertFalse(future.isDone(), "定时调度任务在首任务抛 Error 后绝不得意外终止");
                assertTrue(logs.contains("WARN", "Heartbeat watchdog scan failed"),
                        "scan() 必须捕获 Error 并打 warn 不外泄终止 ScheduledExecutorService");
                assertEquals("OBSERVING", readHealthState(goodId));
            } finally {
                future.cancel(true);
            }
        } finally {
            testTimer.shutdownNow();
            testTimer.awaitTermination(5, TimeUnit.SECONDS);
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
    private Map<String, Object> readRecoveryMap(String taskId) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        if (doc == null || !(doc.get("attrs") instanceof Map<?, ?> attrs)) {
            return Collections.emptyMap();
        }
        Object r = attrs.get(HeartbeatWatchdog.RECOVERY);
        return r instanceof Map<?, ?> rm ? (Map<String, Object>) rm : Collections.emptyMap();
    }

    private String readRecoveryState(String taskId) {
        Map<String, Object> rm = readRecoveryMap(taskId);
        Object st = rm.get("state");
        return st != null ? String.valueOf(st) : null;
    }

    private static int countWsHealthPings(MockTM tm) {
        int count = 0;
        for (String msg : tm.getWsMessages(0)) {
            if (msg != null && msg.contains("WEBSOCKET_HEALTH")) {
                count++;
            }
        }
        return count;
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
