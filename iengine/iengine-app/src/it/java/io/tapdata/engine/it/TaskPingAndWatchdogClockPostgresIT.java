package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.heartbeat.HeartbeatProgressRegistry;
import io.tapdata.flow.engine.V2.monitor.heartbeat.HeartbeatProgressWatchdog;
import io.tapdata.flow.engine.V2.monitor.impl.TaskPingTimeMonitor;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.flow.engine.V2.util.ConsumerImpl;
import io.tapdata.flow.engine.V2.util.SupplierImpl;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.utils.AppType;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * ENG-16.6 PostgreSQL 同步任务 {@link TaskPingTimeMonitor} 单引擎心跳瞬断宽限与持续超窗自停、Cloud 模式容忍分流，
 * 以及看门狗本地时钟安全 {@code requestFirstObservedAt} 与 PG 增量恢复推进后 {@code advanced} 取消不扣熔断预算
 * vs 无人认领超时取消扣 1 次预算（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#216} 2 条 PostgreSQL 用例：
 * {@code ENG-16.6-06}、{@code ENG-16.6-07}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-16.6 PG 同步心跳宽限/Cloud 容忍与看门狗本地时钟预算契约（PostgreSQL 真库）")
class TaskPingAndWatchdogClockPostgresIT {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.open();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-16.6-06 PG 同步任务心跳瞬断宽限不停机、持续超窗自停与 Cloud 模式容忍分流")
    void eng16_6_06_pgSyncTaskHeartbeatTransientGraceTimeoutStopAndCloudModeTolerance() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pg_hb_grace");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();
        final String[] ownedSlot = new String[1];

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> harness.tm().clearCustomEndpoints());
        cleanup.register(() -> harness.tm().clearHttpFaults());
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd, ownedSlot[0]));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try (LogCapture logs = LogCapture.start(TaskPingTimeMonitor.class)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pg_hb_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng166-06-pg-hb",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "pg_hb_1"), Duration.ofSeconds(60));
            ownedSlot[0] = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            // 定位运行中真实 PG 任务持有的 TaskPingTimeMonitor 实例
            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            TaskClient<TaskDto> liveClient = scheduler.getTaskClient(taskId);
            assertNotNull(liveClient, "运行中 PG 任务必须存在本地 TaskClient");
            TaskPingTimeMonitor realPingMonitor = extractTaskPingTimeMonitor(liveClient);
            assertNotNull(realPingMonitor, "真实运行 PG 任务必须持有 TaskPingTimeMonitor");

            // 1. 定向拦截本 PG 任务的心跳请求注入故障，并明确等待真实任务线程命中 ping_failed_retry 日志后再撤销故障（B11）
            AtomicBoolean failTaskPing = new AtomicBoolean(true);
            AtomicInteger interceptedPingCount = new AtomicInteger(0);
            harness.tm().registerCustomEndpoint("POST", "Task/update", (m, r, q, body) -> {
                String bodyStr = body != null ? new String(body, StandardCharsets.UTF_8) : "";
                String queryStr = q != null ? String.valueOf(q) : "";
                if (failTaskPing.get()
                        && (queryStr.contains(taskId) || bodyStr.contains(taskId))
                        && bodyStr.contains("pingTime")) {
                    interceptedPingCount.incrementAndGet();
                    throw new RuntimeException("simulated_transient_tm_ping_500");
                }
                return null;
            });

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(150),
                    () -> interceptedPingCount.get() >= 1 && logs.contains("WARN", "TaskHA event=ping_failed_retry"),
                    "真实 PG 任务心跳线程必须命中定向注入的瞬断故障并记录 ping_failed_retry");

            // 撤销瞬断故障，验证真实 PG 任务未停机且增量持续落入目标 PG
            failTaskPing.set(false);
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId),
                    "偶发 HTTP 异常未超 jobHeartTimeout 时 PG 任务必须保持运行");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "pg_hb_after_transient");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "pg_hb_after_transient"), Duration.ofSeconds(60));

            // 2. Cloud 模式容忍分流对照（AppType.DFS 下 modifiedCount=0 与超窗 500 均仅告警不自停）
            HttpClientMongoOperator httpOp = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
            TaskDto cloudTask = new TaskDto();
            cloudTask.setId(new ObjectId(taskId));
            cloudTask.setName("it-eng166-06-pg-hb-cloud");
            cloudTask.setAgentId(harness.runtime().getInstanceNo());
            AtomicBoolean cloudStopped = new AtomicBoolean(false);
            TaskPingTimeMonitor cloudMon = new TaskPingTimeMonitor(
                    cloudTask, httpOp,
                    new SupplierImpl<>(() -> {
                        cloudStopped.set(true);
                        return true;
                    }),
                    new ConsumerImpl<>(m -> { }));
            ReflectionTestUtils.setField(cloudMon, "latestSuccessPingTime", System.currentTimeMillis() - 120_000L);
            try {
                Query mismatchedQuery = new Query(where("_id").is(cloudTask.getId()).and("agentId").is("non-matching-agent"));
                Query matchingQuery = new Query(where("_id").is(cloudTask.getId()).and("agentId").is(cloudTask.getAgentId()));
                Update upd = new Update().set("pingTime", System.currentTimeMillis());

                Stage6ALifecycleSupport.withAppType(AppType.DFS, () -> {
                    cloudMon.taskPingTimeUseHttp(mismatchedQuery, upd);
                    failTaskPing.set(true);
                    cloudMon.taskPingTimeUseHttp(matchingQuery, upd);
                    failTaskPing.set(false);
                });
                assertFalse(cloudStopped.get(), "Cloud 模式无论 modifiedCount=0 或超窗异常均不得自停");
                assertTrue(logs.contains("WARN", "cloud task will keep running"));
                assertTrue(logs.contains("WARN", "ping_failed_cloud_keep_running"));
            } finally {
                cloudMon.close();
            }

            // 3. 持续超窗（DAAS）：回拨运行中真实 PG 任务自己的 TaskPingTimeMonitor#latestSuccessPingTime 超过 jobHeartTimeout，
            //    重新打开定向心跳故障，由真实 PG 任务自己的心跳线程触发 ping_failed_giveup + INTERNAL_STOP 自停（B11）
            ReflectionTestUtils.setField(realPingMonitor, "latestSuccessPingTime", System.currentTimeMillis() - 120_000L);
            failTaskPing.set(true);

            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(150),
                    () -> logs.contains("WARN", "TaskHA event=ping_failed_giveup")
                            && liveClient.getTerminalMode() == TerminalMode.INTERNAL_STOP
                            && !liveClient.isRunning(),
                    "真实 PG 任务心跳持续超窗必须由其自身 TaskPingTimeMonitor 触发 ping_failed_giveup 与 INTERNAL_STOP 自停");
            failTaskPing.set(false);
            assertEquals(TaskDto.STATUS_RUNNING, harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId).get("status"),
                    "DAAS 心跳超窗本地 INTERNAL_STOP 自停不得覆写 TM status");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-16.6-07 看门狗本地时钟安全 requestFirstObservedAt 与 PG 增量 advanced 取消不扣预算 vs 超时取消扣 1 次")
    void eng16_6_07_localClockSafeRequestFirstObservedAtAndAdvancedCancelDoesNotChargeBudget() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pg_wd_clock");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();
        final String[] ownedSlot = new String[1];

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd, ownedSlot[0]));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "wd_seed_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng166-07-pg-wd-clock",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "wd_seed_1"), Duration.ofSeconds(60));
            ownedSlot[0] = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            // 写入首条 PG 增量，并严格按确切边键（解析 JSON 数组 ["srcNodeId","target-db-node"]，严禁回退任意第一项，B11）提取真实 PG WAL LSN 断点
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "wd_cdc_lsn_1");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "wd_cdc_lsn_1"), Duration.ofSeconds(60));

            Map.Entry<String, String> firstEdgeEntry = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> findExactSyncProgressEdge(taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    e -> e != null && HeartbeatWatchdog.fingerprint(e.getValue()) != null,
                    "等待 PG CDC 任务落盘匹配精确边 (" + srcNodeId + " -> " + TaskDtoBuilder.TARGET_NODE_ID + ") 的首个有效 streamOffset");
            String exactEdgeKey = firstEdgeEntry.getKey();
            String firstCpJson = firstEdgeEntry.getValue();
            String firstFp = HeartbeatWatchdog.fingerprint(firstCpJson);
            assertNotNull(firstFp);

            // 1. 通过真实 HeartbeatProgressWatchdog#inspect（可控本地单调时钟）验证 requestFirstObservedAt 本地时钟安全：
            //    TM 写入 10 分钟前偏移的 requestedAt（远超 120s RECOVERY_TIMEOUT_MS），本引擎首次观测时绝不得误取消！
            String wdTaskId = harness.newObjectIdHex();
            ClientMongoOperator op = harness.runtime().getBean(ClientMongoOperator.class);
            long skewedTmRequestedAt = System.currentTimeMillis() - 600_000L;
            Map<String, Object> skewedRequest = new LinkedHashMap<>();
            skewedRequest.put("id", "req-skewed-clock");
            skewedRequest.put("state", "REQUESTED");
            skewedRequest.put("requestedAt", skewedTmRequestedAt);
            skewedRequest.put("origin", "TM");
            skewedRequest.put("fingerprints", Map.of(exactEdgeKey, firstFp));
            skewedRequest.put("attempts", List.of());

            TaskDto wdTask = new TaskDto();
            wdTask.setId(new ObjectId(wdTaskId));
            wdTask.setName("it-eng166-07-clock-wd");
            wdTask.setStatus(TaskDto.STATUS_RUNNING);
            wdTask.setAgentId(harness.runtime().getInstanceNo());
            wdTask.setTaskRecordId("rec-wd-07");
            wdTask.setLastStartDate(100L);
            wdTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            wdTask.setAttrs(new LinkedHashMap<>(Map.of(
                    HeartbeatWatchdog.CONFIG, Map.of("enabled", true, "units", List.of(exactEdgeKey), "timeoutMs", 60_000L, "graceMs", 15_000L),
                    "syncProgress", new LinkedHashMap<>(Map.of(exactEdgeKey, firstCpJson)),
                    HeartbeatWatchdog.RECOVERY, new LinkedHashMap<>(skewedRequest))));
            Map<String, Object> wdDoc = harness.runtime().toMap(wdTask);
            wdDoc.put("_id", wdTaskId);
            wdDoc.put("status", TaskDto.STATUS_RUNNING);
            wdDoc.put("agentId", harness.runtime().getInstanceNo());
            wdDoc.put("taskRecordId", "rec-wd-07");
            wdDoc.put("lastStartDate", 100L);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, wdDoc);
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, wdTaskId));

            TapdataTaskScheduler mockSched = mock(TapdataTaskScheduler.class);
            when(mockSched.getTaskClientMap()).thenReturn(new ConcurrentHashMap<>());
            HeartbeatProgressWatchdog wd = new HeartbeatProgressWatchdog();
            ReflectionTestUtils.setField(wd, "scheduler", mockSched);
            ReflectionTestUtils.setField(wd, "mongo", op);
            cleanup.register(wd::close);

            @SuppressWarnings("unchecked")
            Map<String, Object[]> requestFirstObservedAt =
                    (Map<String, Object[]>) ReflectionTestUtils.getField(wd, "requestFirstObservedAt");
            @SuppressWarnings("unchecked")
            Set<String> inFlight = (Set<String>) ReflectionTestUtils.getField(wd, "inFlight");
            assertNotNull(requestFirstObservedAt);
            assertNotNull(inFlight);

            @SuppressWarnings("unchecked")
            TaskClient<TaskDto> wdClient = mock(TaskClient.class);
            when(wdClient.getTask()).thenReturn(wdTask);
            HeartbeatProgressRegistry.State localState = HeartbeatProgressRegistry.open(wdTask);
            cleanup.register(() -> HeartbeatProgressRegistry.close(wdTask, localState));

            // 首次经真实 HeartbeatProgressWatchdog#inspect 观测（统一使用当前 System.currentTimeMillis() 基准）：
            // 虽 TM requestedAt 偏移 10 分钟，但本引擎首次观测 elapsed≈0ms，绝不得提前取消 REQUESTED！
            long beforeFirstInspect = System.currentTimeMillis();
            ReflectionTestUtils.invokeMethod(wd, "inspect", wdClient);
            long afterFirstInspect = System.currentTimeMillis();
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> !inFlight.contains(wdTaskId),
                    "等待首次 inspect 异步周期结束");

            Object[] firstEntry = requestFirstObservedAt.get(wdTaskId);
            assertNotNull(firstEntry, "首次真实 inspect() 必须写入 requestFirstObservedAt");
            assertEquals("req-skewed-clock", firstEntry[0], "requestFirstObservedAt 必须绑定当前 requestId");
            long observedEpoch = ((Number) firstEntry[1]).longValue();
            assertTrue(observedEpoch >= beforeFirstInspect && observedEpoch <= afterFirstInspect,
                    "首次观测必须记录当前真实 epoch 毫秒而非 TM requestedAt，actual=" + observedEpoch
                            + ", window=[" + beforeFirstInspect + "," + afterFirstInspect + "]");
            Map<String, Object> recoveryAfterFirst = readRecoveryMap(wdTaskId);
            assertEquals("REQUESTED", recoveryAfterFirst.get("state"),
                    "TM requestedAt 偏移 10 分钟下首次经真实 inspect() 观测绝不得提前取消 REQUESTED");
            assertTrue(HeartbeatWatchdog.recentAttempts(recoveryAfterFirst, System.currentTimeMillis()).isEmpty(),
                    "未超时 REQUESTED 绝不得扣减熔断预算");

            // 2. 写入真实 PG 增量 id=3 推进精确边上的 PG WAL LSN → 经真实 HeartbeatProgressWatchdog#inspect 取消 REQUESTED 且不扣预算
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "wd_cdc_lsn_2_advance");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "wd_cdc_lsn_2_advance"), Duration.ofSeconds(60));

            Map.Entry<String, String> advancedEdgeEntry = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> findExactSyncProgressEdge(taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    e -> {
                        if (e == null || !exactEdgeKey.equals(e.getKey())) {
                            return false;
                        }
                        String fp = HeartbeatWatchdog.fingerprint(e.getValue());
                        return fp != null && !fp.equals(firstFp);
                    },
                    "写入 PG 增量后同一精确边上的 streamOffset 指纹必须推进");
            String advancedCpJson = advancedEdgeEntry.getValue();

            // 将推进后的真实 PG 断点同步入 wdTask 文档并调用真实 HeartbeatProgressWatchdog#inspect
            updateSyncProgressInTm(wdTaskId, exactEdgeKey, advancedCpJson);
            wdTask.getAttrs().put("syncProgress", Map.of(exactEdgeKey, advancedCpJson));
            assertTrue(HeartbeatWatchdog.advanced(wdTask, skewedRequest), "PG streamOffset 推进后 advanced() 必须为 true");
            ReflectionTestUtils.invokeMethod(wd, "inspect", wdClient);

            Map<String, Object> recoveryAfterAdvance = readRecoveryMap(wdTaskId);
            assertEquals("CANCELLED", recoveryAfterAdvance.get("state"),
                    "PG 增量推进后真实 HeartbeatProgressWatchdog#inspect 必须将 REQUESTED 转为 CANCELLED");
            assertTrue(HeartbeatWatchdog.recentAttempts(recoveryAfterAdvance, System.currentTimeMillis()).isEmpty(),
                    "advanced 恢复取消绝不得扣减 1 小时 3 次熔断预算（attempts 保持 0）");

            // 3. 对照：无人认领超时取消（统一当前 epoch 基准，保持同一 requestId 依次经真实 inspect 验证超时前与超时后）
            String timeoutReqId = "req-unclaimed-timeout";
            Map<String, Object> unadvancedReq = new LinkedHashMap<>(skewedRequest);
            unadvancedReq.put("id", timeoutReqId);
            unadvancedReq.put("requestedAt", System.currentTimeMillis() - 600_000L);
            updateSyncProgressInTm(wdTaskId, exactEdgeKey, firstCpJson);
            updateRecoveryInTm(wdTaskId, unadvancedReq);
            wdTask.getAttrs().put("syncProgress", Map.of(exactEdgeKey, firstCpJson));
            wdTask.getAttrs().put(HeartbeatWatchdog.RECOVERY, unadvancedReq);
            assertFalse(HeartbeatWatchdog.advanced(wdTask, unadvancedReq));

            // 3a. 首次真实 inspect 建立当前 epoch 观测起点
            ReflectionTestUtils.invokeMethod(wd, "inspect", wdClient);
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> !inFlight.contains(wdTaskId),
                    "等待 timeoutReqId 首次观测异步周期结束");
            assertEquals("REQUESTED", readRecoveryMap(wdTaskId).get("state"),
                    "timeoutReqId 首次观测时必须保持 REQUESTED");

            // 3b. 超时前（同一 requestId，距首次观测仅 RECOVERY_TIMEOUT_MS - 30s）→ 真实 inspect 不得提前取消，attempts 仍为 0
            requestFirstObservedAt.put(wdTaskId,
                    new Object[]{timeoutReqId, System.currentTimeMillis() - (HeartbeatWatchdog.RECOVERY_TIMEOUT_MS - 30_000L)});
            ReflectionTestUtils.invokeMethod(wd, "inspect", wdClient);
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> !inFlight.contains(wdTaskId),
                    "等待超时前 inspect 异步周期结束");
            Map<String, Object> recoveryBeforeTimeout = readRecoveryMap(wdTaskId);
            assertEquals("REQUESTED", recoveryBeforeTimeout.get("state"),
                    "距本地首次观测未满 RECOVERY_TIMEOUT_MS 前真实 inspect() 必须维持 REQUESTED");
            assertTrue(HeartbeatWatchdog.recentAttempts(recoveryBeforeTimeout, System.currentTimeMillis()).isEmpty(),
                    "未超时前绝不得扣减熔断预算");

            // 3c. 超时后（保持同一 requestId，距首次观测已超 RECOVERY_TIMEOUT_MS + 5s）→ 真实 inspect 取消并精确扣减 1 次预算
            requestFirstObservedAt.put(wdTaskId,
                    new Object[]{timeoutReqId, System.currentTimeMillis() - (HeartbeatWatchdog.RECOVERY_TIMEOUT_MS + 5_000L)});
            ReflectionTestUtils.invokeMethod(wd, "inspect", wdClient);

            Map<String, Object> recoveryAfterTimeout = readRecoveryMap(wdTaskId);
            assertEquals("CANCELLED", recoveryAfterTimeout.get("state"),
                    "无人认领超 120s 后真实 HeartbeatProgressWatchdog#inspect 必须转为 CANCELLED");
            assertEquals(1, HeartbeatWatchdog.recentAttempts(recoveryAfterTimeout, System.currentTimeMillis()).size(),
                    "无人认领超时取消必须精确扣减 1 次熔断预算");

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static TaskPingTimeMonitor extractTaskPingTimeMonitor(TaskClient<TaskDto> client) {
        if (!(client instanceof HazelcastTaskClient)) {
            return null;
        }
        Object monitorManager = ReflectionTestUtils.getField(client, "monitorManager");
        if (monitorManager instanceof MonitorManager mm) {
            Object mon = mm.getMonitorByType(MonitorManager.MonitorType.TASK_PING_TIME);
            if (mon instanceof TaskPingTimeMonitor pingMon) {
                return pingMon;
            }
        }
        return null;
    }

    /**
     * 严格解析并匹配确切边（srcNodeId -> tgtNodeId），支持生产 JSON 数组键 {@code ["src","tgt"]} 与逗号键 {@code src,tgt}；
     * 查不到精确匹配边时返回 null（严禁回退任意第一项掩盖错误，B11）。
     */
    private Map.Entry<String, String> findExactSyncProgressEdge(String taskId, String srcNodeId, String tgtNodeId) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        if (doc == null) {
            return null;
        }
        Map<?, ?> spMap = null;
        if (doc.get("syncProgress") instanceof Map<?, ?> top && !top.isEmpty()) {
            spMap = top;
        } else if (doc.get("attrs") instanceof Map<?, ?> attrs && attrs.get("syncProgress") instanceof Map<?, ?> nested && !nested.isEmpty()) {
            spMap = nested;
        }
        if (spMap == null) {
            return null;
        }
        String commaExpected = srcNodeId + "," + tgtNodeId;
        for (Map.Entry<?, ?> entry : spMap.entrySet()) {
            String key = String.valueOf(entry.getKey());
            if (matchesEdgeKey(key, srcNodeId, tgtNodeId, commaExpected) && entry.getValue() != null) {
                return Map.entry(key, String.valueOf(entry.getValue()));
            }
        }
        return null;
    }

    private static boolean matchesEdgeKey(String rawKey, String srcNodeId, String tgtNodeId, String commaExpected) {
        if (commaExpected.equals(rawKey)) {
            return true;
        }
        String trimmed = rawKey.trim();
        if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
            try {
                List<?> nodes = OBJECT_MAPPER.readValue(trimmed, List.class);
                return nodes.size() == 2
                        && srcNodeId.equals(String.valueOf(nodes.get(0)))
                        && tgtNodeId.equals(String.valueOf(nodes.get(1)));
            } catch (Exception ignored) {
                return false;
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private void updateSyncProgressInTm(String taskId, String edgeKey, String cpJson) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        Map<String, Object> attrs = new LinkedHashMap<>((Map<String, Object>) doc.get("attrs"));
        attrs.put("syncProgress", new LinkedHashMap<>(Map.of(edgeKey, cpJson)));
        doc.put("attrs", attrs);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);
    }

    @SuppressWarnings("unchecked")
    private void updateRecoveryInTm(String taskId, Map<String, Object> recovery) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        Map<String, Object> attrs = new LinkedHashMap<>((Map<String, Object>) doc.get("attrs"));
        attrs.put(HeartbeatWatchdog.RECOVERY, new LinkedHashMap<>(recovery));
        doc.put("attrs", attrs);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);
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

    private static String pgJdbcUrl(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }
}
