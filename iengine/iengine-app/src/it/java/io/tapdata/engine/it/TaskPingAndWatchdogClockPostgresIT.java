package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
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

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * ENG-16.6 PostgreSQL 同步任务 {@link TaskPingTimeMonitor} 单引擎心跳瞬断宽限与 Cloud 模式容忍分流，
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
        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd);
        String taskId = null;

        try (LogCapture logs = LogCapture.start(TaskPingTimeMonitor.class)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pg_hb_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng166-06-pg-hb",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "pg_hb_1"), Duration.ofSeconds(60));

            // 1. 模拟 PG 运行期偶发 HTTP 500 异常（未超默认 60000ms jobHeartTimeout）→ 仅打 warn 不停机，增量继续落目标 PG
            harness.tm().injectHttpFault("Task/update", 500, 1);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "pg_hb_after_transient");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "pg_hb_after_transient"), Duration.ofSeconds(60));
            harness.tm().clearHttpFaults();
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId),
                    "偶发 HTTP 异常未超 jobHeartTimeout 时 PG 任务必须保持运行");

            // 2. 验证持续超窗（DAAS）触发 INTERNAL_STOP 与切至 Cloud 模式无论 modifiedCount=0 或异常均保持运行不自停
            HttpClientMongoOperator httpOp = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
            TaskDto liveTask = new TaskDto();
            liveTask.setId(new ObjectId(taskId));
            liveTask.setName("it-eng166-06-pg-hb");
            liveTask.setAgentId(harness.runtime().getInstanceNo());

            AtomicBoolean cloudStopped = new AtomicBoolean(false);
            TaskPingTimeMonitor cloudMon = new TaskPingTimeMonitor(
                    liveTask, httpOp,
                    new SupplierImpl<>(() -> {
                        cloudStopped.set(true);
                        return true;
                    }),
                    new ConsumerImpl<>(m -> { }));
            ReflectionTestUtils.setField(cloudMon, "latestSuccessPingTime", System.currentTimeMillis() - 120_000L);

            AtomicBoolean daasStopped = new AtomicBoolean(false);
            AtomicReference<TerminalMode> daasMode = new AtomicReference<>();
            TaskPingTimeMonitor daasMon = new TaskPingTimeMonitor(
                    liveTask, httpOp,
                    new SupplierImpl<>(() -> {
                        daasStopped.set(true);
                        return true;
                    }),
                    new ConsumerImpl<>(daasMode::set));
            ReflectionTestUtils.setField(daasMon, "latestSuccessPingTime", System.currentTimeMillis() - 120_000L);

            try {
                Query mismatchedQuery = new Query(where("_id").is(liveTask.getId()).and("agentId").is("non-matching-agent"));
                Query matchingQuery = new Query(where("_id").is(liveTask.getId()).and("agentId").is(liveTask.getAgentId()));
                Update upd = new Update().set("pingTime", System.currentTimeMillis());

                Stage6ALifecycleSupport.withAppType(AppType.DFS, () -> {
                    cloudMon.taskPingTimeUseHttp(mismatchedQuery, upd);
                    harness.tm().injectHttpFault("Task/update", 500, 1);
                    cloudMon.taskPingTimeUseHttp(matchingQuery, upd);
                    harness.tm().clearHttpFaults();
                });
                assertFalse(cloudStopped.get(), "Cloud 模式无论 modifiedCount=0 或超窗异常均不得自停");
                assertTrue(logs.contains("WARN", "cloud task will keep running"));
                assertTrue(logs.contains("WARN", "ping_failed_cloud_keep_running"));

                harness.tm().injectHttpFault("Task/update", 500, 1);
                daasMon.taskPingTimeUseHttp(matchingQuery, upd);
                harness.tm().clearHttpFaults();
                assertTrue(daasStopped.get(), "DAAS 模式持续超窗必须触发 INTERNAL_STOP 自停");
                assertEquals(TerminalMode.INTERNAL_STOP, daasMode.get());
                assertTrue(logs.contains("WARN", "ping_failed_giveup"));
            } finally {
                cloudMon.close();
                daasMon.close();
                harness.tm().clearHttpFaults();
            }

            harness.stopCleanly(taskId);
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
            for (String s : Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd)) {
                if (!slotsBefore.contains(s)) {
                    Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, s);
                }
            }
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
        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd);
        String taskId = null;

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "wd_seed_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng166-07-pg-wd-clock",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "wd_seed_1"), Duration.ofSeconds(60));

            // 写入首条 PG 增量并提取真实 syncProgress JSON（含真实 PG WAL LSN）
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "wd_cdc_lsn_1");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "wd_cdc_lsn_1"), Duration.ofSeconds(60));

            String finalTaskId = taskId;
            String edgeKey = srcNodeId + "," + TaskDtoBuilder.TARGET_NODE_ID;
            String firstCpJson = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> readSyncProgressEntry(finalTaskId, edgeKey),
                    v -> v != null && HeartbeatWatchdog.fingerprint(v) != null,
                    "等待 PG CDC 任务落盘首个有效 streamOffset");
            String firstFp = HeartbeatWatchdog.fingerprint(firstCpJson);
            assertNotNull(firstFp);

            // 1. 本地时钟安全验证：TM 写入 10 分钟前的 requestedAt（跨机时钟偏差），本引擎刚首次观测到该 REQUESTED 时
            //    绝不能使用 now - requestedAt 判定超时取消！
            long skewedTmRequestedAt = System.currentTimeMillis() - 600_000L; // 10 分钟前（远超 120s RECOVERY_TIMEOUT_MS）
            Map<String, Object> skewedRequest = new LinkedHashMap<>();
            skewedRequest.put("id", "req-skewed-clock");
            skewedRequest.put("state", "REQUESTED");
            skewedRequest.put("requestedAt", skewedTmRequestedAt);
            skewedRequest.put("origin", "TM");
            skewedRequest.put("fingerprints", Map.of(edgeKey, firstFp));
            skewedRequest.put("attempts", List.of());

            TaskDto wdTask = new TaskDto();
            wdTask.setId(new ObjectId(taskId));
            wdTask.setName("it-eng166-07-clock");
            wdTask.setStatus(TaskDto.STATUS_RUNNING);
            wdTask.setAgentId(harness.runtime().getInstanceNo());
            wdTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            wdTask.setAttrs(new LinkedHashMap<>(Map.of(
                    HeartbeatWatchdog.CONFIG, Map.of("enabled", true, "units", List.of(edgeKey), "timeoutMs", 60_000L, "graceMs", 15_000L),
                    "syncProgress", Map.of(edgeKey, firstCpJson),
                    HeartbeatWatchdog.RECOVERY, skewedRequest)));

            HeartbeatProgressWatchdog wd = new HeartbeatProgressWatchdog();
            try {
                // 通过生产私有方法 requestObservedSince 确认记录的是本引擎当前时钟而非 TM requestedAt
                long localNow = System.currentTimeMillis();
                long observedSince = ReflectionTestUtils.invokeMethod(wd, "requestObservedSince", taskId, "req-skewed-clock", localNow);
                assertEquals(localNow, observedSince, "首次观测 REQUESTED 必须记录本引擎本地时钟");
                long safeElapsed = Math.max(0L, localNow - observedSince);
                assertEquals(0L, safeElapsed);

                Map<String, Object> proposalWithSkewedTmTime = HeartbeatWatchdog.propose(
                        wdTask, Map.of(), "ENGINE", localNow, safeElapsed, localNow);
                assertEquals(null, proposalWithSkewedTmTime,
                        "仅按本引擎 requestFirstObservedAt 计算耗时（0ms）不得因 TM requestedAt 偏移 10 分钟而误取消");
            } finally {
                wd.close();
            }

            // 2. 真实 PG 增量推进 streamOffset → HeartbeatWatchdog.advanced==true → REQUESTED -> CANCELLED 不扣减熔断预算
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "wd_cdc_lsn_2_advance");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "wd_cdc_lsn_2_advance"), Duration.ofSeconds(60));

            String advancedCpJson = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> readSyncProgressEntry(finalTaskId, edgeKey),
                    v -> {
                        String fp = HeartbeatWatchdog.fingerprint(v);
                        return fp != null && !fp.equals(firstFp);
                    },
                    "写入 PG 增量后 streamOffset 指纹必须推进");

            wdTask.getAttrs().put("syncProgress", Map.of(edgeKey, advancedCpJson));
            assertTrue(HeartbeatWatchdog.advanced(wdTask, skewedRequest), "PG streamOffset 推进后 advanced() 必须为 true");
            long nowAfterAdvance = System.currentTimeMillis();
            Map<String, Object> advancedCancel = HeartbeatWatchdog.propose(
                    wdTask, Map.of(), "ENGINE", nowAfterAdvance, 5_000L, nowAfterAdvance);
            assertNotNull(advancedCancel);
            assertEquals("CANCELLED", advancedCancel.get("state"), "增量恢复推进后 REQUESTED 必须转为 CANCELLED");
            assertTrue(HeartbeatWatchdog.recentAttempts(advancedCancel, nowAfterAdvance).isEmpty(),
                    "advanced 恢复取消绝不得扣减 1 小时 3 次熔断预算（attempts 保持 0）");

            // 3. 对照：无人认领超时取消（advanced==false 且 elapsed >= 120_000ms）→ 精确扣减 1 次熔断预算
            wdTask.getAttrs().put("syncProgress", Map.of(edgeKey, firstCpJson));
            assertFalse(HeartbeatWatchdog.advanced(wdTask, skewedRequest));
            Map<String, Object> timeoutCancel = HeartbeatWatchdog.propose(
                    wdTask, Map.of(), "ENGINE", nowAfterAdvance, HeartbeatWatchdog.RECOVERY_TIMEOUT_MS, nowAfterAdvance);
            assertNotNull(timeoutCancel);
            assertEquals("CANCELLED", timeoutCancel.get("state"), "无人认领超 120s 必须转为 CANCELLED");
            assertEquals(1, HeartbeatWatchdog.recentAttempts(timeoutCancel, nowAfterAdvance).size(),
                    "无人认领超时取消必须精确扣减 1 次熔断预算");

            harness.stopCleanly(taskId);
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
            for (String s : Stage6ALifecycleSupport.listPgLogicalSlots(srcUrl, srcUser, srcPwd)) {
                if (!slotsBefore.contains(s)) {
                    Stage6ALifecycleSupport.dropPgSlotQuietly(srcUrl, srcUser, srcPwd, s);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private String readSyncProgressEntry(String taskId, String preferredKey) {
        Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
        if (doc == null) {
            return null;
        }
        Object spObj = doc.get("syncProgress");
        if (!(spObj instanceof Map<?, ?> spMap) || spMap.isEmpty()) {
            return null;
        }
        if (spMap.containsKey(preferredKey)) {
            return String.valueOf(spMap.get(preferredKey));
        }
        Object firstVal = spMap.values().iterator().next();
        return firstVal != null ? String.valueOf(firstVal) : null;
    }

    private static String pgJdbcUrl(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }
}
