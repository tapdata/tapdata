package io.tapdata.engine.it;

import com.tapdata.mongo.RestTemplateOperator;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.engine.it.mock.MockTM;
import io.tapdata.exception.ManagementException;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.core5.util.TimeValue;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-20.4 Fake-PDK 协议层多 TM 自动切主集成测试套件（零外库，覆盖 ENG-20.4-003 ~ ENG-20.4-005）：
 * <ol>
 *   <li>{@code ENG-20.4-003}：TM-A 注入 HTTP 502/503 与 Read timed out，校验 {@link RestTemplateOperator}
 *       粘性切换至 TM-B 并触发空闲连接池驱逐；</li>
 *   <li>{@code ENG-20.4-004}：TM-A 注入 HTTP 404/405 非重试错误，校验立即快速失败且不切主至 TM-B；</li>
 *   <li>{@code ENG-20.4-005}：双 MockTM 场景下 TM-A WS 优雅断连与异常切主至 TM-B，强断言
 *       {@code secondaryTm.getWsConnectedAgentIds()} 包含引擎实例且触发
 *       {@code reconcileAssignedTasksAsync("ws-connected")} 消费 {@code stopping} 与 {@code wait_run}。</li>
 * </ol>
 */
@EngineFakePdk
class MultiTmFailoverProtocolIT {

    private static final byte[] OK_JSON = "{\"code\":\"ok\",\"data\":{\"accepted\":true}}".getBytes(StandardCharsets.UTF_8);

    @Test
    @DisplayName("ENG-20.4-003: TM-A 注入 HTTP 502/503 与 Read timed out 后 RestTemplateOperator 粘性切主 TM-B 并驱逐空闲连接")
    void shouldFailoverStickilyOnHttp502AndReadTimeout() throws Exception {
        MockTM.SharedStore sharedStore = new MockTM.SharedStore();
        MockTM tmA = new MockTM(0, sharedStore);
        MockTM tmB = new MockTM(0, sharedStore);
        tmA.start();
        tmB.start();
        try {
            AtomicInteger tmAHits = new AtomicInteger();
            AtomicInteger tmBHits = new AtomicInteger();
            tmA.registerCustomEndpoint("POST", "Workers/probe-ha", (m, r, q, body) -> {
                tmAHits.incrementAndGet();
                return OK_JSON;
            });
            tmB.registerCustomEndpoint("POST", "Workers/probe-ha", (m, r, q, body) -> {
                tmBHits.incrementAndGet();
                return OK_JSON;
            });

            // 1. HTTP 502 触发切主至 TM-B 并验证后续请求粘性留在 TM-B
            RestTemplateOperator op502 = new RestTemplateOperator(
                    List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 3, () -> 10_000L, 2_000, 1_000, 2_000);
            assertTrue(op502.postOne(Map.of("step", "warmup"), "Workers/probe-ha"));
            assertEquals(1, tmAHits.get(), "预热请求应先命中主 TM-A");
            assertEquals(0, tmBHits.get());

            tmA.injectHttpFault("Workers/probe-ha", 502, 5);
            assertTrue(op502.postOne(Map.of("step", "after-502"), "Workers/probe-ha"));
            assertEquals(tmB.getBaseUrl(), readBaseUrl(op502), "502 切主后 baseURL 应粘性更新为 TM-B");
            int tmBHitsAfter502 = tmBHits.get();
            assertEquals(1, tmBHitsAfter502, "502 重试应命中备 TM-B");

            // 后续请求直接命中 TM-B，不再回打故障 TM-A（即使清除 TM-A 故障亦保持粘性）
            tmA.clearHttpFaults();
            int tmAHitsBeforeSticky = tmAHits.get();
            assertTrue(op502.postOne(Map.of("step", "sticky-check"), "Workers/probe-ha"));
            assertEquals(tmAHitsBeforeSticky, tmAHits.get(), "粘性切主后不应回弹打向 TM-A");
            assertEquals(tmBHitsAfter502 + 1, tmBHits.get(), "粘性请求应持续命中 TM-B");

            // 2. HTTP 503 同样触发切主至 TM-B
            RestTemplateOperator op503 = new RestTemplateOperator(
                    List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 3, () -> 10_000L, 2_000, 1_000, 2_000);
            tmA.injectHttpFault("Workers/probe-ha", 503, 5);
            assertTrue(op503.postOne(Map.of("step", "after-503"), "Workers/probe-ha"));
            assertEquals(tmB.getBaseUrl(), readBaseUrl(op503), "503 切主后 baseURL 应切换为 TM-B");
            tmA.clearHttpFaults();

            // 3. Read timed out（底层 SocketTimeoutException）触发切主 TM-B 并调用 evictIdleConnections 驱逐空闲连接
            CountDownLatch releaseSlowTmA = new CountDownLatch(1);
            AtomicBoolean slowEntered = new AtomicBoolean(false);
            tmA.registerCustomEndpoint("POST", "Workers/probe-timeout", (m, r, q, body) -> {
                slowEntered.set(true);
                try {
                    releaseSlowTmA.await(5_000L, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return OK_JSON;
            });
            AtomicInteger tmBTimeoutHits = new AtomicInteger();
            tmB.registerCustomEndpoint("POST", "Workers/probe-timeout", (m, r, q, body) -> {
                tmBTimeoutHits.incrementAndGet();
                return OK_JSON;
            });

            RestTemplateOperator opTimeout = new RestTemplateOperator(
                    List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 3, () -> 15_000L, 2_000, 500, 2_000);
            AtomicInteger evictCalls = new AtomicInteger();
            installEvictSpyConnectionManager(opTimeout, evictCalls);

            try {
                assertTrue(opTimeout.postOne(Map.of("step", "timeout-failover"), "Workers/probe-timeout"));
                assertTrue(slowEntered.get(), "首轮请求应真实命中 TM-A 慢端点");
                assertEquals(1, tmBTimeoutHits.get(), "Read timed out 后应自动切主至 TM-B 完成请求");
                assertEquals(tmB.getBaseUrl(), readBaseUrl(opTimeout), "Read timed out 后 baseURL 应粘性切至 TM-B");
                assertTrue(evictCalls.get() > 0, "I/O 超时失败后应触发 evictIdleConnections 驱逐失效空闲连接");

                // 粘性确认：后续请求不经 TM-A 慢端点，秒级命中 TM-B
                long stickyStart = System.nanoTime();
                assertTrue(opTimeout.postOne(Map.of("step", "timeout-sticky"), "Workers/probe-timeout"));
                long stickyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stickyStart);
                assertEquals(2, tmBTimeoutHits.get(), "粘性确认请求应直接命中 TM-B");
                assertTrue(stickyMs < 2_000L, "粘性切主后不应再等待 TM-A 超时，实际耗时=" + stickyMs + "ms");
            } finally {
                releaseSlowTmA.countDown();
            }
        } finally {
            tmA.stop();
            tmB.stop();
        }
    }

    @Test
    @DisplayName("ENG-20.4-004: TM-A 返回 HTTP 404/405 时 RestTemplateOperator 快速失败且不切主至 TM-B")
    void shouldFastFailWithoutFailoverOnHttp404And405() throws Exception {
        MockTM.SharedStore sharedStore = new MockTM.SharedStore();
        MockTM tmA = new MockTM(0, sharedStore);
        MockTM tmB = new MockTM(0, sharedStore);
        tmA.start();
        tmB.start();
        try {
            AtomicInteger tmBHits = new AtomicInteger();
            tmB.registerCustomEndpoint("POST", "Workers/probe-404", (m, r, q, body) -> {
                tmBHits.incrementAndGet();
                return OK_JSON;
            });
            tmB.registerCustomEndpoint("POST", "Workers/probe-405", (m, r, q, body) -> {
                tmBHits.incrementAndGet();
                return OK_JSON;
            });

            RestTemplateOperator op = new RestTemplateOperator(
                    List.of(tmA.getBaseUrl(), tmB.getBaseUrl()), 5, () -> 15_000L, 2_000, 2_000, 2_000);

            // 1. HTTP 404 快速失败
            tmA.injectHttpFault("Workers/probe-404", 404, 10);
            long start404 = System.nanoTime();
            ManagementException ex404 = assertThrows(ManagementException.class,
                    () -> op.postOne(Map.of("k", "404"), "Workers/probe-404"));
            long elapsed404Ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start404);
            assertTrue(ex404.getMessage() != null && ex404.getMessage().contains("not found url"),
                    "404 应快速抛出 not found url 异常，实际=" + ex404.getMessage());
            assertTrue(elapsed404Ms < 3_000L, "404 不应进入多 TM 重试循环，实际耗时=" + elapsed404Ms + "ms");
            assertEquals(0, tmBHits.get(), "404 不应触发切主向 TM-B 重试");
            assertEquals(tmA.getBaseUrl(), readBaseUrl(op), "404 后 baseURL 应仍停留在 TM-A");

            // 2. HTTP 405 快速失败
            tmA.injectHttpFault("Workers/probe-405", 405, 10);
            long start405 = System.nanoTime();
            ManagementException ex405 = assertThrows(ManagementException.class,
                    () -> op.postOne(Map.of("k", "405"), "Workers/probe-405"));
            long elapsed405Ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start405);
            assertTrue(ex405.getMessage() != null && ex405.getMessage().contains("Please upgrade engine"),
                    "405 应快速抛出 Please upgrade engine 异常，实际=" + ex405.getMessage());
            assertTrue(elapsed405Ms < 3_000L, "405 不应进入多 TM 重试循环，实际耗时=" + elapsed405Ms + "ms");
            assertEquals(0, tmBHits.get(), "405 不应触发切主向 TM-B 重试");
            assertEquals(tmA.getBaseUrl(), readBaseUrl(op), "405 后 baseURL 应仍停留在 TM-A");
        } finally {
            tmA.stop();
            tmB.stop();
        }
    }

    @Test
    @DisplayName("ENG-20.4-005: TM-A WS 优雅断连与切主 TM-B，强断言 secondaryTm.wsChannels 与 reconcileAssignedTasksAsync 对账 wait_run/stopping")
    void shouldReconnectWsToSecondaryTmAndReconcileTasks() throws Exception {
        String instanceNo = "engine-it-ws-reconcile";
        try (MultiEngineClusterHarness cluster = MultiEngineClusterHarness.startWithDualMockTm(instanceNo)) {
            // 1. 确认引擎已与主 TM-A 建立 WS 长连接
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(300),
                    () -> cluster.primaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "引擎应先与主 MockTM-A 建立 WebSocket 会话");

            // 2. 优雅断连：TM-A 主动下发 GOING_AWAY 关闭 WS，验证引擎按心跳周期自动重连恢复并触发 ws-connected 对账
            cluster.primaryTm().disconnectAllAgents();
            assertFalse(cluster.primaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "优雅断连后 TM-A wsChannels 应清空");
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(300),
                    () -> cluster.primaryTm().getWsConnectedAgentIds().contains(instanceNo)
                            || cluster.secondaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "优雅断连后引擎应自动重连回控制面 WS");
            cluster.engineA().awaitLogContaining("Reconcile assigned tasks triggered by: ws-connected",
                    Duration.ofSeconds(20));
            int wsReconcileCountAfterGraceful = countOccurrences(
                    cluster.engineA().logTail(2000), "Reconcile assigned tasks triggered by: ws-connected");

            // 3. 触发主 TM-A 停机（WS 传输故障切主至 TM-B），并在断连窗口写入两类待对账任务：
            //    taskStopId -> stopping（超时滞留任务，由 forceStoppingTask 对账收口为 stop）
            //    taskStartId -> wait_run（待启动任务，由 scheduledTask 对账认领并触发启动）
            cluster.primaryTm().stop();
            String taskStopId = seedStoppingTaskForReconcile(cluster.secondaryTm(), instanceNo, "ws_reconcile_stop");
            String taskStartId = prepareAndSubmitFakePdkTask(cluster, instanceNo, "ws_reconcile_start");

            // 4. 防假绿强断言 1：备 TM-B 必须建立真实活跃 wsChannels（非仅靠 HTTP 轮询兜底）
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> cluster.secondaryTm().getWsConnectedAgentIds().contains(instanceNo),
                    "主 TM-A 宕机后，备 TM-B wsChannels 必须包含引擎实例 " + instanceNo);

            // 5. 防假绿强断言 2：引擎必须真实触发 reconcileAssignedTasksAsync("ws-connected")
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(300),
                    () -> countOccurrences(cluster.engineA().logTail(2000), "Reconcile assigned tasks triggered by: ws-connected")
                            > wsReconcileCountAfterGraceful,
                    "切主 TM-B 重连 WS 后必须再次触发 reconcileAssignedTasksAsync(\"ws-connected\")");

            // 6. 验证对账结果：
            //    (a) stopping 滞留任务由 forceStoppingTask 经 TM-B 对账收口为 stop
            cluster.awaitTaskStatus(taskStopId, Duration.ofSeconds(30), TaskDto.STATUS_STOP, "stopped");
            //    (b) wait_run 任务由 scheduledTask 经 TM-B 对账认领（日志明确打印认领记录且状态脱离 wait_run）
            cluster.engineA().awaitLogContaining("[" + taskStartId + "]", Duration.ofSeconds(25));
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(300),
                    () -> !TaskDto.STATUS_WAIT_RUN.equals(cluster.taskStatus(taskStartId)),
                    "切主对账后 wait_run 任务应被引擎认领并脱离 wait_run 状态");
        }
    }

    private static String seedStoppingTaskForReconcile(MockTM tm, String instanceNo, String tablePrefix) {
        String taskId = new ObjectId().toHexString();
        String table = "it_" + tablePrefix + "_" + taskId.substring(16);
        String srcId = new ObjectId().toHexString();
        String tgtId = new ObjectId().toHexString();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-" + tablePrefix, srcId, tgtId, List.of(table));
        Map<String, Object> doc = new com.fasterxml.jackson.databind.ObjectMapper()
                .convertValue(task, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
                });
        doc.put("_id", taskId);
        doc.put("id", taskId);
        doc.put("agentId", instanceNo);
        doc.put("status", TaskDto.STATUS_STOPPING);
        doc.put("pingTime", 0L);
        tm.upsert("Task", doc);
        return taskId;
    }

    private static int countOccurrences(String text, String sub) {
        if (text == null || sub == null || sub.isEmpty()) {
            return 0;
        }
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(sub, idx)) >= 0) {
            count++;
            idx += sub.length();
        }
        return count;
    }

    private static String prepareAndSubmitFakePdkTask(
            MultiEngineClusterHarness cluster, String instanceNo, String tablePrefix) {
        String table = "it_" + tablePrefix + "_" + new ObjectId().toHexString().substring(16);
        String srcId = new ObjectId().toHexString();
        String tgtId = new ObjectId().toHexString();
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(srcId, "src_" + table).name("fake-src-" + table);
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.fakePdk(tgtId, "tgt_" + table).name("fake-tgt-" + table);

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                new ObjectId().toHexString(), "it-" + tablePrefix, srcId, tgtId, List.of(table));
        List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
        MockTM storeTm = cluster.secondaryTm() != null ? cluster.secondaryTm() : cluster.primaryTm();
        TaskFixture.prepareCustom(
                storeTm,
                task,
                List.of(srcSpec, tgtSpec),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, fields)))
        );
        return cluster.submitTaskTo(task, instanceNo);
    }

    private static String readBaseUrl(RestTemplateOperator op) throws Exception {
        java.lang.reflect.Field f = RestTemplateOperator.class.getDeclaredField("baseURL");
        f.setAccessible(true);
        return (String) f.get(op);
    }

    private static void installEvictSpyConnectionManager(RestTemplateOperator op, AtomicInteger evictCalls) throws Exception {
        java.lang.reflect.Field cmField = RestTemplateOperator.class.getDeclaredField("connectionManager");
        cmField.setAccessible(true);
        PoolingHttpClientConnectionManager spyCm = new PoolingHttpClientConnectionManager() {
            @Override
            public void closeIdle(TimeValue idleTime) {
                evictCalls.incrementAndGet();
                super.closeIdle(idleTime);
            }
        };
        cmField.set(op, spyCm);
    }
}
