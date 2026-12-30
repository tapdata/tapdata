package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.monitor.impl.TaskPingTimeMonitor;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.util.ConsumerImpl;
import io.tapdata.flow.engine.V2.util.SupplierImpl;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * ENG-01.5 {@link TaskPingTimeMonitor} DAAS 模式 {@code modifiedCount=0} 静默自停（红线 #12）与
 * Cloud 模式异常/失配保持运行不自停契约（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#115} 2 条 Fake-PDK 用例：
 * {@code ENG-01.5-01}、{@code ENG-01.5-02}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.5 TaskPingTimeMonitor DAAS 失配静默自停与 Cloud 模式容忍（Fake-PDK）")
class TaskPingMonitorAndReassignFakePdkIT {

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
    @DisplayName("ENG-01.5-01 DAAS 模式收到 modifiedCount=0 触发 INTERNAL_STOP 且不覆写 TM 状态与新 agentId（红线 #12）")
    void eng01_5_01_daasModifiedCountZeroTriggersInternalStopWithoutOverwritingTmOwnership() throws Exception {
        HttpClientMongoOperator httpOp = (HttpClientMongoOperator) harness.runtime().getBean(com.tapdata.mongo.ClientMongoOperator.class);
        String taskId = harness.newObjectIdHex();
        String oldAgent = harness.runtime().getInstanceNo();
        String newAgent = "engine-reassigned-peer";

        // TM 中该任务已改派至 newAgent 且状态为 running
        Map<String, Object> tmTask = new LinkedHashMap<>();
        tmTask.put("_id", taskId);
        tmTask.put("name", "it-eng015-01-daas");
        tmTask.put("status", TaskDto.STATUS_RUNNING);
        tmTask.put("agentId", newAgent);
        tmTask.put("taskRecordId", "rec-new-1");
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, tmTask);

        AtomicInteger stoppedApiHits = new AtomicInteger(0);
        harness.tm().registerCustomEndpoint("POST", "Task/stopped/" + taskId, (m, r, q, body) -> {
            stoppedApiHits.incrementAndGet();
            return "{\"code\":\"ok\",\"data\":{}}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        });

        TaskDto localTask = new TaskDto();
        localTask.setId(new ObjectId(taskId));
        localTask.setName("it-eng015-01-daas");
        localTask.setAgentId(oldAgent);
        localTask.setTaskRecordId("rec-old-0");

        AtomicBoolean stopInvoked = new AtomicBoolean(false);
        AtomicReference<TerminalMode> terminalRef = new AtomicReference<>();
        TaskPingTimeMonitor monitor = new TaskPingTimeMonitor(
                localTask,
                httpOp,
                new SupplierImpl<>(() -> {
                    stopInvoked.set(true);
                    return true;
                }),
                new ConsumerImpl<>(terminalRef::set));

        try (LogCapture logs = LogCapture.start(TaskPingTimeMonitor.class)) {
            Query query = new Query(where("_id").is(localTask.getId())
                    .and("status").nin(TaskDto.STATUS_ERROR, TaskDto.STATUS_SCHEDULE_FAILED)
                    .and("agentId").is(oldAgent)
                    .and("taskRecordId").is("rec-old-0"));
            Update update = new Update().set("pingTime", System.currentTimeMillis());

            monitor.taskPingTimeUseHttp(query, update);

            assertTrue(logs.contains("WARN", "TaskHA event=ping_rejected reason=update_modifiedCount_zero, will stop task"),
                    "DAAS 收到 modifiedCount=0 必须记录 ping_rejected 告警日志");
            assertEquals(TerminalMode.INTERNAL_STOP, terminalRef.get(), "必须回调 TerminalMode.INTERNAL_STOP");
            assertTrue(stopInvoked.get(), "必须调用 stopTask.get() 本地自停");

            ScheduledExecutorService exec =
                    (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "executorService");
            assertNotNull(exec);
            assertTrue(exec.isShutdown(), "internalStop 必须关闭心跳线程池");

            // 红线 #12：TM 端状态与新 agentId 零覆写，且未调 Task/stopped
            assertEquals(0, stoppedApiHits.get(), "红线 #12：静默自停绝不得调用 TM Task/stopped");
            Map<String, Object> docAfter = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
            assertEquals(TaskDto.STATUS_RUNNING, docAfter.get("status"));
            assertEquals(newAgent, docAfter.get("agentId"));
            assertEquals("rec-new-1", docAfter.get("taskRecordId"));
        } finally {
            monitor.close();
            harness.tm().clearCustomEndpoints();
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.5-02 Cloud 模式下遭遇 modifiedCount=0 或超窗 HTTP 异常均保持运行不自停")
    void eng01_5_02_cloudModeKeepsRunningOnModifiedCountZeroAndHttpTimeoutError() throws Exception {
        HttpClientMongoOperator httpOp = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
        String taskId = harness.newObjectIdHex();
        Map<String, Object> tmTask = new LinkedHashMap<>();
        tmTask.put("_id", taskId);
        tmTask.put("name", "it-eng015-02-cloud");
        tmTask.put("status", TaskDto.STATUS_RUNNING);
        tmTask.put("agentId", "other-cloud-agent");
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, tmTask);

        TaskDto localTask = new TaskDto();
        localTask.setId(new ObjectId(taskId));
        localTask.setName("it-eng015-02-cloud");
        localTask.setAgentId(harness.runtime().getInstanceNo());

        AtomicBoolean stopInvoked = new AtomicBoolean(false);
        AtomicReference<TerminalMode> terminalRef = new AtomicReference<>();
        TaskPingTimeMonitor monitor = new TaskPingTimeMonitor(
                localTask,
                httpOp,
                new SupplierImpl<>(() -> {
                    stopInvoked.set(true);
                    return true;
                }),
                new ConsumerImpl<>(terminalRef::set));
        // 将 latestSuccessPingTime 回拨至远超 jobHeartTimeout，确保若是 DAAS 必自停
        ReflectionTestUtils.setField(monitor, "latestSuccessPingTime", System.currentTimeMillis() - 600_000L);

        try (LogCapture logs = LogCapture.start(TaskPingTimeMonitor.class)) {
            Stage6ALifecycleSupport.withAppType(AppType.DFS, () -> {
                Query mismatchQuery = new Query(where("_id").is(localTask.getId())
                        .and("agentId").is(localTask.getAgentId()));
                Update update = new Update().set("pingTime", System.currentTimeMillis());

                // 1. modifiedCount=0
                monitor.taskPingTimeUseHttp(mismatchQuery, update);
                assertTrue(logs.contains("WARN", "cloud task will keep running"),
                        "Cloud 模式收到 modifiedCount=0 应打印 cloud task will keep running");
                assertNull(terminalRef.get(), "Cloud 模式绝不得触发 INTERNAL_STOP");
                assertFalse(stopInvoked.get(), "Cloud 模式绝不得调用 stopTask.get()");

                // 2. HTTP 500 异常（且已远超 jobHeartTimeout）
                harness.tm().injectHttpFault("Task/update", 500, 1);
                try {
                    monitor.taskPingTimeUseHttp(mismatchQuery, update);
                } finally {
                    harness.tm().clearHttpFaults();
                }
                assertTrue(logs.contains("WARN", "ping_failed_cloud_keep_running"),
                        "Cloud 模式遭遇 HTTP 异常应打印 ping_failed_cloud_keep_running");
                assertNull(terminalRef.get(), "Cloud 模式遇 HTTP 异常绝不得触发 INTERNAL_STOP");
                assertFalse(stopInvoked.get(), "Cloud 模式遇 HTTP 异常绝不得调用 stopTask.get()");
            });
        } finally {
            monitor.close();
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
        }
    }
}
