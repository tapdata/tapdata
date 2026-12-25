package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-03.1 基础 CDC 异常守卫（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-03.1-01}、{@code ENG-03.1-02} 共 2 条零外库用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-03.1 缺 streamRead 快败与 TapEvent.time==null 双路径强校验（Fake-PDK 零外库）")
class BasicCdcAndPkChangeFakePdkIT {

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
    @DisplayName("ENG-03.1-01 源连接器缺失全部 streamRead 函数时快速失败抛 NodeException")
    void eng03_1_01_missingAllStreamReadFunctionsFailsFastWithNodeException() {
        String prevDisabled = System.getProperty(FakePdkConnector.DISABLED_CAPS_PROP);
        System.setProperty(FakePdkConnector.DISABLED_CAPS_PROP, "streamRead,streamReadOneByOne");
        try {
            EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("cdc01_nostream");
            String table = pair.table();
            pair.source().seedBatchRow(table, row(1, "snapshot_only"));

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng031-01-nostream",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskFixture.prepareCustom(
                    harness.runtime(),
                    task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID,
                            List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));

            String taskId = harness.runtime().submitTask(task);
            try {
                harness.awaitTaskError(taskId, 60);
                List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                String errText = String.valueOf(errors);
                assertTrue(errText.contains("PDK node does not support stream read"),
                        "缺全部 streamRead 函数应抛出包含 'PDK node does not support stream read' 的 NodeException，实际=" + errText);
                assertEquals(0, pair.source().streamReadInvocations());
                assertEquals(0, pair.source().streamReadOneByOneInvocations());
            } finally {
                harness.stopIfRunning(taskId);
            }
        } finally {
            restoreProp(FakePdkConnector.DISABLED_CAPS_PROP, prevDisabled);
        }
    }

    @Test
    @DisplayName("ENG-03.1-02 CDC 事件 TapEvent.time == null 在普通路径(L1285)与节流路径(L1334)分别触发强校验快败")
    void eng03_1_02_nullTapEventTimeFailsFastOnNormalAndThrottledPaths() {
        TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();

        // 1. 普通路径（generateStreamReadConsumer:1284-1286，resolveThrottleRuntime()==null）
        EngineFeatureHarness.FakePdkPair normalPair = harness.fakePdkToFakePdk("cdc02_nulltime_normal");
        String normalTable = normalPair.table();
        TaskDto normalTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng031-02-normal",
                normalPair.sourceSpec().id, normalPair.targetSpec().id, List.of(normalTable));
        String normalTaskId = harness.prepareAndStartCdc(
                normalPair, normalTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            // 默认 migrate 任务启动时会建立 epoch=0 计量 runtime；关闭后使 resolveThrottleRuntime() 返回 null，真实命中普通路径 L1285
            registry.closeRuntime(normalTaskId, true, "it-normal-path-without-throttle-runtime");
            assertNull(registry.getActive(normalTaskId), "普通路径对照必须无 active throttle runtime");

            normalPair.source().emitInsert(normalTable, row(1, "healthy_normal"));
            normalPair.target().awaitTargetRowCount(normalTable, 1L, Duration.ofSeconds(20));

            TapInsertRecordEvent nullTimeNormal = TapInsertRecordEvent.create()
                    .table(normalTable)
                    .after(row(2, "bad_null_time"))
                    .referenceTime(System.currentTimeMillis());
            nullTimeNormal.setTime(null);
            normalPair.source().emitRawEvent(nullTimeNormal);

            harness.awaitTaskError(normalTaskId, 60);
            String normalErr = String.valueOf(harness.awaitErrorEvents(normalTaskId, Duration.ofSeconds(15)));
            assertTrue(normalErr.contains("Invalid TapEvent, `TapEvent.time` should be NonNUll"),
                    "普通路径 TapEvent.time==null 应抛精确强校验异常，实际=" + normalErr);
            String normalStackEvidence = awaitErrorStackEvidence(normalTaskId, "HazelcastSourcePdkDataNode.java:");
            assertTrue(normalStackEvidence.contains("HazelcastSourcePdkDataNode.java:1285"),
                    "普通路径必须真实命中 HazelcastSourcePdkDataNode.java:1285，实际堆栈=" + normalStackEvidence);
            assertFalse(normalStackEvidence.contains("HazelcastSourcePdkDataNode.java:1334"),
                    "普通路径严禁落入节流路径 HazelcastSourcePdkDataNode.java:1334，实际堆栈=" + normalStackEvidence);
        } finally {
            harness.stopIfRunning(normalTaskId);
        }

        // 2. 节流路径（generateStreamReadConsumer:1333-1335，经 task.attrs + MockTM.ThrottleMock 由启动流程真实建立受保护限速 runtime）
        harness.tm().enableThrottleMock();
        EngineFeatureHarness.FakePdkPair throttlePair = harness.fakePdkToFakePdk("cdc02_nulltime_throttle");
        String throttleTable = throttlePair.table();
        String throttleTaskIdHex = harness.newObjectIdHex();
        TaskDto throttleTask = TaskDtoBuilder.buildMigrateTask(
                throttleTaskIdHex, "it-eng031-02-throttle",
                throttlePair.sourceSpec().id, throttlePair.targetSpec().id, List.of(throttleTable));

        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                .enabled(true)
                .eventsPerSec(100L)
                .bytesPerSec(10_000_000L)
                .build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("it-tenant")
                .taskKind(TaskDto.SYNC_TYPE_MIGRATE)
                .taskId(throttleTaskIdHex)
                .desiredVersion(3L)
                .phases(limits)
                .build();
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("throttlePolicy", policy);
        attrs.put("throttleRunEpoch", 7L);
        attrs.put("throttleProtected", true);
        throttleTask.setAttrs(attrs);

        String throttleTaskId = null;
        try {
            throttleTaskId = harness.prepareAndStartCdc(
                    throttlePair, throttleTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));

            TaskThrottleRuntime activeRuntime = registry.getActive(throttleTaskId);
            assertNotNull(activeRuntime, "启动流程应根据 task.attrs 建立 active throttle runtime");
            assertEquals(7L, activeRuntime.getRunKey().getRunEpoch(),
                    "activeRuntime epoch 应等于 task.attrs.throttleRunEpoch=7，未被覆盖为默认 0");
            assertTrue(activeRuntime.isProtectedRun(), "activeRuntime 应为受保护限速模式 protectedRun=true");
            assertNotNull(activeRuntime.getLatestPolicyDto(), "activeRuntime 应加载 task.attrs.throttlePolicy");
            assertEquals(3L, activeRuntime.getLatestPolicyDto().getDesiredVersion());
            assertTrue(activeRuntime.getController().isPhaseEnabled(ThrottlePhase.CDC),
                    "activeRuntime CDC 限速策略必须处于生效态");

            throttlePair.source().emitInsert(throttleTable, row(10, "healthy_throttled"));
            throttlePair.target().awaitTargetRowCount(throttleTable, 1L, Duration.ofSeconds(20));

            TapInsertRecordEvent nullTimeThrottled = TapInsertRecordEvent.create()
                    .table(throttleTable)
                    .after(row(11, "bad_null_time_throttled"))
                    .referenceTime(System.currentTimeMillis());
            nullTimeThrottled.setTime(null);
            throttlePair.source().emitRawEvent(nullTimeThrottled);

            harness.awaitTaskError(throttleTaskId, 60);
            String throttleErr = String.valueOf(harness.awaitErrorEvents(throttleTaskId, Duration.ofSeconds(15)));
            assertTrue(throttleErr.contains("Invalid TapEvent, `TapEvent.time` should be NonNUll"),
                    "节流路径 TapEvent.time==null 应抛精确强校验异常，实际=" + throttleErr);
            String throttleStackEvidence = awaitErrorStackEvidence(throttleTaskId, "HazelcastSourcePdkDataNode.java:");
            assertTrue(throttleStackEvidence.contains("HazelcastSourcePdkDataNode.java:1334"),
                    "节流路径必须真实命中 HazelcastSourcePdkDataNode.java:1334，实际堆栈=" + throttleStackEvidence);
            assertFalse(throttleStackEvidence.contains("HazelcastSourcePdkDataNode.java:1285"),
                    "节流路径严禁落入普通路径 HazelcastSourcePdkDataNode.java:1285，实际堆栈=" + throttleStackEvidence);
        } finally {
            try {
                harness.stopIfRunning(throttleTaskId);
            } finally {
                registry.closeRuntime(throttleTaskIdHex, true, "it-cleanup");
                harness.tm().clearCustomEndpoints();
            }
        }
    }

    private static String awaitErrorStackEvidence(String taskId, String marker) {
        ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                () -> collectErrorAndLogText(taskId).contains(marker),
                "等待任务 " + taskId + " 上报包含 " + marker + " 的错误堆栈日志");
        return collectErrorAndLogText(taskId);
    }

    private static String collectErrorAndLogText(String taskId) {
        return String.valueOf(harness.tm().getErrorEvents(taskId))
                + "\n" + String.valueOf(harness.tm().getMonitoringLogs(taskId));
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static void restoreProp(String key, String prev) {
        if (prev == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, prev);
        }
    }
}
