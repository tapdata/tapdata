package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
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
    @DisplayName("ENG-03.1-02 CDC 事件 TapEvent.time == null 在普通路径与节流路径均触发强校验快败")
    void eng03_1_02_nullTapEventTimeFailsFastOnNormalAndThrottledPaths() {
        // 1. 普通路径（generateStreamReadConsumer:1284-1286）
        EngineFeatureHarness.FakePdkPair normalPair = harness.fakePdkToFakePdk("cdc02_nulltime_normal");
        String normalTable = normalPair.table();
        TaskDto normalTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng031-02-normal",
                normalPair.sourceSpec().id, normalPair.targetSpec().id, List.of(normalTable));
        String normalTaskId = harness.prepareAndStartCdc(
                normalPair, normalTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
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
        } finally {
            harness.stopIfRunning(normalTaskId);
        }

        // 2. 节流路径（generateStreamReadConsumer:1333-1335）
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
                .desiredVersion(1L)
                .phases(limits)
                .build();
        TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
        registry.openRuntime(
                new TaskRunKey("it-tenant", TaskDto.SYNC_TYPE_MIGRATE, throttleTaskIdHex, 1L), policy, true);
        String throttleTaskId = null;
        try {
            throttleTaskId = harness.prepareAndStartCdc(
                    throttlePair, throttleTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));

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
        } finally {
            try {
                harness.stopIfRunning(throttleTaskId);
            } finally {
                registry.closeRuntime(throttleTaskIdHex, true, "it-cleanup");
            }
        }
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
