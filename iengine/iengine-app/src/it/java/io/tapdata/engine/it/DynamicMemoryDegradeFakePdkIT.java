package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.data.batch.DynamicLinkedBlockingQueue;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustMemoryContext;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.DynamicAdjustResult;
import io.tapdata.flow.engine.V2.node.hazelcast.dynamicadjustmemory.impl.DynamicAdjustMemoryImpl;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-14.4（动态内存降级断点持久化与队列缩容防丢事件）Fake-PDK 零外库集成测试（2 条原子用例）：
 * <ol>
 *   <li>{@code ENG-12-04}：动态内存队列调整开关（{@code null} 默认关）、上游 {@code ramThreshold <= 0}
 *       30 KiB 默认值回退验证，并通过 Strict XFAIL 锁定 {@code DynamicAdjustMemoryImpl#calcQueueSize}
 *       除零及负系数生产缺陷（{@code TAP-14184} / {@code ENG-14.4-DEF-02}）；</li>
 *   <li>{@code ENG-14.4-05}：{@code DynamicLinkedBlockingQueue} 跨 100 项边界缩容迁移与超时轮询行为验证，
 *       通过 Strict XFAIL 锁定缩容守卫恒假及 {@code migrate()} 静默丢事件（{@code TAP-14183} / {@code ENG-14.4-DEF-01}）
 *       与 {@code poll(timeout, unit)} 阻塞 {@code take()}（{@code TAP-14182} / {@code ENG-14.4-DEF-03}），
 *       同时验证 Fake-PDK 大/小载荷端到端动态调整行级一致。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#205}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class DynamicMemoryDegradeFakePdkIT {

    @Test
    @DisplayName("ENG-12-04: 动态内存开关 null 默认关与 30 KiB 回退验证，并锁定 DynamicAdjustMemoryImpl 除零与负系数缺陷 (TAP-14184)")
    void shouldRespectDefaultOffAndFallbackThresholdAndLockDivideByZeroDefect() throws Exception {
        // 1. Fake-PDK 端到端验证：dynamicAdjustMemoryUsage=null 默认关闭，不启用动态内存调整
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            String nullOffTaskIdHex = h.newObjectIdHex();
            try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine", "job-file-log-" + nullOffTaskIdHex)) {
                EngineFeatureHarness.FakePdkPair nullOffPair = h.fakePdkToFakePdk("dm_null_off");
                String nullOffTable = nullOffPair.table();
                String largePayload = "X".repeat(36 * 1024);
                nullOffPair.source()
                        .seedBatchRow(nullOffTable, row(1, largePayload))
                        .seedBatchRow(nullOffTable, row(2, "small_row"));

                TaskDto nullOffTask = TaskDtoBuilder.buildMigrateTask(
                        nullOffTaskIdHex, "it-eng144-null-default-off",
                        nullOffPair.sourceSpec().id, nullOffPair.targetSpec().id,
                        List.of(nullOffTable));
                nullOffTask.setDynamicAdjustMemoryUsage(null);

                List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
                String nullOffTaskId = h.prepareAndStartCdc(nullOffPair, nullOffTask, fields);

                EngineRedLineAssertions.assertNodeRuntimeClass(
                        nullOffTaskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
                nullOffPair.target().awaitTargetRowCount(nullOffTable, 2, Duration.ofSeconds(30));
                assertEquals(largePayload, nullOffPair.target().targetRow(nullOffTable, 1).get("name"));

                // 增量写入验证
                nullOffPair.source().emitInsert(nullOffTable, row(3, "cdc_after_null_off"));
                nullOffPair.target().awaitTargetRowValue(nullOffTable, 3, "name", "cdc_after_null_off", Duration.ofSeconds(30));
                assertFalse(logs.contains("INFO", "Enable dynamic memory adjustment"),
                        "dynamicAdjustMemoryUsage=null 时应默认关闭动态内存调整，不应输出启用日志");
                h.stopCleanly(nullOffTaskId);
                EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
            }
        }

        // 2. Fake-PDK 端到端验证：dynamicAdjustMemoryUsage=true 且 ramThreshold<=0 时，
        //    HazelcastSourcePdkBaseNode#initDynamicAdjustMemory (L2235) 安全回退至 30 KiB 默认阈值
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            String fallbackTaskIdHex = h.newObjectIdHex();
            try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine", "job-file-log-" + fallbackTaskIdHex)) {
                EngineFeatureHarness.FakePdkPair fallbackPair = h.fakePdkToFakePdk("dm_fallback_30k");
                String fallbackTable = fallbackPair.table();
                // 单行约 40 KiB 字符串，在 Java UTF-16/Latin1 堆估算下超过 30 KiB 默认阈值，触发 DECREASE
                String over30KibPayload = "M".repeat(40 * 1024);
                for (int i = 1; i <= 5; i++) {
                    fallbackPair.source().seedBatchRow(fallbackTable, row(i, over30KibPayload));
                }

                TaskDto fallbackTask = TaskDtoBuilder.buildMigrateTask(
                        fallbackTaskIdHex, "it-eng144-fallback-30kib",
                        fallbackPair.sourceSpec().id, fallbackPair.targetSpec().id,
                        List.of(fallbackTable));
                fallbackTask.setDynamicAdjustMemoryUsage(true);
                fallbackTask.setDynamicAdjustMemoryThresholdByte(0L);
                fallbackTask.setDynamicAdjustMemorySampleRate(0D);

                List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
                String fallbackTaskId = h.prepareAndStartCdc(fallbackPair, fallbackTask, fields);

                EngineRedLineAssertions.assertNodeRuntimeClass(
                        fallbackTaskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
                fallbackPair.target().awaitTargetRowCount(fallbackTable, 5, Duration.ofSeconds(30));
                assertEquals(over30KibPayload, fallbackPair.target().targetRow(fallbackTable, 1).get("name"));
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                        () -> logs.contains("INFO", "Enable dynamic memory adjustment"),
                        "dynamicAdjustMemoryUsage=true 且阈值=0 回退 30 KiB 后应成功启用动态内存调整");

                fallbackPair.source().emitInsert(fallbackTable, row(6, "cdc_after_30k_fallback"));
                fallbackPair.target().awaitTargetRowValue(fallbackTable, 6, "name", "cdc_after_30k_fallback", Duration.ofSeconds(30));
                h.stopCleanly(fallbackTaskId);
                EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
            }
        }

        // 3. 直测 DynamicAdjustMemoryImpl#calcQueueSize：
        //    正常正阈值下超阈值返回 DECREASE 且系数 > 1，低于阈值返回 INCREASE
        List<TapEvent> sampleEvents = List.of(
                TapInsertRecordEvent.create().table("t_sample").after(row(1, "A".repeat(4096))),
                TapInsertRecordEvent.create().table("t_sample").after(row(2, "B".repeat(4096)))
        );
        DynamicAdjustMemoryImpl normalSvc = new DynamicAdjustMemoryImpl(
                DynamicAdjustMemoryContext.create().ramThreshold(1024L).sampleRate(1.0D));
        DynamicAdjustResult decreaseResult = normalSvc.calcQueueSize(sampleEvents, 1000);
        assertEquals(DynamicAdjustResult.Mode.DECREASE, decreaseResult.getMode(),
                "单行体积超过正阈值时应返回 DECREASE");
        assertTrue(decreaseResult.getCoefficient() > 1.0D,
                "DECREASE 系数应大于 1.0，实际=" + decreaseResult.getCoefficient());

        DynamicAdjustMemoryImpl highThresholdSvc = new DynamicAdjustMemoryImpl(
                DynamicAdjustMemoryContext.create().ramThreshold(1024L * 1024L).sampleRate(1.0D));
        DynamicAdjustResult increaseResult = highThresholdSvc.calcQueueSize(sampleEvents, 1000);
        assertEquals(DynamicAdjustResult.Mode.INCREASE, increaseResult.getMode(),
                "单行体积低于正阈值时应返回 INCREASE");

        // 4. Strict XFAIL 锁定生产缺陷 ENG-14.4-DEF-02 (TAP-14184)：
        //    DynamicAdjustMemoryImpl.java:L70-L72 未防护 ramThreshold <= 0，0 抛 ArithmeticException，负值返回负系数
        DynamicAdjustMemoryImpl zeroThresholdSvc = new DynamicAdjustMemoryImpl(
                DynamicAdjustMemoryContext.create().ramThreshold(0L).sampleRate(1.0D));
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14184",
                "DynamicAdjustMemoryImpl.java:L70-L72 缺少 ramThreshold<=0 守卫导致 ramThreshold=0 抛出 ArithmeticException 除零异常",
                "TAP-14184",
                () -> {
                    DynamicAdjustResult res = assertDoesNotThrow(
                            () -> zeroThresholdSvc.calcQueueSize(sampleEvents, 1000),
                            "TAP-14184: ramThreshold=0 不应抛出 ArithmeticException");
                    assertNotNull(res);
                });

        DynamicAdjustMemoryImpl negativeThresholdSvc = new DynamicAdjustMemoryImpl(
                DynamicAdjustMemoryContext.create().ramThreshold(-1024L).sampleRate(1.0D));
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14184",
                "DynamicAdjustMemoryImpl.java:L70-L72 缺少 ramThreshold<0 守卫导致返回负降级系数 coefficient<0",
                "TAP-14184",
                () -> {
                    DynamicAdjustResult res = negativeThresholdSvc.calcQueueSize(sampleEvents, 1000);
                    assertTrue(res.getCoefficient() >= 0D,
                            "TAP-14184: ramThreshold<0 时系数不应为负，实际=" + res.getCoefficient());
                });
    }

    @Test
    @DisplayName("ENG-14.4-05: 锁定 DynamicLinkedBlockingQueue 缩容静默丢事件 (TAP-14183) 与 poll 超时永久阻塞 (TAP-14182) 并验证 Fake-PDK 缩容一致")
    void shouldLockDynamicQueueShrinkSilentDropAndBlockingTimedPollDefects() throws Exception {
        // 1. 锁定 ENG-14.4-DEF-01 (TAP-14183)：
        //    DynamicLinkedBlockingQueue.java:L99 缩容守卫 `capacity >= newSize && capacity <= (newSize >> 1)` 恒假，
        //    且 L114-L121 migrate() 中 `if (!newQ.offer(e)) { //do nothing }` 溢出静默丢事件。
        //    跨越 MIN_CAPACITY=100 边界：初始容量 500，灌入 400 条，缩容到 changeTo(100, 2) -> 新队列容量仅 100。
        AtomicBoolean shrinkActive = new AtomicBoolean(true);
        DynamicLinkedBlockingQueue<Integer> shrinkQueue = new DynamicLinkedBlockingQueue<Integer>(500)
                .active(shrinkActive::get);
        final int totalOffered = 400;
        for (int i = 0; i < totalOffered; i++) {
            assertTrue(shrinkQueue.offer(i), "初始容量 500 应成功写入第 " + i + " 条元素");
        }
        assertEquals(totalOffered, shrinkQueue.size(), "缩容前队列应精确包含 400 条元素");

        // 触发跨 100 边界缩容：changeTo(100, 2) -> newQueue 容量 = (100 * 2) >> 1 = 100
        int returnedCap = shrinkQueue.changeTo(100, 2);
        assertEquals(100, returnedCap);

        // 等待后台 migrator 将旧队列排空（不裸写 Thread.sleep）
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(20),
                () -> shrinkQueue.size() <= 100,
                "等待 DynamicLinkedBlockingQueue 后台 migrate() 完成旧队列迁移");

        List<Integer> drained = new ArrayList<>();
        shrinkQueue.drain(drained, totalOffered, 50, TimeUnit.MILLISECONDS);
        shrinkActive.set(false);

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14183",
                "DynamicLinkedBlockingQueue.java:L99 缩容守卫条件恒假且 L114-L121 migrate() 队列满时静默丢弃溢出事件",
                "TAP-14183",
                () -> assertEquals(totalOffered, drained.size(),
                        "TAP-14183: 缩容前入队 " + totalOffered + " 条，迁移后仅剩 " + drained.size() + " 条，存在静默丢事件"));

        // 2. 锁定 ENG-14.4-DEF-03 (TAP-14182)：
        //    DynamicLinkedBlockingQueue.java:L145-L157 poll(timeout, unit) 在空队列时回落到阻塞 take()，无视超时永久挂起。
        AtomicBoolean pollActive = new AtomicBoolean(true);
        DynamicLinkedBlockingQueue<String> emptyQueue = new DynamicLinkedBlockingQueue<String>(200)
                .active(pollActive::get);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<String> pollResult = new AtomicReference<>("UNSET");
        AtomicBoolean wasInterrupted = new AtomicBoolean(false);

        Thread poller = new Thread(() -> {
            entered.countDown();
            try {
                pollResult.set(emptyQueue.poll(80, TimeUnit.MILLISECONDS));
            } catch (InterruptedException e) {
                wasInterrupted.set(true);
                Thread.currentThread().interrupt();
            } finally {
                finished.countDown();
            }
        }, "it-eng144-timed-poll-probe");
        poller.setDaemon(true);
        poller.start();

        assertTrue(entered.await(5, TimeUnit.SECONDS), "探测线程应已启动");
        boolean returnedWithinTimeout = finished.await(500, TimeUnit.MILLISECONDS);
        if (!returnedWithinTimeout) {
            pollActive.set(false);
            poller.interrupt();
            assertTrue(finished.await(5, TimeUnit.SECONDS), "中断后探测线程应及时退出");
        }

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14182",
                "DynamicLinkedBlockingQueue.java:L145-L157 poll(timeout,unit) 忽略超时回落至阻塞 h.queue.take()，且 L52 migrator 永不关闭",
                "TAP-14182",
                () -> {
                    assertTrue(returnedWithinTimeout,
                            "TAP-14182: poll(80ms) 在 500ms 内仍未返回，已退化为永久阻塞 take()");
                    assertFalse(wasInterrupted.get(), "TAP-14182: 正常超时返回不应依赖外部中断");
                    assertNull(pollResult.get(), "空队列超时 poll 应返回 null");
                });

        // 3. Fake-PDK 端到端动态缩容再扩容（多表大载荷 -> 小载荷）行级一致验证
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine")) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("dm_resize_e2e");
            String bigTable = pair.table() + "_big";
            String smallTable = pair.table() + "_small";
            pair.source().withDefaultTable(bigTable).withDefaultTable(smallTable);
            pair.target().withDefaultTable(bigTable).withDefaultTable(smallTable);

            String bigPayload = "P".repeat(4096);
            final int rowsPerTable = 120; // 跨 100 项边界
            for (int i = 1; i <= rowsPerTable; i++) {
                pair.source().seedBatchRow(bigTable, row(i, bigPayload + "_" + i));
                pair.source().seedBatchRow(smallTable, row(i, "s_" + i));
            }

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    h.newObjectIdHex(), "it-eng144-fakepdk-shrink-expand",
                    pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(bigTable, smallTable));
            task.setDynamicAdjustMemoryUsage(true);
            task.setDynamicAdjustMemoryThresholdByte(1024L);
            task.setDynamicAdjustMemorySampleRate(1.0D);

            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String taskId = h.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(bigTable, fields),
                            TaskFixture.TableModelSpec.table(smallTable, fields)));

            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourcePdkDataNode");
            pair.target().awaitTargetRowCount(bigTable, rowsPerTable, Duration.ofSeconds(45));
            pair.target().awaitTargetRowCount(smallTable, rowsPerTable, Duration.ofSeconds(45));

            for (int i = 1; i <= rowsPerTable; i++) {
                assertEquals(bigPayload + "_" + i, pair.target().targetRow(bigTable, i).get("name"),
                        "大载荷表第 " + i + " 行内容应完全一致");
                assertEquals("s_" + i, pair.target().targetRow(smallTable, i).get("name"),
                        "小载荷表第 " + i + " 行内容应完全一致");
            }

            // 增量写入双表验证动态调整后 CDC 通道正常
            pair.source().emitInsert(bigTable, row(1001, "cdc_big_ok"));
            pair.source().emitInsert(smallTable, row(1001, "cdc_small_ok"));
            pair.target().awaitTargetRowValue(bigTable, 1001, "name", "cdc_big_ok", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(smallTable, 1001, "name", "cdc_small_ok", Duration.ofSeconds(30));

            h.stopCleanly(taskId);
            EngineRedLineAssertions.assertNoUnexpectedErrors(logs);
        }
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
