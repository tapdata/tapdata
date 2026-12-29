package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.PDKExCode_10;
import io.tapdata.aspect.SkipErrorDataAspect;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.entity.aspect.AspectInterceptResult;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.exception.TapPdkWriteLengthEx;
import io.tapdata.exception.TapPdkWriteTypeEx;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.task.skiperrorevent.SkipErrorEventAspectTask;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * ENG-08.3 跳过计数 5s 定时落盘与停机窗口、重启恢复 Integer vs Long 强转缺陷、
 * 30s 主日志限频汇总与 {@code checkSkipByThrowable} 异常边界（MongoDB 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#150} 4 条 MongoDB 用例：
 * {@code ENG-08.3-07}、{@code ENG-08.3-08}、{@code ENG-08.3-09}、{@code ENG-08.3-10}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.3 跳过计数 5s 落盘、重启恢复 Long 缺陷、30s 限频日志与异常解包边界（MongoDB）")
class SkipErrorEventPersistenceMongoIT {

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
    @DisplayName("ENG-08.3-07 跳过计数 5s 定时落盘 attrs.skipErrorEvent 与停机窗口未 flush 边界")
    void eng08_3_07_periodic5sPersistAndOnStopNoFinalFlushBoundary() {
        // 场景 A：真 Mongo 源 -> Fake-PDK 目标端到端：跳过脏行后等待 >5s 定时周期自动落盘 attrs.skipErrorEvent
        EngineFeatureHarness.MongoToFakePdkPair pair = harness.mongoToFakePdkWithGate("skip_persist");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "ok_1"));
        pair.target().injectWriteErrorForRow("name", "PERSIST_BAD",
                new TapPdkWriteTypeEx("mongodb", "name", "INT", "PERSIST_BAD", new RuntimeException("bad type")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng083-07-persist-5s",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 10L, null);

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
        try {
            pair.target().awaitTargetRowCount(coll, 1L, Duration.ofSeconds(45));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "PERSIST_BAD"));
            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 3).append("name", "ok_3"));
            pair.target().awaitTargetRowCount(coll, 2L, Duration.ofSeconds(45));

            // 5s 周期内 EXECUTOR 检测到 lastStoreTimes < lastSkipTimes 持久化 attrs.skipErrorEvent
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(250), () -> {
                Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                return readPersistedCount(doc, coll, "skip") == 1L && readPersistedCount(doc, coll, "sync") >= 2L;
            }, "5s 定时落盘应把 skip=1 与 sync>=2 持久化到 Task.attrs.skipErrorEvent");
        } finally {
            harness.stopCleanly(taskId);
        }

        // 场景 B：onStop 未触发最终 flush 边界——跳过后在 5s 周期到来前立即 onStop，末段计数不会落盘
        String quickTaskId = harness.newObjectIdHex();
        TaskDto quickTask = new TaskDto();
        quickTask.setId(new ObjectId(quickTaskId));
        quickTask.setName("it-eng083-07-no-final-flush");
        quickTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        TaskDtoBuilder.configureSkipErrorEvent(
                quickTask, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 5L, null);
        Map<String, Object> quickDoc = harness.runtime().toMap(quickTask);
        quickDoc.put("_id", quickTaskId);
        quickDoc.put("status", TaskDto.STATUS_RUNNING);
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, quickDoc);

        SkipErrorEventAspectTask aspectTask = new SkipErrorEventAspectTask();
        aspectTask.setTask(quickTask);
        aspectTask.setLog(new io.tapdata.entity.logger.TapLog());
        aspectTask.onStart(new TaskStartAspect().task(quickTask));
        try {
            // 立即触发 1 次跳过，随后立刻 onStop（远早于 5s 下次 scheduleWithFixedDelay 周期）
            aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                    .tapTable(new TapTable("t_quick"))
                    .tapRecordEvents(List.of(insertEvent("t_quick", 1, "bad")))
                    .pdkMethodInvoker(PDKMethodInvoker.create())
                    .writeOneFunction(evts -> {
                        throw new TapPdkWriteTypeEx("mongodb", "name", "INT", "bad", new RuntimeException("quick bad"));
                    }));
        } finally {
            aspectTask.onStop(new TaskStopAspect());
        }
        Map<String, Object> afterStopDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, quickTaskId);
        assertEquals(0L, readPersistedCount(afterStopDoc, "t_quick", "skip"),
                "onStop 未触发最终 flush，跳过后 5s 内即停机末段计数不会落盘至 Task.attrs.skipErrorEvent");
        harness.tm().deleteById(EngineRuntime.TASK_COLLECTION, quickTaskId);
    }

    @Test
    @DisplayName("ENG-08.3-08 重启恢复 attrs.skipErrorEvent：Integer 正常续算 vs Long 强转 (int) 静默禁用缺陷回归")
    void eng08_3_08_restartRestoreIntegerWorksVsLongClassCastDisablesSkipDefect() {
        // 1. attrs.skipErrorEvent 计数值为 Integer 时重启准确还原 AtomicLong 并续算阈值（limit=3，已跳过 2 条 -> 仅可再跳 1 条，第 2 条失败）
        TaskDto intTask = new TaskDto();
        intTask.setId(new ObjectId());
        intTask.setName("it-eng083-08-int-restore");
        intTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        TaskDtoBuilder.configureSkipErrorEvent(
                intTask, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 3L, null);
        intTask.setAttrs(new LinkedHashMap<>(Map.of(
                TaskDto.ATTRS_SKIP_ERROR_EVENT,
                Map.of("t_restore", Map.of("sync", Integer.valueOf(10), "skip", Integer.valueOf(2))))));

        SkipErrorEventAspectTask intAspect = new SkipErrorEventAspectTask();
        intAspect.setTask(intTask);
        intAspect.setLog(new io.tapdata.entity.logger.TapLog());
        intAspect.onStart(new TaskStartAspect().task(intTask));
        try {
            PDKMethodInvoker invoker = PDKMethodInvoker.create();
            // 再跳第 3 条（2+1=3 <= 3）应成功跳过
            AspectInterceptResult third = intAspect.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                    .tapTable(new TapTable("t_restore"))
                    .tapRecordEvents(List.of(insertEvent("t_restore", 1, "bad3")))
                    .pdkMethodInvoker(invoker)
                    .writeOneFunction(evts -> {
                        throw new TapPdkWriteTypeEx("mongodb", "name", "INT", "bad3", new RuntimeException("bad3"));
                    }));
            assertNotNull(third);
            assertTrue(third.isIntercepted());

            // 第 4 条（3+1=4 > 3）应超限失败
            TapPdkWriteTypeEx fourthErr = new TapPdkWriteTypeEx("mongodb", "name", "INT", "bad4", new RuntimeException("bad4"));
            RuntimeException ex = assertThrows(RuntimeException.class,
                    () -> intAspect.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                            .tapTable(new TapTable("t_restore"))
                            .tapRecordEvents(List.of(insertEvent("t_restore", 2, "bad4")))
                            .pdkMethodInvoker(invoker)
                            .writeOneFunction(evts -> {
                                throw fourthErr;
                            })));
            assertSame(fourthErr, ex.getCause());
        } finally {
            intAspect.onStop(new TaskStopAspect());
        }

        // 2. attrs.skipErrorEvent 反序列化为 Long 时，SkipErrorEventAspectTask:188-189 `(int) subEn.getValue()` 抛 ClassCastException
        //    并被外层 catch 吞掉，导致跳过功能被静默禁用（打印 "Skip error event is not enable"）
        TaskDto longTask = new TaskDto();
        longTask.setId(new ObjectId());
        longTask.setName("it-eng083-08-long-restore");
        longTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        TaskDtoBuilder.configureSkipErrorEvent(
                longTask, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 10L, null);
        longTask.setAttrs(new LinkedHashMap<>(Map.of(
                TaskDto.ATTRS_SKIP_ERROR_EVENT,
                Map.of("t_long", Map.of("sync", Long.valueOf(3_000_000_000L), "skip", Long.valueOf(2L))))));

        Log mockLog = mock(Log.class);
        SkipErrorEventAspectTask longAspect = new SkipErrorEventAspectTask();
        longAspect.setTask(longTask);
        longAspect.setLog(mockLog);
        longAspect.onStart(new TaskStartAspect().task(longTask));
        try {
            // 实证确认外层 catch 记录了 "Skip error event is not enable" 且伴随 ClassCastException
            ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<Object> argCaptor = ArgumentCaptor.forClass(Object.class);
            ArgumentCaptor<Throwable> errCaptor = ArgumentCaptor.forClass(Throwable.class);
            verify(mockLog, times(1)).warn(msgCaptor.capture(), argCaptor.capture(), errCaptor.capture());
            assertTrue(msgCaptor.getValue().contains("Skip error event is not enable"));
            assertTrue(errCaptor.getValue() instanceof ClassCastException,
                    "Long 强转 (int) 必须触发 ClassCastException，实际=" + errCaptor.getValue());

            // Strict XFAIL 锁住本仓生产缺陷：正确行为应为正常恢复 64 位 Long 计数（含超过 Integer.MAX_VALUE 的 3_000_000_000L）并启用跳过切面
            AspectInterceptResult longRes = longAspect.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                    .tapTable(new TapTable("t_long"))
                    .tapRecordEvents(List.of(insertEvent("t_long", 1, "bad_after_long")))
                    .pdkMethodInvoker(PDKMethodInvoker.create())
                    .writeOneFunction(evts -> {
                        throw new TapPdkWriteTypeEx("mongodb", "name", "INT", "bad_after_long", new RuntimeException("bad"));
                    }));
            @SuppressWarnings("unchecked")
            Map<String, Map<String, AtomicLong>> syncAndSkipMap =
                    (Map<String, Map<String, AtomicLong>>) ReflectionTestUtils.getField(longAspect, "syncAndSkipMap");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#150/ENG-DEF-TBD-5D-4",
                    "SkipErrorEventAspectTask.java:188-189 对 Long 类型计数执行 (int) subEn.getValue() 引发 ClassCastException，被 onStart catch 吞掉并静默禁用跳过功能",
                    "ENG-DEF-TBD-5D-4 Long 计数重启恢复不应禁用跳过切面",
                    () -> {
                        assertNotNull(longRes, "ENG-DEF-TBD-5D-4 Long 计数重启恢复不应禁用跳过切面，实际返回 null");
                        assertTrue(longRes.isIntercepted());
                        assertNotNull(syncAndSkipMap);
                        Map<String, AtomicLong> restoredCounts = syncAndSkipMap.get("t_long");
                        assertNotNull(restoredCounts, "t_long 计数表应已从 attrs.skipErrorEvent 恢复");
                        assertEquals(3_000_000_000L, restoredCounts.get("sync").get(),
                                "超过 Integer.MAX_VALUE 的 Long 计数必须无损恢复为 3_000_000_000L，严禁误修为 intValue() 截断溢出");
                        assertEquals(3L, restoredCounts.get("skip").get(),
                                "恢复后原 skip=2L 再跳过 1 条应精确累加至 3L");
                    });
        } finally {
            longAspect.onStop(new TaskStopAspect());
        }
    }

    @Test
    @DisplayName("ENG-08.3-09 logSkipEvent 30s 主日志限频汇总与三类异常明细打印契约")
    void eng08_3_09_logSkipEvent30sMainLogThrottleAndThreeExceptionDataDetails() throws Exception {
        String taskId = harness.newObjectIdHex();
        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eng083-09-throttle-log");
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 10L, null);

        Log mockMainLog = mock(Log.class);
        SkipErrorEventAspectTask aspectTask = new SkipErrorEventAspectTask();
        aspectTask.setTask(task);
        aspectTask.setLog(mockMainLog);
        aspectTask.onStart(new TaskStartAspect().task(task));
        try {
            TapTable table = new TapTable("t_log");
            PDKMethodInvoker invoker = PDKMethodInvoker.create();

            // 1. 第 1 次跳过（TapPdkViolateUniqueEx 且 data != null）：触发 1 次主日志汇总 + 1 次 data 明细
            invokeSkipOnce(aspectTask, table, invoker, 1,
                    new TapPdkViolateUniqueEx("mongodb", "idx_u", "UNIQUE_PAYLOAD_1", "uk_1", new RuntimeException("dup1")));
            // 2. 紧接着 30s 内再次跳过 2 条：主日志被限频不再打印，但独立切分日志逐条完整记录
            invokeSkipOnce(aspectTask, table, invoker, 2,
                    new TapPdkWriteTypeEx("mongodb", "col_t", "INT", "TYPE_THROTTLED_2", new RuntimeException("type2")));
            invokeSkipOnce(aspectTask, table, invoker, 3,
                    new TapPdkWriteLengthEx("mongodb", "col_l", "VARCHAR(5)", "LEN_THROTTLED_3", new RuntimeException("len3")));

            ArgumentCaptor<String> tplCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<Object> valCaptor = ArgumentCaptor.forClass(Object.class);
            verify(mockMainLog, times(2)).warn(tplCaptor.capture(), valCaptor.capture());
            assertEquals("Skip error event counts:{}", tplCaptor.getAllValues().get(0));
            assertEquals(SkipErrorEventAspectTask.SKIP_ERROR_EVENT_DATA, tplCaptor.getAllValues().get(1));
            assertEquals("UNIQUE_PAYLOAD_1", valCaptor.getAllValues().get(1));

            // 3. 推进 nextPrintTimes 超过 30s 窗口，分别验证 TapPdkWriteTypeEx、TapPdkWriteLengthEx（data!=null）打印明细，
            //    而普通可跳 TapCodeException（非这三类）和 data==null 的异常不打印 SKIP_ERROR_EVENT_DATA
            ReflectionTestUtils.setField(aspectTask, "nextPrintTimes", 0L);
            invokeSkipOnce(aspectTask, table, invoker, 4,
                    new TapPdkWriteTypeEx("mongodb", "col_t", "INT", "TYPE_DATA_4", new RuntimeException("type4")));

            ReflectionTestUtils.setField(aspectTask, "nextPrintTimes", 0L);
            invokeSkipOnce(aspectTask, table, invoker, 5,
                    new TapPdkWriteLengthEx("mongodb", "col_l", "VARCHAR(5)", "LEN_DATA_5", new RuntimeException("len5")));

            ReflectionTestUtils.setField(aspectTask, "nextPrintTimes", 0L);
            invokeSkipOnce(aspectTask, table, invoker, 6,
                    new TapPdkWriteLengthEx("mongodb", "col_l", "VARCHAR(5)", null, new RuntimeException("null data")));

            ReflectionTestUtils.setField(aspectTask, "nextPrintTimes", 0L);
            invokeSkipOnce(aspectTask, table, invoker, 7,
                    new TapCodeException(PDKExCode_10.SKIPPABLE_DATA, "generic skippable without data field"));

            // 累计主日志 warn 次数：2 (第1次) + 2 (第4次) + 2 (第5次) + 1 (第6次 data==null 仅 counts) + 1 (第7次 仅 counts) = 8 次
            ArgumentCaptor<String> allTpls = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<Object> allVals = ArgumentCaptor.forClass(Object.class);
            verify(mockMainLog, times(8)).warn(allTpls.capture(), allVals.capture());
            assertTrue(allVals.getAllValues().contains("TYPE_DATA_4"));
            assertTrue(allVals.getAllValues().contains("LEN_DATA_5"));
            assertEquals(3L, allTpls.getAllValues().stream().filter(SkipErrorEventAspectTask.SKIP_ERROR_EVENT_DATA::equals).count(),
                    "仅三类异常且 data != null 时打印 Skip error event data:{}");

            // 4. 校验独立切分日志逐条完整记录全部 7 条被跳过事件（不受 30s 限频影响）
            Path splitLog = Path.of(System.getProperty("user.dir"), "logs", "jobs", taskId + "-skipErrorEvent.log");
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100), () -> {
                if (!Files.isRegularFile(splitLog)) {
                    return false;
                }
                try {
                    String content = Files.readString(splitLog, StandardCharsets.UTF_8);
                    long eventLines = content.lines().filter(l -> l.contains("task-" + taskId + " skip event:")).count();
                    return eventLines == 7L && content.contains("TYPE_THROTTLED_2") && content.contains("LEN_THROTTLED_3");
                } catch (Exception e) {
                    return false;
                }
            }, "切分日志必须逐条完整记录全部 7 条被跳过事件，含 30s 主日志限频期间的事件");
        } finally {
            aspectTask.onStop(new TaskStopAspect());
        }
    }

    @Test
    @DisplayName("ENG-08.3-10 checkSkipByThrowable 非顶层包装异常禁跳与顶层未注册错误码 NPE 边界")
    void eng08_3_10_checkSkipByThrowableNonTopLevelDeniedAndUnregisteredCodeNpeDefect() {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("it-eng083-10-throwable-check");
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 5L, null);

        SkipErrorEventAspectTask aspectTask = new SkipErrorEventAspectTask();
        aspectTask.setTask(task);
        aspectTask.setLog(new io.tapdata.entity.logger.TapLog());
        aspectTask.onStart(new TaskStartAspect().task(task));
        try {
            TapTable table = new TapTable("t_wrap");
            PDKMethodInvoker invoker = PDKMethodInvoker.create();

            // 1. 可跳 TapCodeException 被外层普通 RuntimeException 包装 -> checkSkipByThrowable 仅判顶层返回 false -> 不逐条降级直接重抛
            AtomicInteger writeCalls = new AtomicInteger(0);
            RuntimeException wrappedSkippable = new RuntimeException("outer wrapper",
                    new TapPdkWriteTypeEx("mongodb", "c", "INT", "v", new RuntimeException("inner")));
            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                            .tapTable(table)
                            .tapRecordEvents(List.of(insertEvent("t_wrap", 1, "a"), insertEvent("t_wrap", 2, "b")))
                            .pdkMethodInvoker(invoker)
                            .writeOneFunction(evts -> {
                                writeCalls.incrementAndGet();
                                throw wrappedSkippable;
                            })));
            assertSame(wrappedSkippable, thrown, "非顶层包装的可跳异常必须直接原样重抛");
            assertEquals(1, writeCalls.get(), "非顶层异常禁跳，绝不降级为逐条写（仅 1 次批量调用）");

            // 2. 顶层为未注册错误码（ErrorCodeConfig#getErrorCode 返回 null）：
            //    SkipErrorEventAspectTask.java:148 未判空 errorCode 直接 errorCode.isSkippable() 触发 NPE（对照 RetryUtils:85 已有判空）
            TapCodeException unregisteredCodeEx = new TapCodeException("UNREGISTERED_SKIP_CODE_888999", "unregistered");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#150/ENG-DEF-TBD-5D-5",
                    "SkipErrorEventAspectTask.java:144-151 checkSkipByThrowable 未判空 ErrorCodeConfig#getErrorCode 返回值，顶层未注册错误码时触发 NullPointerException 而非返回 false",
                    "NullPointerException",
                    () -> {
                        RuntimeException ex = assertThrows(TapCodeException.class,
                                () -> aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                                        .tapTable(table)
                                        .tapRecordEvents(List.of(insertEvent("t_wrap", 3, "c")))
                                        .pdkMethodInvoker(invoker)
                                        .writeOneFunction(evts -> {
                                            throw unregisteredCodeEx;
                                        })));
                        assertSame(unregisteredCodeEx, ex);
                    });
        } finally {
            aspectTask.onStop(new TaskStopAspect());
        }
    }

    private static void invokeSkipOnce(
            SkipErrorEventAspectTask aspectTask,
            TapTable table,
            PDKMethodInvoker invoker,
            int id,
            Throwable toThrow) {
        aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                .tapTable(table)
                .tapRecordEvents(List.of(insertEvent(table.getId(), id, "row_" + id)))
                .pdkMethodInvoker(invoker)
                .writeOneFunction(evts -> {
                    if (toThrow instanceof RuntimeException re) {
                        throw re;
                    }
                    throw new RuntimeException(toThrow);
                }));
    }

    private static long readPersistedCount(Map<String, Object> taskDoc, String table, String key) {
        if (taskDoc == null || !(taskDoc.get("attrs") instanceof Map<?, ?> attrs)) {
            return 0L;
        }
        Object rawSkip = attrs.get(TaskDto.ATTRS_SKIP_ERROR_EVENT);
        if (!(rawSkip instanceof Map<?, ?> skipMap)) {
            return 0L;
        }
        Object tbl = skipMap.get(table);
        if (!(tbl instanceof Map<?, ?> tblMap)) {
            return 0L;
        }
        Object val = tblMap.get(key);
        return val instanceof Number n ? n.longValue() : 0L;
    }

    private static TapInsertRecordEvent insertEvent(String table, int id, String name) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("_id", id);
        after.put("name", name);
        return TapInsertRecordEvent.create().table(table).after(after).referenceTime(System.currentTimeMillis());
    }

    private static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }
}
