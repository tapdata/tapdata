package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.ErrorEvent;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.PDKExCode_10;
import io.tapdata.aspect.SkipErrorDataAspect;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectInterceptResult;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.exception.TapPdkWriteLengthEx;
import io.tapdata.exception.TapPdkWriteTypeEx;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.task.skipError.ErrorMessageSkip;
import io.tapdata.task.skiperrorevent.SkipErrorEventAspectTask;
import io.tapdata.task.skiperrorevent.SplitFileLogger;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.message.SimpleMessage;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-08.3 错误事件跳过模块 3×2 模式矩阵、批写隔离降级、{@link SplitFileLogger} 切分日志与 {@link ErrorMessageSkip}（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#150} 8 条 Fake-PDK 用例：
 * {@code ENG-04-07}、{@code ENG-05-08}、{@code ENG-08.3-01} ~ {@code ENG-08.3-06}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.3 skip-error-event-module 3×2 模式、切分日志与 ErrorMessageSkip（Fake-PDK）")
class SkipErrorEventModesAndLoggerFakePdkIT {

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
    @DisplayName("ENG-04-07 批写单条可跳错隔离（正常行全落库、仅跳过坏行且后续哨兵继续）")
    void eng04_07_batchWriteIsolatesSingleBadRowPreservesGoodRowsAndSentinel() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("skip_iso");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "init_ok"));
        pair.target().injectWriteErrorForRow("name", "OVERFLOW_BAD_ROW",
                new TapPdkWriteLengthEx("fake-pdk", "name", "STRING(10)", "OVERFLOW_BAD_ROW", new RuntimeException("value too long")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng04-07-batch-iso",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 5L, null);

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            pair.target().awaitTargetRowCount(table, 1L, Duration.ofSeconds(30));

            // 单 CDC 批次混入 1 条溢出坏行 + 3 条正常行
            pair.source().emitInsertBatch(table, List.of(
                    row(2, "good_2"),
                    row(3, "OVERFLOW_BAD_ROW"),
                    row(4, "good_4"),
                    row(5, "good_5")));
            pair.target().awaitTargetRowCount(table, 4L, Duration.ofSeconds(30));

            // 后续哨兵事件继续流转，且任务未经历重启（streamReadInvocations == 1）
            pair.source().emitInsert(table, row(6, "sentinel_6"));
            pair.target().awaitTargetRowValue(table, 6, "name", "sentinel_6", Duration.ofSeconds(30));

            assertEquals(5L, pair.target().targetRowCount(table), "4 条正常行 + 1 条哨兵行应全部落库，仅坏行 id=3 被跳过");
            assertNull(pair.target().targetRow(table, 3), "坏行 id=3 必须被精准跳过不落库");
            assertEquals("good_2", pair.target().targetRow(table, 2).get("name"));
            assertEquals("good_4", pair.target().targetRow(table, 4).get("name"));
            assertEquals("good_5", pair.target().targetRow(table, 5).get("name"));
            assertEquals(1, pair.source().streamReadInvocations(), "坏行被跳过后流读不应反复重启");
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05-08 跳过异常事件模式（脏事件记录切分日志跳过且后续正常流不中断）")
    void eng05_08_skipErrorEventRecordsSplitLogAndKeepsStreamRunning() throws Exception {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("skip_stream");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "base"));
        pair.target().injectWriteErrorForRow("name", "DIRTY_TYPE_ROW",
                new TapPdkWriteTypeEx("fake-pdk", "name", "INT", "DIRTY_TYPE_ROW", new RuntimeException("invalid type")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng05-08-skip-dirty",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 3L, null);

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            pair.target().awaitTargetRowCount(table, 1L, Duration.ofSeconds(30));
            pair.source().emitInsert(table, row(2, "DIRTY_TYPE_ROW"));
            pair.source().emitInsert(table, row(3, "after_dirty_ok"));

            pair.target().awaitTargetRowValue(table, 3, "name", "after_dirty_ok", Duration.ofSeconds(30));
            assertNull(pair.target().targetRow(table, 2), "脏记录 id=2 必须被跳过");
            assertEquals(2L, pair.target().targetRowCount(table));
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));

            // 校验切分日志已记录跳过的脏事件
            Path splitLog = Path.of(System.getProperty("user.dir"), "logs", "jobs", taskId + "-skipErrorEvent.log");
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100), () -> {
                if (!Files.isRegularFile(splitLog)) {
                    return false;
                }
                try {
                    String text = Files.readString(splitLog, StandardCharsets.UTF_8);
                    return text.contains("task-" + taskId + " skip event:") && text.contains("DIRTY_TYPE_ROW");
                } catch (Exception e) {
                    return false;
                }
            }, "切分日志 " + splitLog + " 必须记录被跳过的脏事件详情");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.3-01 ErrorMode.Disable 与 skipErrorEvent=null 默认关闭拦截直抛异常")
    void eng08_3_01_disableAndNullConfigBypassAspectAndRethrowDirectly() {
        // 1. 切面级别直接验证 skipErrorEvent=null 与 ErrorMode.Disable 均返回 null 且 isEnableSkipErrorEvent()==false
        for (TaskDto.SkipErrorEvent cfg : new TaskDto.SkipErrorEvent[]{null, skipCfg(TaskDto.SkipErrorEvent.ErrorMode.Disable, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 10L, null)}) {
            SkipErrorEventAspectTask aspectTask = startAspectTask(new ObjectId(), cfg);
            try {
                PDKMethodInvoker invoker = PDKMethodInvoker.create();
                SkipErrorDataAspect aspect = new SkipErrorDataAspect()
                        .tapTable(new TapTable("t1"))
                        .tapRecordEvents(List.of(insertEvent("t1", 1, "bad")))
                        .pdkMethodInvoker(invoker)
                        .writeOneFunction(evts -> {
                            throw new TapCodeException(PDKExCode_10.WRITE_TYPE, "should not be invoked by aspect");
                        });
                AspectInterceptResult res = aspectTask.skipErrorDataNoeAspectHandle(aspect);
                assertNull(res, "关闭模式下 skipErrorDataNoeAspectHandle 必须返回 null");
                assertFalse(invoker.isEnableSkipErrorEvent(), "关闭模式下 isEnableSkipErrorEvent 必须为 false");
            } finally {
                aspectTask.onStop(new TaskStopAspect());
            }
        }

        // 2. 端到端 Fake-PDK 验证：ErrorMode.Disable 遇可跳错直接失败，不逐条降级且不落 attrs.skipErrorEvent
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("skip_disable");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "good_1"));
        pair.source().seedBatchRow(table, row(2, "BAD_DISABLE"));
        pair.target().injectWriteErrorForRow("name", "BAD_DISABLE",
                new TapPdkWriteLengthEx("fake-pdk", "name", "STRING(5)", "BAD_DISABLE", new RuntimeException("too long")));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng083-01-disable",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.Disable, TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));
        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.awaitTaskError(taskId, 45);
            assertEquals(0L, pair.target().targetRowCount(table), "Disable 模式遇批写错误不得降级逐条写入");
            Map<String, Object> taskDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            Object attrs = taskDoc != null ? taskDoc.get("attrs") : null;
            assertTrue(!(attrs instanceof Map<?, ?> m) || m.get(TaskDto.ATTRS_SKIP_ERROR_EVENT) == null,
                    "Disable 模式不得落盘 attrs.skipErrorEvent");
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.3-02 SkipData × SkipByLimit 阈值边界与先 addAndGet(1) 后判定计数核验")
    void eng08_3_02_skipDataByLimitBoundaryAndPreIncrementCount() {
        SkipErrorEventAspectTask aspectTask = startAspectTask(
                new ObjectId(),
                skipCfg(TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, 2L, null));
        try {
            TapTable table = new TapTable("t_limit");
            PDKMethodInvoker invoker = PDKMethodInvoker.create();
            List<TapRecordEvent> writtenOk = new ArrayList<>();
            List<TapRecordEvent> batch = List.of(
                    insertEvent("t_limit", 1, "OK_1"),
                    insertEvent("t_limit", 2, "BAD_1"),
                    insertEvent("t_limit", 3, "BAD_2"),
                    insertEvent("t_limit", 4, "OK_2"));

            // 首批 2 条坏行满足 limit=2 >= skipCounts(2) -> 全部跳过，2 条正常行写入成功
            SkipErrorDataAspect firstAspect = new SkipErrorDataAspect()
                    .tapTable(table)
                    .tapRecordEvents(batch)
                    .pdkMethodInvoker(invoker)
                    .writeOneFunction(evts -> {
                        for (TapRecordEvent e : evts) {
                            String name = String.valueOf(((TapInsertRecordEvent) e).getAfter().get("name"));
                            if (name.startsWith("BAD")) {
                                throw new TapPdkWriteTypeEx("fake-pdk", "name", "INT", name, new RuntimeException("bad " + name));
                            }
                        }
                        writtenOk.addAll(evts);
                        return null;
                    });
            AspectInterceptResult res = aspectTask.skipErrorDataNoeAspectHandle(firstAspect);
            assertNotNull(res);
            assertTrue(res.isIntercepted());
            assertTrue(invoker.isEnableSkipErrorEvent());
            assertEquals(2, writtenOk.size(), "2 条正常行应写入成功");
            assertEquals(2L, readMetric(aspectTask, "t_limit", "skip"));
            assertEquals(2L, readMetric(aspectTask, "t_limit", "sync"));

            // 第 3 条坏行超出 limit=2：抛出 RuntimeException(e2)，且 checkSkip 在判定前已执行 addAndGet(1) 使 skip=3
            TapPdkWriteTypeEx thirdErr = new TapPdkWriteTypeEx("fake-pdk", "name", "INT", "BAD_3", new RuntimeException("bad 3"));
            SkipErrorDataAspect exceedAspect = new SkipErrorDataAspect()
                    .tapTable(table)
                    .tapRecordEvents(List.of(insertEvent("t_limit", 5, "BAD_3")))
                    .pdkMethodInvoker(invoker)
                    .writeOneFunction(evts -> {
                        throw thirdErr;
                    });
            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> aspectTask.skipErrorDataNoeAspectHandle(exceedAspect));
            assertEquals(thirdErr, thrown.getCause(), "超限时必须抛出 RuntimeException(e2) 包装原始异常");
            assertEquals(3L, readMetric(aspectTask, "t_limit", "skip"),
                    "checkSkip 先执行 addAndGet(1) 再判定阈值，超限未跳过的第 3 条也被计入 skip=3");
        } finally {
            aspectTask.onStop(new TaskStopAspect());
        }
    }

    @Test
    @DisplayName("ENG-08.3-03 SkipData × SkipByRate 比例公式边界与 syncCounts=0 首条必败场景")
    void eng08_3_03_skipDataByRateFormulaAndZeroSyncFirstErrorFails() {
        // 场景 A：syncCounts=0, rate=50 -> 首条错 skip=1, rate = 1/(0+1) = 1.0 > 0.50 -> 拒跳直败
        SkipErrorEventAspectTask zeroSyncTask = startAspectTask(
                new ObjectId(),
                skipCfg(TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByRate, 0L, 50));
        try {
            TapPdkWriteTypeEx firstErr = new TapPdkWriteTypeEx("fake-pdk", "name", "INT", "BAD_FIRST", new RuntimeException("first"));
            SkipErrorDataAspect aspect = new SkipErrorDataAspect()
                    .tapTable(new TapTable("t_zero"))
                    .tapRecordEvents(List.of(insertEvent("t_zero", 1, "BAD_FIRST")))
                    .pdkMethodInvoker(PDKMethodInvoker.create())
                    .writeOneFunction(evts -> {
                        throw firstErr;
                    });
            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> zeroSyncTask.skipErrorDataNoeAspectHandle(aspect));
            assertEquals(firstErr, thrown.getCause(), "syncCounts=0 且 rate=50 时首条错比例=1.0 > 0.5 必须直败");
            assertEquals(1L, readMetric(zeroSyncTask, "t_zero", "skip"));
        } finally {
            zeroSyncTask.onStop(new TaskStopAspect());
        }

        // 场景 B：先写入 3 条正常行（sync=3），配置 rate=40（0.40）：
        //   第 1 条错：1/(3+1)=0.25 <= 0.40 -> 放行
        //   第 2 条错：2/(3+2)=0.40 <= 0.40 -> 放行（float 2f/5 == 0.40000000596... -> 用 rate=50 验证精确边界 1/4=0.25, 2/5=0.40, 3/6=0.50, 4/7=0.57>0.50）
        SkipErrorEventAspectTask rateTask = startAspectTask(
                new ObjectId(),
                skipCfg(TaskDto.SkipErrorEvent.ErrorMode.SkipData, TaskDto.SkipErrorEvent.LimitMode.SkipByRate, 0L, 50));
        try {
            TapTable table = new TapTable("t_rate");
            PDKMethodInvoker invoker = PDKMethodInvoker.create();

            // 预写入 3 条正常记录建立 syncCounts=3
            rateTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                    .tapTable(table)
                    .tapRecordEvents(List.of(insertEvent("t_rate", 1, "ok1"), insertEvent("t_rate", 2, "ok2"), insertEvent("t_rate", 3, "ok3")))
                    .pdkMethodInvoker(invoker)
                    .writeOneFunction(evts -> null));
            assertEquals(3L, readMetric(rateTask, "t_rate", "sync"));

            // 连续 3 条坏行：1/4=0.25, 2/5=0.40, 3/6=0.50 <= 0.50 全部跳过
            for (int i = 1; i <= 3; i++) {
                int idx = i;
                rateTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                        .tapTable(table)
                        .tapRecordEvents(List.of(insertEvent("t_rate", 10 + idx, "bad_" + idx)))
                        .pdkMethodInvoker(invoker)
                        .writeOneFunction(evts -> {
                            throw new TapPdkWriteTypeEx("fake-pdk", "name", "INT", "bad_" + idx, new RuntimeException("e" + idx));
                        }));
            }
            assertEquals(3L, readMetric(rateTask, "t_rate", "skip"));

            // 第 4 条坏行：4/(3+4)=0.5714 > 0.50 -> 超限抛错
            TapPdkWriteTypeEx fourthErr = new TapPdkWriteTypeEx("fake-pdk", "name", "INT", "bad_4", new RuntimeException("e4"));
            RuntimeException exceeded = assertThrows(RuntimeException.class,
                    () -> rateTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                            .tapTable(table)
                            .tapRecordEvents(List.of(insertEvent("t_rate", 14, "bad_4")))
                            .pdkMethodInvoker(invoker)
                            .writeOneFunction(evts -> {
                                throw fourthErr;
                            })));
            assertEquals(fourthErr, exceeded.getCause());
            assertEquals(4L, readMetric(rateTask, "t_rate", "skip"));
        } finally {
            rateTask.onStop(new TaskStopAspect());
        }
    }

    @Test
    @DisplayName("ENG-08.3-04 ErrorMode.SkipTable 强行覆写 SkipByLimit 且 limit=0L 的运行语义核验")
    void eng08_3_04_skipTableModeForcesLimitZeroAndFailsOnFirstError() {
        TaskDto.SkipErrorEvent cfg = skipCfg(
                TaskDto.SkipErrorEvent.ErrorMode.SkipTable,
                TaskDto.SkipErrorEvent.LimitMode.SkipByRate,
                999L,
                80);
        SkipErrorEventAspectTask aspectTask = startAspectTask(new ObjectId(), cfg);
        try {
            assertEquals(TaskDto.SkipErrorEvent.LimitMode.SkipByLimit, cfg.getLimitModeEnum(),
                    "SkipTable 在 onStart 必须强行将 limitMode 覆写为 SkipByLimit");
            assertEquals(0L, cfg.getLimit(), "SkipTable 在 onStart 必须强行将 limit 覆写为 0L");

            TapPdkWriteTypeEx firstErr = new TapPdkWriteTypeEx("fake-pdk", "name", "INT", "first_bad", new RuntimeException("bad"));
            PDKMethodInvoker invoker = PDKMethodInvoker.create();
            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> aspectTask.skipErrorDataNoeAspectHandle(new SkipErrorDataAspect()
                            .tapTable(new TapTable("t_skiptbl"))
                            .tapRecordEvents(List.of(insertEvent("t_skiptbl", 1, "first_bad")))
                            .pdkMethodInvoker(invoker)
                            .writeOneFunction(evts -> {
                                throw firstErr;
                            })));
            assertTrue(invoker.isEnableSkipErrorEvent(), "SkipTable 仍会激活切面并置 isEnableSkipErrorEvent=true");
            assertEquals(firstErr, thrown.getCause(), "limit=0L 时第 1 条可跳错因 0 >= 1 为假必须立即抛出 RuntimeException(e2)");
        } finally {
            aspectTask.onStop(new TaskStopAspect());
        }
    }

    @Test
    @DisplayName("ENG-08.3-05 SplitFileLogger 初始化门禁、按任务 MarkerFilter 隔离与 exit(R)/debug(Message) 缺陷回归")
    void eng08_3_05_splitFileLoggerInitGuardMarkerIsolationAndDefects(@TempDir Path tempDir) throws Exception {
        // 保存原静态配置以便测试完毕完全复原（不影响后续用例）
        Object origLoggerConfig = ReflectionTestUtils.getField(SplitFileLogger.class, "loggerConfig");
        Object origConfig = ReflectionTestUtils.getField(SplitFileLogger.class, "config");
        Object origRootPath = ReflectionTestUtils.getField(SplitFileLogger.class, "rootPath");
        try {
            // 1. 未调用 init() 时构造抛 IllegalStateException
            ReflectionTestUtils.setField(SplitFileLogger.class, "loggerConfig", null);
            LoggerContext logCtx = (LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
            logCtx.getConfiguration().removeLogger(SplitFileLogger.class.getName());
            logCtx.updateLoggers();
            IllegalStateException uninitEx = assertThrows(IllegalStateException.class,
                    () -> new SplitFileLogger(Level.INFO, "uninit-task"));
            assertTrue(uninitEx.getMessage().contains("Please call init before new instance"));

            // 2. 初始化到临时目录，并发创建双任务 logger，验证按 maker-{id}-skipErrorEvent 严格隔离不串写
            SplitFileLogger.init(tempDir.toString(), Level.DEBUG);
            LoggerConfig cfg = (LoggerConfig) ReflectionTestUtils.getField(SplitFileLogger.class, "loggerConfig");
            assertNotNull(cfg);

            String taskA = "taskA_" + new ObjectId().toHexString();
            String taskB = "taskB_" + new ObjectId().toHexString();
            SplitFileLogger loggerA = new SplitFileLogger(Level.DEBUG, taskA);
            SplitFileLogger loggerB = new SplitFileLogger(Level.DEBUG, taskB);
            try {
                assertTrue(cfg.getAppenders().containsKey("appender-" + taskA + "-skipErrorEvent"));
                assertTrue(cfg.getAppenders().containsKey("appender-" + taskB + "-skipErrorEvent"));

                loggerA.info("ALPHA_ONLY_MSG");
                loggerB.info("BETA_ONLY_MSG");

                // 验证 debug(Message) 漏传 marker 缺陷（SplitFileLogger.java:214-216）
                loggerA.debug((org.apache.logging.log4j.message.Message) new SimpleMessage("DEBUG_MSG_NO_MARKER_BUG"));
                loggerA.debug("DEBUG_STR_WITH_MARKER_OK");
            } finally {
                loggerA.close();
                loggerB.close();
            }

            // close() 后 appender 必须移除
            assertFalse(cfg.getAppenders().containsKey("appender-" + taskA + "-skipErrorEvent"),
                    "close() 后必须移除 appender-" + taskA + "-skipErrorEvent");
            assertFalse(cfg.getAppenders().containsKey("appender-" + taskB + "-skipErrorEvent"),
                    "close() 后必须移除 appender-" + taskB + "-skipErrorEvent");

            Path fileA = tempDir.resolve(taskA + "-skipErrorEvent.log");
            Path fileB = tempDir.resolve(taskB + "-skipErrorEvent.log");
            assertTrue(Files.isRegularFile(fileA));
            assertTrue(Files.isRegularFile(fileB));
            String contentA = Files.readString(fileA, StandardCharsets.UTF_8);
            String contentB = Files.readString(fileB, StandardCharsets.UTF_8);

            assertTrue(contentA.contains("ALPHA_ONLY_MSG"));
            assertFalse(contentA.contains("BETA_ONLY_MSG"), "任务 A 日志不得串入任务 B 的内容");
            assertTrue(contentB.contains("BETA_ONLY_MSG"));
            assertFalse(contentB.contains("ALPHA_ONLY_MSG"), "任务 B 日志不得串入任务 A 的内容");
            assertTrue(contentA.contains("DEBUG_STR_WITH_MARKER_OK"), "带 marker 的 debug(String) 应正常写入");

            // Strict XFAIL 1：SplitFileLogger#debug(Message) L214-216 漏传 marker 被 MarkerFilter DENY 丢弃
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#150/ENG-DEF-TBD-5D-3",
                    "SplitFileLogger.java:214-216 debug(Message) 调用 this.logger.debug(message) 漏传 this.marker，被 MarkerFilter DENY 导致该日志静默丢失",
                    "ENG-DEF-TBD-5D-3 debug(Message) 应落盘任务切分日志",
                    () -> assertTrue(contentA.contains("DEBUG_MSG_NO_MARKER_BUG"),
                            "ENG-DEF-TBD-5D-3 debug(Message) 应落盘任务切分日志，实际内容=" + contentA));

            // Strict XFAIL 2：SplitFileLogger#exit(R) L639-641 写为 return this.exit(result) 无限自递归抛 StackOverflowError
            SplitFileLogger exitProbe = new SplitFileLogger(Level.INFO, "exit_probe_" + new ObjectId().toHexString());
            try {
                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#150/ENG-DEF-TBD-5D-2",
                        "SplitFileLogger.java:639-641 exit(R result) 误写为 return this.exit(result) 而非 this.logger.exit(result)，调用即无限递归抛出 StackOverflowError",
                        "ENG-DEF-TBD-5D-2 SplitFileLogger#exit(R) 无限递归 StackOverflowError (fromExit=true)",
                        () -> {
                            try {
                                String ret = exitProbe.exit("ok");
                                assertEquals("ok", ret);
                            } catch (StackOverflowError soe) {
                                boolean fromExit = java.util.Arrays.stream(soe.getStackTrace())
                                        .anyMatch(f -> f.getClassName().endsWith("SplitFileLogger") && "exit".equals(f.getMethodName()));
                                throw new AssertionError(
                                        "ENG-DEF-TBD-5D-2 SplitFileLogger#exit(R) 无限递归 StackOverflowError (fromExit=" + fromExit + ")",
                                        soe);
                            }
                        });
            } finally {
                exitProbe.close();
            }
        } finally {
            ReflectionTestUtils.setField(SplitFileLogger.class, "loggerConfig", origLoggerConfig);
            ReflectionTestUtils.setField(SplitFileLogger.class, "config", origConfig);
            ReflectionTestUtils.setField(SplitFileLogger.class, "rootPath", origRootPath);
            if (origLoggerConfig instanceof LoggerConfig lc) {
                LoggerContext ctx = (LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
                ctx.getConfiguration().removeLogger(SplitFileLogger.class.getName());
                ctx.getConfiguration().addLogger(SplitFileLogger.class.getName(), lc);
                ctx.updateLoggers();
            }
        }
    }

    @Test
    @DisplayName("ENG-08.3-06 ErrorMessageSkip#match 与 removeHashCodeAndTime 匹配、无 @ 退化与短 hashCode 边界")
    void eng08_3_06_errorMessageSkipMatchAndRemoveHashCodeAndTimeBoundaries() {
        ErrorMessageSkip matcher = new ErrorMessageSkip();
        ErrorEvent seed = new ErrorEvent(
                "TapInsertRecordEvent@3f7a12bc {\"tableId\":\"orders\",\"time\":1700000001,\"type\":300}",
                "11001", "stack");

        // 1. 空列表 / null / 空白 code 或 message 返回 false
        assertFalse(matcher.match(null, seed));
        assertFalse(matcher.match(List.of(), seed));
        assertFalse(matcher.match(List.of(seed), null));
        assertFalse(matcher.match(List.of(seed), new ErrorEvent("   ", "11001", "")));
        assertFalse(matcher.match(List.of(seed), new ErrorEvent("msg", "  ", "")));

        // 2. 含 pkg@hexHash 与 JSON time 字段：不同对象 hashCode 与不同 time 仍精准判等
        ErrorEvent samePatternDifferentHashAndTime = new ErrorEvent(
                "TapInsertRecordEvent@99ee44aa {\"tableId\":\"orders\",\"time\":1799999999,\"type\":300}",
                "11001", "stack2");
        assertTrue(matcher.match(List.of(seed), samePatternDifferentHashAndTime),
                "不同对象 hashCode 与不同 time 字段在剥离后必须判为匹配");
        assertFalse(matcher.match(List.of(seed), new ErrorEvent(samePatternDifferentHashAndTime.getMessage(), "11002", "")),
                "错误码不同时必须返回 false");

        // 3. 无 @ 符号时 removeHashCodeAndTime 直接返回原串 -> 即使仅有 time 不同也判为不匹配
        ErrorEvent noAt1 = new ErrorEvent("{\"tableId\":\"orders\",\"time\":1700000001,\"type\":300}", "11001", "");
        ErrorEvent noAt2 = new ErrorEvent("{\"tableId\":\"orders\",\"time\":1700000002,\"type\":300}", "11001", "");
        assertFalse(matcher.match(List.of(noAt1), noAt2),
                "不含 '@' 时 removeHashCodeAndTime 直接返回原串，不剥离 time 字段导致判为不匹配");

        // 4. 短 hashCode（如 1 位 hex "a"）触发 message.replace(hashCode, "") 全局替换正文字符的边界核验
        ErrorEvent shortHash1 = new ErrorEvent("Obj@a body=banana", "11001", "");
        ErrorEvent shortHash2 = new ErrorEvent("Obj@f body=bnn", "11001", "");
        assertTrue(matcher.match(List.of(shortHash1), shortHash2),
                "短 hashCode 'a' 经 replace(\"a\",\"\") 误删正文 'banana' 全部 'a' 变成 'bnn' 导致与另一条消息碰撞");
    }

    private static SkipErrorEventAspectTask startAspectTask(ObjectId taskId, TaskDto.SkipErrorEvent cfg) {
        TaskDto task = new TaskDto();
        task.setId(taskId);
        task.setName("it-skip-aspect-" + taskId.toHexString());
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        task.setSkipErrorEvent(cfg);
        SkipErrorEventAspectTask aspectTask = new SkipErrorEventAspectTask();
        aspectTask.setTask(task);
        aspectTask.setLog(new io.tapdata.entity.logger.TapLog());
        aspectTask.onStart(new TaskStartAspect().task(task));
        return aspectTask;
    }

    private static TaskDto.SkipErrorEvent skipCfg(
            TaskDto.SkipErrorEvent.ErrorMode errorMode,
            TaskDto.SkipErrorEvent.LimitMode limitMode,
            Long limit,
            Integer rate) {
        TaskDto.SkipErrorEvent cfg = new TaskDto.SkipErrorEvent();
        cfg.setErrorMode(errorMode.name());
        cfg.setLimitMode(limitMode.name());
        cfg.setLimit(limit);
        cfg.setRate(rate);
        return cfg;
    }

    private static TapInsertRecordEvent insertEvent(String table, int id, String name) {
        return TapInsertRecordEvent.create()
                .table(table)
                .after(row(id, name))
                .referenceTime(System.currentTimeMillis());
    }

    @SuppressWarnings("unchecked")
    private static long readMetric(SkipErrorEventAspectTask task, String table, String type) {
        Map<String, Map<String, AtomicLong>> map =
                (Map<String, Map<String, AtomicLong>>) ReflectionTestUtils.getField(task, "syncAndSkipMap");
        if (map == null || !map.containsKey(table) || !map.get(table).containsKey(type)) {
            return 0L;
        }
        return map.get(table).get(type).get();
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
