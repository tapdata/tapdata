package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.taskmilestones.RetryLifeCycleAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.PDKMethod;
import io.tapdata.pdk.apis.functions.connection.ErrorHandleFunction;
import io.tapdata.pdk.apis.functions.connection.RetryOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.utils.RetryUtils;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-08.1 PostgreSQL 源/目标经 {@link CuttableLink}（{@code TcpResetProxy}）真实 TCP 断连自动重试、
 * 纯增量防全量鬼影（红线 #10）、断连期源端直写零丢失、全量瞬断续接、白名单覆盖 {@code ErrorHandleFunction}、
 * CDC 任务级重启与 {@code reset()} 独立计窗，以及 {@link RetryLifeCycleAspect} 生命周期回调核验（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#148} 6 条 PostgreSQL 用例：
 * {@code ENG-05-01}、{@code ENG-05-02}、{@code ENG-05-04}、{@code ENG-08.1-06}、{@code ENG-08.1-07}、{@code ENG-08.1-08}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.1 PG TCP 代理断连自动重试、全量瞬断续接、白名单与重试生命周期（PostgreSQL 真库）")
class FaultRetryTcpProxyPostgresIT {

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
    @DisplayName("ENG-05-01 纯增量源端 TCP 断连重试里程碑闭环与防全量鬼影（TAP-13270，红线 #10）")
    void eng05_01_pureCdcSourceTcpDisconnectRetryMilestoneLoopAndNoSnapshotGhost() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("r01_pure_cdc");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "preexisting_ignore");

        try (CuttableLink sourceLink = CuttableLink.wrap(pair.sourceSpec())) {
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(
                    harness.newObjectIdHex(), "it-eng05-01-pure-cdc-retry",
                    sourceLink.proxiedSpec().id, pair.targetSpec().id, List.of(table));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(3L);

            String taskId = harness.prepareAndStartCdc(
                    sourceLink.proxiedSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, simplePgFields())),
                    "pg-src-" + table);
            try {
                // 确认纯增量链路通畅、未搬运历史行 id=1，且 syncProgress 已刷新出真实 PG WAL LSN（避免断连重连时 offsetValue 仍为 null）
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "before_cut");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "before_cut"), Duration.ofSeconds(60));
                assertNull(pair.targetJdbc().queryRowByPk(table, "id", 1), "纯增量不得全量同步预置历史行");
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                        () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId) != null,
                        "纯增量首条事件同步后 syncProgress 必须刷新出非空 PG LSN");

                // 切断源端 PG TCP 代理，等待复制连接确已断连并进入重试里程碑（避免远端 walsender 尚未收到 RST 的半关闭竞态）
                sourceLink.cut();
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                    for (Map<String, Object> snap : harness.tm().getMilestoneSnapshots(taskId)) {
                        if (snap.get("CDC") instanceof Map<?, ?> cdc
                                && Boolean.TRUE.equals(cdc.get("retrying"))
                                && cdc.get("retryTimes") instanceof Number n && n.longValue() >= 1L) {
                            return true;
                        }
                    }
                    return false;
                }, "源端 TCP 断连后 CDC 里程碑必须上报 retrying=true 且 retryTimes>=1");

                // 在确认断连重试期内直写源库，随后恢复代理并验证 CDC 里程碑退出 retrying 且故障期与恢复后变更均落目标 PG
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "queued_during_cut");
                sourceLink.restore();
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                    Map<String, Object> latest = harness.tm().getLatestMilestone(taskId);
                    if (latest == null || !(latest.get("CDC") instanceof Map<?, ?> cdc)) {
                        return false;
                    }
                    boolean notRetrying = !Boolean.TRUE.equals(cdc.get("retrying"));
                    boolean statusOk = "FINISH".equals(String.valueOf(cdc.get("status")))
                            || "RUNNING".equals(String.valueOf(cdc.get("status")));
                    return notRetrying && statusOk;
                }, "恢复后 CDC 里程碑必须退出 retrying=true 并收敛至正常状态");

                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 4, "after_restore");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "queued_during_cut"), Duration.ofSeconds(90));
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 4, Map.of("name", "after_restore"), Duration.ofSeconds(90));

                // 红线 #10：审计全生命周期所有里程碑快照，0 次闪现 SNAPSHOT=RUNNING
                EngineRedLineAssertions.assertPureCdcNoSnapshotGhost(harness.tm(), taskId);
                for (Map<String, Object> snap : harness.tm().getMilestoneSnapshots(taskId)) {
                    assertFalse(snap.containsKey("SNAPSHOT"),
                            "纯增量全生命周期 attrs.milestone 不得残留 SNAPSHOT 键，实际=" + snap);
                }
            } finally {
                sourceLink.restore();
                stopAndCleanupPg(taskId, pair, table);
            }
        }
    }

    @Test
    @DisplayName("ENG-05-02 源端临时网络故障自动重试恢复且故障期间源端排队变更零丢失")
    void eng05_02_sourceTransientNetworkFaultRecoversWithZeroLostQueuedChanges() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("r02_src_zero_loss");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "init_1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "init_2");

        try (CuttableLink sourceLink = CuttableLink.wrap(pair.sourceSpec())) {
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng05-02-src-zero-loss",
                    sourceLink.proxiedSpec().id, pair.targetSpec().id, List.of(table));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(3L);

            String taskId = harness.prepareAndStartCdc(
                    sourceLink.proxiedSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, simplePgFields())),
                    "pg-src-" + table);
            try {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2L, Duration.ofSeconds(60));

                // 切断源端代理同时直连源 PG 执行混合 DML（5 Insert + 1 Update + 1 Delete）
                sourceLink.cut();
                for (int i = 10; i < 15; i++) {
                    pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", i, "cut_ins_" + i);
                }
                pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "init_1_updated_during_cut", 1);
                pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

                // 等待源端真正检测到断连并进入重试态
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                    Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                    boolean retryFlag = doc != null && TaskDto.RETRY_STATUS_RUNNING.equals(doc.get("functionRetryStatus"));
                    boolean msRetrying = harness.tm().getMilestoneSnapshots(taskId).stream()
                            .anyMatch(s -> s.get("CDC") instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("retrying")));
                    return retryFlag || msRetrying;
                }, "断源链路后应进入重试态");

                // 恢复链路并追加恢复后哨兵，校验故障期所有 DML 100% 补达目标 PG
                sourceLink.restore();
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 99, "post_restore_sentinel");

                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 99,
                        Map.of("name", "post_restore_sentinel"), Duration.ofSeconds(90));
                assertEquals(7L, pair.targetJdbc().count(table), "目标 PG 应精确收敛为 1(upd)+5(ins)+1(sentinel)=7 行");
                assertEquals("init_1_updated_during_cut", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
                assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "故障期 DELETE id=2 必须补达目标");
                for (int i = 10; i < 15; i++) {
                    assertEquals("cut_ins_" + i, pair.targetJdbc().queryRowByPk(table, "id", i).get("name"),
                            "故障期 INSERT id=" + i + " 不得丢失");
                }
            } finally {
                sourceLink.restore();
                stopAndCleanupPg(taskId, pair, table);
            }
        }
    }

    @Test
    @DisplayName("ENG-05-04 全量读中途源端瞬断自动重试无缝续接完成全量")
    void eng05_04_snapshotMidFlightSourceDisconnectAutoRetriesAndCompletesExactly() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("r04_snap_cut");
        String table = pair.table();
        int totalRows = 300;
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" (id, name) SELECT g, 'snap_row_' || g FROM generate_series(1, " + totalRows + ") AS g");

        try (CuttableLink sourceLink = CuttableLink.wrap(pair.sourceSpec())) {
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng05-04-snap-mid-cut",
                    sourceLink.proxiedSpec().id, pair.targetSpec().id, List.of(table));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(3L);
            TaskDtoBuilder.configureBatchAndConcurrency(task, 20, 20, 150L, 1, 1);

            TaskFixture.prepareCustom(harness.runtime(), task,
                    List.of(sourceLink.proxiedSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(table, simplePgFields()))));

            String taskId = harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            try {
                // 等待目标表已经建好并开始写入首几批，立刻切断源端代理制造全量读中途瞬断
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(50), () -> {
                    try {
                        return pair.targetJdbc().tableExists(table) && pair.targetJdbc().count(table) > 0L;
                    } catch (SQLException e) {
                        return false;
                    }
                }, "等待全量开始写入目标 PG");

                long countAtCut = pair.targetJdbc().count(table);
                sourceLink.cut();
                // 保持短暂断连直到确认代理已断开所有活跃连接或任务状态仍未终结
                ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(100),
                        () -> sourceLink.isCut(),
                        "源端代理应处于断连态");
                // 等待 1.5s 后恢复链路，让全量自动重试续接（使用 ItAwait 配合时钟推进，零 Thread.sleep）
                long resumeAt = System.currentTimeMillis() + 1_500L;
                ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(100),
                        () -> System.currentTimeMillis() >= resumeAt,
                        "等待瞬断窗口结束");
                sourceLink.restore();

                // 全量必须自动重试续接完成至 complete，且目标精确 300 行逐行一致
                harness.runtime().awaitTaskStatus(taskId, 120, TaskDto.STATUS_COMPLETE);
                assertEquals((long) totalRows, pair.targetJdbc().count(table),
                        "全量中途瞬断（切时已写 " + countAtCut + " 行）重试续接后必须完整写入全部 " + totalRows + " 行");
                assertEquals("snap_row_1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
                assertEquals("snap_row_" + totalRows, pair.targetJdbc().queryRowByPk(table, "id", totalRows).get("name"));
            } finally {
                sourceLink.restore();
                stopAndCleanupPg(taskId, pair, table);
            }
        }
    }

    @Test
    @DisplayName("ENG-08.1-06 RetryUtils#autoRetry 默认可重试异常白名单覆盖 ErrorHandleFunction 拒绝决策并执行 beforeRetryMethod")
    void eng08_1_06_defaultRetryWhitelistOverridesErrorHandleFalseAndRunsBeforeRetryMethod() {
        List<Throwable> whitelisted = List.of(
                new IOException("pg socket reset"),
                new SQLRecoverableException("pg recoverable connection error", "08006"),
                new SQLTimeoutException("pg statement timeout", "57014"),
                new RuntimeException("wrapped sql timeout", new SQLTimeoutException("nested timeout")));

        for (Throwable ex : whitelisted) {
            AtomicInteger attempts = new AtomicInteger(0);
            AtomicInteger beforeRetryCount = new AtomicInteger(0);
            ConnectorNode node = mockNodeWithErrorHandle((ctx, method, err) ->
                    RetryOptions.create().needRetry(false).beforeRetryMethod(beforeRetryCount::incrementAndGet));

            PDKMethodInvoker invoker = PDKMethodInvoker.create()
                    .retryTimes(2)
                    .retryPeriodSeconds(1)
                    .runnable(() -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw ex;
                        }
                    });
            RetryUtils.autoRetry(node, PDKMethod.TARGET_WRITE_RECORD, invoker);
            assertEquals(2, attempts.get(),
                    "白名单异常 " + ex.getClass().getSimpleName() + " 必须覆盖 ErrorHandleFunction(needRetry=false) 强制重试");
            assertEquals(1, beforeRetryCount.get(),
                    "白名单覆盖强制重试后仍必须在下次尝试前执行 RetryOptions#beforeRetryMethod");
        }

        // 负向对照：非白名单普通异常遵守 ErrorHandleFunction(needRetry=false) 立即抛错且不调 beforeRetryMethod
        AtomicInteger nonWhitelistAttempts = new AtomicInteger(0);
        AtomicInteger nonWhitelistBeforeRetry = new AtomicInteger(0);
        ConnectorNode denyNode = mockNodeWithErrorHandle((ctx, method, err) ->
                RetryOptions.create().needRetry(false).beforeRetryMethod(nonWhitelistBeforeRetry::incrementAndGet));
        PDKMethodInvoker denyInvoker = PDKMethodInvoker.create()
                .retryTimes(2)
                .retryPeriodSeconds(1)
                .runnable(() -> {
                    nonWhitelistAttempts.incrementAndGet();
                    throw new IllegalStateException("non-whitelisted business failure");
                });
        assertThrows(RuntimeException.class, () -> RetryUtils.autoRetry(denyNode, PDKMethod.TARGET_WRITE_RECORD, denyInvoker));
        assertEquals(1, nonWhitelistAttempts.get(), "非白名单异常必须遵守 ErrorHandleFunction(needRetry=false) 0 次重试");
        assertEquals(0, nonWhitelistBeforeRetry.get());
    }

    @Test
    @DisplayName("ENG-08.1-07 全量+增量任务进入 CDC（含有效 streamOffset）后任务级重启与 reset() 独立计窗")
    void eng08_1_07_initialPlusCdcTaskRetryRestartAndResetIndependentWindow() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("r07_task_retry");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "snap_1");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng081-07-cdc-task-retry",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(2L);

        String taskId = harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));
            // 写入首条 CDC 事件确保 syncProgress 持久化 syncStage=CDC 且含非空 PG streamOffset
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "cdc_2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "cdc_2"), Duration.ofSeconds(60));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId) != null,
                    "全量+增量进 CDC 后 MockTM attrs.syncProgress 必须持久化非空 PG streamOffset");

            // 1. 验证真实任务 TaskRetryService.start() 后 canTaskRetry() 返回 true，并经 errorOrStopTask 自动 sendStartTask 重启恢复
            TaskRetryService retryService = TaskRetryFactory.getInstance().getTaskRetryService(taskId).orElse(null);
            assertNotNull(retryService);
            retryService.start();
            Long firstWindowStart = retryService.getStartRetryTimeMs();
            Long firstWindowEnd = retryService.getEndRetryTimeMs();
            assertNotNull(firstWindowStart);
            assertNotNull(firstWindowEnd);
            assertTrue(retryService.canTaskRetry().isCanRetry(),
                    "已进 CDC 且含有效 streamOffset 时 TaskRetryService#canTaskRetry 必须返回 true");

            // 模拟当前运行中 TaskClient 失败进入 errorOrStopTask 自动重启链路
            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            TaskClient<TaskDto> originalClient = scheduler.getTaskClientMap().get(taskId);
            assertNotNull(originalClient);
            originalClient.terminalMode(TerminalMode.ERROR);
            originalClient.stop();
            scheduler.errorOrStopTask();

            // 等待调度器经 sendStartTask 重新拉起新 TaskClient 并继续同步 PG 增量
            ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(250), () -> {
                TaskClient<TaskDto> cur = scheduler.getTaskClientMap().get(taskId);
                return cur != null && cur != originalClient && cur.isRunning();
            }, "errorOrStopTask 在 canTaskRetry==true 时必须通过 sendStartTask 自动拉起新 TaskClient");

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "after_task_restart");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3,
                    Map.of("name", "after_task_restart"), Duration.ofSeconds(90));

            // 2. 验证 reset() 清空 startRetryTimeMs/endRetryTimeMs 后，二次故障按全新独立窗口计时
            retryService.reset();
            assertNull(retryService.getStartRetryTimeMs(), "reset() 必须清空 startRetryTimeMs");
            assertNull(retryService.getEndRetryTimeMs(), "reset() 必须清空 endRetryTimeMs");

            long waitNextMs = firstWindowStart + 20L;
            ItAwait.awaitUntil(Duration.ofSeconds(2), Duration.ofMillis(5),
                    () -> System.currentTimeMillis() >= waitNextMs,
                    "推进系统时钟确保新窗口时间戳严格大于旧窗口");
            retryService.start();
            assertNotNull(retryService.getStartRetryTimeMs());
            assertTrue(retryService.getStartRetryTimeMs() > firstWindowStart,
                    "二次故障启动重试必须开启全新计窗，first=" + firstWindowStart + ", second=" + retryService.getStartRetryTimeMs());
            assertTrue(retryService.getEndRetryTimeMs() > firstWindowEnd);
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-08.1-08 同步重试期 RetryLifeCycleAspect 生命周期回调与 [Auto Retry] 日志字段核验")
    void eng08_1_08_syncRetryLifeCycleAspectCallbacksAndAutoRetryLogFields() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("r08_aspect_log");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "seed_1");

        List<RetryLifeCycleAspect> observedAspects = new CopyOnWriteArrayList<>();
        AspectObserver<io.tapdata.entity.aspect.Aspect> observer = aspect -> {
            if (aspect instanceof RetryLifeCycleAspect r) {
                observedAspects.add(r);
            }
        };
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        aspectManager.registerObserver(RetryLifeCycleAspect.class, 100, observer, true);

        String preAllocatedTaskId = harness.newObjectIdHex();
        try (CuttableLink targetLink = CuttableLink.wrap(pair.targetSpec());
             LogCapture taskFileLogs = LogCapture.startByNames("job-file-log-" + preAllocatedTaskId)) {
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    preAllocatedTaskId, "it-eng081-08-aspect-log",
                    pair.sourceSpec().id, targetLink.proxiedSpec().id, List.of(table));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(2L);

            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), targetLink.proxiedSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(table, simplePgFields())),
                    "pg-src-" + table);
            try {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));

                // 切断目标 PG 代理触发同步写重试
                targetLink.cut();
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "retry_trigger");

                // 等待捕获 retrying=true 的 RetryLifeCycleAspect
                RetryLifeCycleAspect retryingAspect = ItAwait.awaitValue(Duration.ofSeconds(60), Duration.ofMillis(100), () -> {
                    for (RetryLifeCycleAspect a : observedAspects) {
                        if (a.isRetrying() && taskId.equals(taskIdOf(a))) {
                            return a;
                        }
                    }
                    return null;
                }, a -> a != null, "PG 目标断连必须触发 retrying=true 的 RetryLifeCycleAspect 回调");

                assertTrue(retryingAspect.getRetryTimes() != null && retryingAspect.getRetryTimes() >= 1L);
                assertTrue(retryingAspect.getTotalRetries() != null && retryingAspect.getTotalRetries() >= 1L);
                assertTrue(retryingAspect.getStartRetryTs() != null && retryingAspect.getStartRetryTs() > 0L);
                assertNotNull(retryingAspect.getNextRetryTs(), "retrying=true 时 nextRetryTs 必须非空");
                assertNotNull(retryingAspect.getRetryOp(), "retrying=true 时 retryOp 必须非空");

                // 恢复目标 PG 代理，等待重试成功回调（retrying=false, success=true, endRetryTs!=null）
                targetLink.restore();
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2,
                        Map.of("name", "retry_trigger"), Duration.ofSeconds(90));

                RetryLifeCycleAspect successAspect = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(100), () -> {
                    for (RetryLifeCycleAspect a : observedAspects) {
                        if (!a.isRetrying() && Boolean.TRUE.equals(a.getSuccess()) && taskId.equals(taskIdOf(a))) {
                            return a;
                        }
                    }
                    return null;
                }, a -> a != null, "PG 恢复后必须触发 retrying=false, success=true 的 RetryLifeCycleAspect");
                assertNotNull(successAspect.getEndRetryTs(), "重试成功后 endRetryTs 必须非空");

                // 验证任务日志完整记录 "[Auto Retry] Method (...) retry succeed"（经 HazelcastPdkBaseNode:149 logListener.info -> obsLogger.trace）
                // 以及 MonitoringLogs 中的 "[Auto Retry] Method (" 与 "Retry operation ... success"
                taskFileLogs.awaitContains("retry succeed", Duration.ofSeconds(30));
                assertTrue(taskFileLogs.contains("[Auto Retry] Method ("),
                        "任务日志必须记录 \"[Auto Retry] Method (...) retry succeed\"");
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                    boolean sawAutoRetry = false;
                    boolean sawOpSuccess = false;
                    for (Map<String, Object> logDoc : harness.tm().getMonitoringLogs(taskId)) {
                        String text = String.valueOf(logDoc.get("message"));
                        if (text.contains("[Auto Retry] Method (")) {
                            sawAutoRetry = true;
                        }
                        if (text.contains("Retry operation") && text.contains("success")) {
                            sawOpSuccess = true;
                        }
                    }
                    return sawAutoRetry && sawOpSuccess;
                }, "MonitoringLogs 必须记录 [Auto Retry] 触发与 Retry operation success");

                // 恢复后 functionRetryStatus 清理为 none 无状态残留
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                    Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
                    return doc != null && TaskDto.RETRY_STATUS_NONE.equals(doc.get("functionRetryStatus"));
                }, "重试成功后 functionRetryStatus 必须清为 none");
            } finally {
                targetLink.restore();
                stopAndCleanupPg(taskId, pair, table);
            }
        } finally {
            aspectManager.unregisterObserver(RetryLifeCycleAspect.class, observer);
        }
    }

    private static String taskIdOf(RetryLifeCycleAspect aspect) {
        if (aspect.getDataProcessorContext() == null || aspect.getDataProcessorContext().getTaskDto() == null
                || aspect.getDataProcessorContext().getTaskDto().getId() == null) {
            return null;
        }
        return aspect.getDataProcessorContext().getTaskDto().getId().toHexString();
    }

    private static ConnectorNode mockNodeWithErrorHandle(ErrorHandleFunction errorHandleFunction) {
        ConnectorNode node = mock(ConnectorNode.class);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportErrorHandleFunction(errorHandleFunction);
        when(node.getConnectorFunctions()).thenReturn(funcs);
        when(node.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        return node;
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static void stopAndCleanupPg(String taskId, EngineFeatureHarness.DbPair pair, String... tables) {
        try {
            harness.stopIfRunning(taskId);
        } finally {
            for (String t : tables) {
                pair.sourceJdbc().dropTableIfExists(t);
                pair.targetJdbc().dropTableIfExists(t);
            }
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
        }
    }

    private static List<Field> simplePgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        return List.of(id, name);
    }
}
