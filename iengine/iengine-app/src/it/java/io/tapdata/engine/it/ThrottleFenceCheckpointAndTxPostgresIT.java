package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.node.hazelcast.data.HazelcastTaskTarget;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryService;
import io.tapdata.flow.engine.V2.throttle.AgentMemoryBudgetPool;
import io.tapdata.flow.engine.V2.throttle.TaskRunKey;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntime;
import io.tapdata.flow.engine.V2.throttle.TaskThrottleRuntimeRegistry;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.FlushOffsetFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionBeginFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionCommitFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionRollbackFunction;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-15.4 {@code saveToSnapshot} 双点位 {@code beforeCheckpointPersist} 拦截与 {@code runEpoch}/{@code agentId} 拼接、
 * PG exactly-once 事务开启前围栏与关闭取消（{@code cancelRetry}）、阻塞写期间切代防脏写提交缺陷回归，
 * 以及预准入围栏与调度器跳过本地重试停机（PostgreSQL 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#210} 4 条 PostgreSQL 用例：
 * {@code ENG-15.4-08}、{@code ENG-15.4-09}、{@code ENG-15.4-10}、{@code ENG-15.4-11}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-15.4 runEpoch 断点双点位拦截与 PG 事务防双写围栏（PostgreSQL 真库）")
class ThrottleFenceCheckpointAndTxPostgresIT {

    private static EngineFeatureHarness harness;
    private TaskThrottleRuntimeRegistry originalRegistry;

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

    @AfterEach
    void restoreRegistry() {
        if (originalRegistry != null) {
            TaskThrottleRuntimeRegistry.setInstanceForTest(originalRegistry);
            originalRegistry = null;
        }
        harness.tm().clearCustomEndpoints();
    }

    private TaskThrottleRuntimeRegistry installIsolatedRegistry(String agentId) {
        if (originalRegistry == null) {
            originalRegistry = TaskThrottleRuntimeRegistry.getInstance();
        }
        TaskThrottleRuntimeRegistry custom = new TaskThrottleRuntimeRegistry(
                new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        custom.setAgentId(agentId);
        TaskThrottleRuntimeRegistry.setInstanceForTest(custom);
        return custom;
    }

    @Test
    @DisplayName("ENG-15.4-08 saveToSnapshot 双点位 beforeCheckpointPersist 拦截与 runEpoch/agentId 参数拼接")
    void eng15_4_08_saveToSnapshotDualCheckpointFenceAndEpochQueryParams() throws Throwable {
        TaskThrottleRuntimeRegistry reg = installIsolatedRegistry("agent/pg 08");
        ObjectId oid = new ObjectId();
        String taskId = oid.toHexString();
        TaskDto task = new TaskDto();
        task.setId(oid);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);

        ClientMongoOperator mockOp = mock(ClientMongoOperator.class);
        DataProcessorContext ctx = DataProcessorContext.newBuilder().withTaskDto(task).build();

        // 构造带 FlushOffsetFunction 的 HazelcastTargetPdkBaseNode 测试夹具
        HazelcastTargetPdkBaseNode pdkNode = mock(HazelcastTargetPdkBaseNode.class);
        ReflectionTestUtils.setField(pdkNode, "dataProcessorContext", ctx);
        ReflectionTestUtils.setField(pdkNode, "clientMongoOperator", mockOp);
        ReflectionTestUtils.setField(pdkNode, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(pdkNode, "saveSnapshotLock", new Object());
        ReflectionTestUtils.setField(pdkNode, "flushOffset", new AtomicBoolean(true));
        ReflectionTestUtils.setField(pdkNode, "uploadDagService", new AtomicBoolean(false));

        SyncProgress sp = new SyncProgress();
        sp.setSyncStage("CDC");
        sp.setStreamOffsetObj(Map.of("lsn", 100L));
        ReflectionTestUtils.setField(pdkNode, "syncProgressMap", Map.of("src-1,tgt-1", sp));

        AtomicBoolean fenceDuringFlush = new AtomicBoolean(false);
        AtomicReference<TaskThrottleRuntime> runtimeRef = new AtomicReference<>();
        ConnectorNode srcConnNode = mock(ConnectorNode.class);
        ConnectorFunctions srcFuncs = new ConnectorFunctions();
        srcFuncs.supportFlushOffsetFunction((c, offset) -> {
            if (fenceDuringFlush.get() && runtimeRef.get() != null) {
                runtimeRef.get().markFenced("Fenced right after flushOffset");
            }
        });
        when(srcConnNode.getConnectorFunctions()).thenReturn(srcFuncs);
        Map<String, ConnectorNode> sourceMap = new ConcurrentHashMap<>();
        sourceMap.put("src-1", srcConnNode);
        ReflectionTestUtils.setField(pdkNode, "sourceConnectorNodeMap", sourceMap);
        doCallRealMethod().when(pdkNode).saveToSnapshot();

        // 1. 正常受保护运行态（runEpoch=12）：collection URL 必须附加 runEpoch=12 与 URL 编码后的 agentId
        TaskThrottleRuntime rt = reg.openRuntime(new TaskRunKey("t1", "sync", taskId, 12L), null, true);
        runtimeRef.set(rt);

        assertTrue(pdkNode.saveToSnapshot(), "未围栏受保护运行态保存断点必须成功");
        ArgumentCaptor<String> colCaptor = ArgumentCaptor.forClass(String.class);
        verify(mockOp, times(1)).insertOne(any(), colCaptor.capture());
        assertEquals("Task/syncProgress/" + taskId + "?runEpoch=12&agentId=agent%2Fpg+08", colCaptor.getValue(),
                "受保护运行态写断点必须精确拼接 runEpoch 与 URLEncoded agentId");

        // 2. 第 2 点位（flushOffset 后、insertOne 前）触发 markFenced → L2348 返回 false 且阻断 insertOne
        ReflectionTestUtils.setField(pdkNode, "flushOffset", new AtomicBoolean(true));
        fenceDuringFlush.set(true);
        assertFalse(pdkNode.saveToSnapshot(), "flushOffset 期间被围栏时第 2 点位 beforeCheckpointPersist 必须返回 false");
        verify(mockOp, times(1)).insertOne(any(), anyString());

        // 3. 第 1 点位（flushOffset 前）已 fenced → L2329 直接返回 false，连 flushOffset 都不再执行
        fenceDuringFlush.set(false);
        ReflectionTestUtils.setField(pdkNode, "flushOffset", new AtomicBoolean(true));
        assertFalse(pdkNode.saveToSnapshot(), "flushOffset 前已围栏时第 1 点位 beforeCheckpointPersist 必须返回 false");
        verify(mockOp, times(1)).insertOne(any(), anyString());

        // 4. 覆盖 HazelcastTaskTarget#saveToSnapshot (L559-578) 同样拼接 runEpoch/agentId 并在围栏后阻断
        ClientMongoOperator legacyOp = mock(ClientMongoOperator.class);
        HazelcastTaskTarget legacyTarget = mock(HazelcastTaskTarget.class);
        ReflectionTestUtils.setField(legacyTarget, "dataProcessorContext", ctx);
        ReflectionTestUtils.setField(legacyTarget, "clientMongoOperator", legacyOp);
        ReflectionTestUtils.setField(legacyTarget, "syncProgressMap", Map.of("src-1,tgt-1", sp));
        doCallRealMethod().when(legacyTarget).saveToSnapshot();

        assertFalse(legacyTarget.saveToSnapshot(), "HazelcastTaskTarget 在运行态已围栏时必须返回 false 阻断写断点");
        verify(legacyOp, never()).insertOne(any(), anyString());

        TaskThrottleRuntime freshRt = reg.openRuntime(new TaskRunKey("t1", "sync", taskId, 13L), null, true);
        assertFalse(freshRt.isFenced());
        assertTrue(legacyTarget.saveToSnapshot(), "HazelcastTaskTarget 在未围栏新代次必须成功保存");
        ArgumentCaptor<String> legacyCol = ArgumentCaptor.forClass(String.class);
        verify(legacyOp, times(1)).insertOne(any(), legacyCol.capture());
        assertEquals("Task/syncProgress/" + taskId + "?runEpoch=13&agentId=agent%2Fpg+08", legacyCol.getValue());
    }

    @Test
    @DisplayName("ENG-15.4-09 PG exactly-once 事务开启前围栏与关闭取消（cancelRetry 防重试泄漏且 PG 不开启事务）")
    void eng15_4_09_pgExactlyOnceBeforeTxBeginFencedAndClosedCancelRetryWithoutStartingPgTx() throws Exception {
        TaskThrottleRuntimeRegistry reg = installIsolatedRegistry("agent-pg-09");
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_fence_09");
        String table = pair.table();
        String cacheTable = EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE;
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

        try {
            // 1. Fenced 分支：进入事务前 activeRuntime.isFenced()==true → cancelRetry + errorHandle + 抛 ThrottleRunFencedException，PG 不开事务
            AtomicInteger txBegins1 = new AtomicInteger(0);
            AtomicReference<Throwable> errorHandled1 = new AtomicReference<>();
            String taskId1 = harness.newObjectIdHex();
            TaskThrottleRuntime rt1 = reg.openRuntime(new TaskRunKey("t1", "sync", taskId1, 4L), null, true);
            rt1.markFenced("Reassigned before tx begin");

            PDKMethodInvoker invoker1 = PDKMethodInvoker.create().retryTimes(5).retryPeriodSeconds(5);
            HazelcastTargetPdkDataNode node1 = buildPgExactlyOnceNode(
                    taskId1, table, pair.targetSpec(), txBegins1, null, null, null, errorHandled1, invoker1);

            List<TapEvent> events1 = List.of(TapInsertRecordEvent.create().table(table).after(Map.of("id", 10, "name", "blocked_fenced")));
            List<TapdataEvent> tdEvents1 = List.of(buildExactlyOnceTapdataEvent(table, "eo-id-10", "node-tgt"));

            RuntimeException thrown1 = assertThrows(RuntimeException.class,
                    () -> invokeWriteRecordExactlyOnce(node1, events1, tdEvents1));
            assertTrue(hasCause(thrown1, TaskThrottleRuntime.ThrottleRunFencedException.class),
                    "围栏状态必须抛出 ThrottleRunFencedException，实际=" + thrown1);
            assertEquals(0, txBegins1.get(), "围栏拦截必须在 transactionBegin() 之前生效，PG 不得开启事务");
            assertNotNull(errorHandled1.get(), "围栏拦截必须调用 errorHandle");
            assertInstanceOf(TaskThrottleRuntime.ThrottleRunFencedException.class, errorHandled1.get());
            assertEquals(0L, invoker1.getRetryTimes(), "围栏拦截必须调用 pdkMethodInvoker.cancelRetry() 归零重试次数");
            assertEquals(0L, pair.targetJdbc().count(table), "PG 目标表绝不得写入任何行");

            // 2. Closed 分支：resolve 拿到活跃 runtime 后并发关停（trackActiveTargetWriter 时 closed=true）→ cancelRetry + 抛 ThrottleWriteCancelledException，PG 不开事务
            AtomicInteger txBegins2 = new AtomicInteger(0);
            String taskId2 = harness.newObjectIdHex();
            TaskThrottleRuntime realRt2 = reg.openRuntime(new TaskRunKey("t1", "sync", taskId2, 5L), null, true);
            TaskThrottleRuntime spyRt2 = spy(realRt2);
            doAnswer(inv -> {
                TaskThrottleRuntime.ActiveWriterHandle handle = (TaskThrottleRuntime.ActiveWriterHandle) inv.callRealMethod();
                spyRt2.shutdownAndBuildStopEvidence("agent-pg-09", true, "concurrent stopping before txBegin");
                return handle;
            }).when(spyRt2).trackActiveTargetWriter(anyString());
            @SuppressWarnings("unchecked")
            Map<String, TaskThrottleRuntime> activeMap =
                    (Map<String, TaskThrottleRuntime>) ReflectionTestUtils.getField(reg, "activeRuntimes");
            assertNotNull(activeMap);
            activeMap.put(taskId2, spyRt2);

            PDKMethodInvoker invoker2 = PDKMethodInvoker.create().retryTimes(5).retryPeriodSeconds(5);
            HazelcastTargetPdkDataNode node2 = buildPgExactlyOnceNode(
                    taskId2, table, pair.targetSpec(), txBegins2, null, null, null, new AtomicReference<>(), invoker2);

            List<TapEvent> events2 = List.of(TapInsertRecordEvent.create().table(table).after(Map.of("id", 11, "name", "blocked_closed")));
            List<TapdataEvent> tdEvents2 = List.of(buildExactlyOnceTapdataEvent(table, "eo-id-11", "node-tgt"));

            RuntimeException thrown2 = assertThrows(RuntimeException.class,
                    () -> invokeWriteRecordExactlyOnce(node2, events2, tdEvents2));
            assertTrue(hasCause(thrown2, TaskThrottleRuntime.ThrottleWriteCancelledException.class),
                    "关闭状态必须抛出 ThrottleWriteCancelledException，实际=" + thrown2);
            assertEquals(0, txBegins2.get(), "关闭取消必须在 transactionBegin() 之前生效，PG 不得开启事务");
            assertEquals(0L, invoker2.getRetryTimes(), "关闭取消必须调用 pdkMethodInvoker.cancelRetry() 归零重试次数");
            assertEquals(0L, pair.targetJdbc().count(table));
        } finally {
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-15.4-10 PG 事务提交前复查 fence 缺陷回归：阻塞写期间切代防旧 runEpoch 脏写提交")
    void eng15_4_10_midTxFenceBeforeCommitMustPreventStaleEpochDirtyCommitInRealPg() throws Exception {
        TaskThrottleRuntimeRegistry reg = installIsolatedRegistry("agent-pg-10");
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("eo_midtx_10");
        String table = pair.table();
        String tgtUrl = pgJdbcUrl(pair.targetSpec());
        String tgtUser = String.valueOf(pair.targetSpec().config.get("user"));
        String tgtPwd = String.valueOf(pair.targetSpec().config.get("password"));

        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

        String taskId = harness.newObjectIdHex();
        TaskThrottleRuntime rt = reg.openRuntime(new TaskRunKey("t1", "sync", taskId, 9L), null, true);

        // 铁律 #4：使用同步哨兵（CountDownLatch）精准确保 markFenced 发生在事务开启后、processEvents 阻塞中、transactionCommit 前！
        CountDownLatch insideProcessEvents = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        AtomicInteger txBegins = new AtomicInteger(0);
        AtomicInteger txCommits = new AtomicInteger(0);
        AtomicInteger txRollbacks = new AtomicInteger(0);

        try (Connection realPgConn = DriverManager.getConnection(tgtUrl, tgtUser, tgtPwd)) {
            realPgConn.setAutoCommit(false);

            HazelcastTargetPdkDataNode node = buildRealPgTxExactlyOnceNode(
                    taskId, table, realPgConn, txBegins, txCommits, txRollbacks,
                    () -> {
                        // 在真实 PG 事务中写入未提交行，随后阻塞等待外部切代注入 fence
                        try (PreparedStatement ps = realPgConn.prepareStatement(
                                "INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)")) {
                            ps.setInt(1, 777);
                            ps.setString(2, "stale_epoch_dirty_row");
                            ps.executeUpdate();
                        }
                        insideProcessEvents.countDown();
                        if (!releaseWrite.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("timed out waiting for fence release");
                        }
                    });

            List<TapEvent> events = List.of(TapInsertRecordEvent.create().table(table).after(Map.of("id", 777, "name", "stale_epoch_dirty_row")));
            List<TapdataEvent> tdEvents = List.of(buildExactlyOnceTapdataEvent(table, "eo-dirty-777", "node-tgt"));

            CompletableFuture<Throwable> execFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    invokeWriteRecordExactlyOnce(node, events, tdEvents);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            });

            // 1. 确认已进入真实 PG 事务写入临界点，且当前未提交（旁路新连接查询 count==0）
            assertTrue(insideProcessEvents.await(10, TimeUnit.SECONDS), "哨兵确认：线程已进入真实 PG 事务写入临界点");
            assertEquals(1, txBegins.get(), "PG 事务必须已开启");
            assertEquals(0L, pair.targetJdbc().count(table), "提交前旁路 PG 连接必须看不到未提交脏行");

            // 2. 保持 isRunning()==true，模拟 TM 切代下发 fence，再放行写入继续推进至 transactionCommit()
            rt.markFenced("TM handed off task to new epoch 10 during blocking target write");
            assertTrue(rt.isFenced());
            releaseWrite.countDown();

            Throwable execErr = execFuture.get(15, TimeUnit.SECONDS);

            // 3. 旁路直查真实 PG 目标表：正确行为必须在 commit 前复查 isFenced() 并回滚，使 PG 实际提交 0 行脏写！
            //    现行源码 HazelcastTargetPdkDataNode#ensureExactlyOnceWriteRunning (L1670-L1676) 未查 activeRuntime.isFenced()，
            //    会直接执行 transactionCommit() 造成旧 runEpoch 脏写落盘！
            long committedRows = pair.targetJdbc().count(table);
            int actualCommits = txCommits.get();
            int actualRollbacks = txRollbacks.get();

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#210/ENG-DEF-TBD-6A-04",
                    "HazelcastTargetPdkDataNode#ensureExactlyOnceWriteRunning (L1670-L1676) 未复查 activeRuntime.isFenced()，阻塞写期间切代后仍执行 transactionCommit() 导致旧 runEpoch 脏写提交至 PG",
                    "stale runEpoch dirty write must be rolled back before PG commit",
                    () -> assertTrue(committedRows == 0L && actualCommits == 0 && actualRollbacks >= 1 && execErr != null,
                            "stale runEpoch dirty write must be rolled back before PG commit: committedRows="
                                    + committedRows + ", commits=" + actualCommits + ", rollbacks=" + actualRollbacks + ", err=" + execErr));
        } finally {
            releaseWrite.countDown();
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-15.4-11 preAdmitExactlyOnceTargetWrite 预准入围栏取消重试与调度器 errorOrStopTask 跳过本地重试停机")
    void eng15_4_11_preAdmitFencedCancelsRetryAndSchedulerSkipsLocalAutoRetryAndClosesThrottleRuntime() {
        TaskThrottleRuntimeRegistry reg = installIsolatedRegistry("agent-pg-11");
        String taskId = harness.newObjectIdHex();
        Map<ThrottlePhase, ThrottlePhaseLimit> limits = new EnumMap<>(ThrottlePhase.class);
        limits.put(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(1000L).build());
        TaskThrottlePolicyDto policy = TaskThrottlePolicyDto.builder()
                .tenantId("t1").taskKind("sync").taskId(taskId).desiredVersion(1L).phases(limits).build();

        TaskThrottleRuntime rt = reg.openRuntime(new TaskRunKey("t1", "sync", taskId, 6L), policy, true);
        rt.markFenced("Fenced before preAdmit");

        // 1. preAdmitExactlyOnceTargetWrite 抛 ThrottleRunFencedException 时调用 cancelRetry() 与 errorHandle()
        AtomicReference<Throwable> preAdmitErr = new AtomicReference<>();
        PDKMethodInvoker invoker = PDKMethodInvoker.create().retryTimes(5).retryPeriodSeconds(5);
        HazelcastTargetPdkDataNode node = buildPgExactlyOnceNode(
                taskId, "orders_11", null, new AtomicInteger(), null, null, null, preAdmitErr, invoker);
        List<TapEvent> events = List.of(TapInsertRecordEvent.create().table("orders_11").after(Map.of("id", 1)));

        TaskThrottleRuntime.ThrottleRunFencedException ex = assertThrows(
                TaskThrottleRuntime.ThrottleRunFencedException.class,
                () -> ReflectionTestUtils.invokeMethod(node, "preAdmitExactlyOnceTargetWrite", events, invoker));
        assertNotNull(ex);
        assertEquals(0L, invoker.getRetryTimes(), "预准入围栏必须调用 pdkMethodInvoker.cancelRetry() 取消重试");
        assertEquals(ex, preAdmitErr.get(), "预准入围栏必须通过 errorHandle 上报围栏异常");

        // 2. TapdataTaskScheduler#errorOrStopTask (L989-1001) 检测到 activeThrottle.isFenced() 后：
        //    跳过本地 TaskRetryService 重试、清理 TaskRetryCache 并调用 closeThrottleRuntimeOnStop 签发停机证据
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId(taskId));
        taskDto.setName("it-eng154-11-sched-fence");
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setAgentId("agent-pg-11");

        // 预置一个正常可重试的 TaskRetryService 证明是被 fence 主动跳过而非无重试服务
        TaskRetryService retrySvc = TaskRetryFactory.getInstance().getTaskRetryService(taskDto, 120_000L, 1_000L, 3L);
        retrySvc.start();

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> mockClient = mock(TaskClient.class);
        when(mockClient.getTask()).thenReturn(taskDto);
        when(mockClient.isRunning()).thenReturn(false);
        when(mockClient.getTerminalMode()).thenReturn(TerminalMode.ERROR);
        when(mockClient.getError()).thenReturn(ex);
        when(mockClient.stop()).thenReturn(true);

        scheduler.getTaskClientMap().put(taskId, mockClient);
        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine.V2.schedule", "job-file-log-" + taskId)) {
            scheduler.errorOrStopTask();

            assertFalse(scheduler.getTaskClientMap().containsKey(taskId),
                    "errorOrStopTask 处理 fenced 任务停机后必须从 taskClientMap 移除");
            assertTrue(TaskRetryFactory.getInstance().getTaskRetryService(taskId).isEmpty(),
                    "errorOrStopTask 必须调用 clearTaskRetryCache 清理 TaskRetryService（跳过本地自动重试）");
            assertTrue(rt.isClosed(), "errorOrStopTask 必须调用 closeThrottleRuntimeOnStop 关闭节流运行态");
        } finally {
            scheduler.getTaskClientMap().remove(taskId);
            TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
        }
    }

    private HazelcastTargetPdkDataNode buildPgExactlyOnceNode(
            String taskId,
            String tableName,
            TaskFixture.ConnSpec targetSpec,
            AtomicInteger txBegins,
            AtomicInteger txCommits,
            AtomicInteger txRollbacks,
            Runnable processAction,
            AtomicReference<Throwable> errorHandledRef,
            PDKMethodInvoker invoker) {
        TableNode tgtNode = new TableNode();
        tgtNode.setId("node-tgt");
        tgtNode.setName("pg_tgt");
        tgtNode.setTableName(tableName);
        tgtNode.setConnectionId(targetSpec != null ? targetSpec.id : new ObjectId().toHexString());
        tgtNode.setDatabaseType("postgres");

        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eo-node-" + tableName);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);

        TapTableMap<String, TapTable> tableMap = TapTableMap.create("node-tgt");
        tableMap.putNew(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE, new TapTable(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
        tableMap.putNew(tableName, new TapTable(tableName), tableName);

        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(tgtNode)
                .withTapTableMap(tableMap)
                .build();

        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx) {
            @Override
            protected void processEvents(List<TapEvent> tapEvents, Boolean async) {
                if (processAction != null) {
                    processAction.run();
                }
            }
        });
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());

        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportTransactionBeginFunction((TransactionBeginFunction) c -> txBegins.incrementAndGet());
        funcs.supportTransactionCommitFunction((TransactionCommitFunction) c -> {
            if (txCommits != null) {
                txCommits.incrementAndGet();
            }
        });
        funcs.supportTransactionRollbackFunction((TransactionRollbackFunction) c -> {
            if (txRollbacks != null) {
                txRollbacks.incrementAndGet();
            }
        });
        funcs.supportWriteRecord((WriteRecordFunction) (c, recs, t, consumer) -> {
            WriteListResult<io.tapdata.entity.event.dml.TapRecordEvent> r = new WriteListResult<>();
            r.setInsertedCount(recs.size());
            consumer.accept(r);
        });
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(funcs);
        doReturn(connectorNode).when(node).getConnectorNode();
        doReturn(invoker).when(node).createPdkMethodInvoker();
        doAnswer(inv -> {
            if (errorHandledRef != null) {
                errorHandledRef.set(inv.getArgument(0));
            }
            return null;
        }).when(node).errorHandle(any(), any());
        return node;
    }

    private HazelcastTargetPdkDataNode buildRealPgTxExactlyOnceNode(
            String taskId,
            String tableName,
            Connection realPgConn,
            AtomicInteger txBegins,
            AtomicInteger txCommits,
            AtomicInteger txRollbacks,
            ThrowingAction writeAction) {
        TableNode tgtNode = new TableNode();
        tgtNode.setId("node-tgt");
        tgtNode.setName("pg_tgt");
        tgtNode.setTableName(tableName);
        tgtNode.setConnectionId(new ObjectId().toHexString());
        tgtNode.setDatabaseType("postgres");

        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eo-realpg-" + tableName);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);

        TapTableMap<String, TapTable> tableMap = TapTableMap.create("node-tgt");
        tableMap.putNew(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE, new TapTable(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE),
                EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE);
        tableMap.putNew(tableName, new TapTable(tableName), tableName);

        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(tgtNode)
                .withTapTableMap(tableMap)
                .build();

        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx) {
            @Override
            protected void processEvents(List<TapEvent> tapEvents, Boolean async) {
                try {
                    writeAction.run();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        });
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());

        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportTransactionBeginFunction((TransactionBeginFunction) c -> txBegins.incrementAndGet());
        funcs.supportTransactionCommitFunction((TransactionCommitFunction) c -> {
            realPgConn.commit();
            txCommits.incrementAndGet();
        });
        funcs.supportTransactionRollbackFunction((TransactionRollbackFunction) c -> {
            realPgConn.rollback();
            txRollbacks.incrementAndGet();
        });
        funcs.supportWriteRecord((WriteRecordFunction) (c, recs, t, consumer) -> {
            WriteListResult<io.tapdata.entity.event.dml.TapRecordEvent> r = new WriteListResult<>();
            r.setInsertedCount(recs.size());
            consumer.accept(r);
        });
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(funcs);
        doReturn(connectorNode).when(node).getConnectorNode();
        doReturn(PDKMethodInvoker.create().retryTimes(0)).when(node).createPdkMethodInvoker();
        doReturn(null).when(node).errorHandle(any(), any());
        return node;
    }

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }

    private static void invokeWriteRecordExactlyOnce(
            HazelcastTargetPdkDataNode node, List<TapEvent> tapEvents, List<TapdataEvent> tapdataEvents) {
        try (org.mockito.MockedStatic<io.tapdata.pdk.core.monitor.PDKInvocationMonitor> mon =
                     org.mockito.Mockito.mockStatic(io.tapdata.pdk.core.monitor.PDKInvocationMonitor.class)) {
            mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                    any(), any(), any(PDKMethodInvoker.class)))
                    .thenAnswer(inv -> {
                        PDKMethodInvoker invoker = inv.getArgument(2);
                        invoker.getRunnable().run();
                        return null;
                    });
            mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                    any(), any(), any(io.tapdata.pdk.core.utils.CommonUtils.AnyError.class), anyString()))
                    .thenAnswer(inv -> {
                        io.tapdata.pdk.core.utils.CommonUtils.AnyError runnable = inv.getArgument(2);
                        runnable.run();
                        return null;
                    });
            ReflectionTestUtils.invokeMethod(node, "processExactlyOnceWriteCache", tapdataEvents, tapEvents, true);
        }
    }

    private static TapdataEvent buildExactlyOnceTapdataEvent(String tableName, String eoId, String nodeId) {
        TapdataEvent ev = new TapdataEvent();
        Map<String, Object> after = new HashMap<>();
        after.put(ExactlyOnceUtil.TABLE_NAME_COL_NAME, tableName);
        after.put(ExactlyOnceUtil.EXACTLY_ONCE_ID_COL_NAME, eoId);
        after.put(ExactlyOnceUtil.NODE_ID_COL_NAME, nodeId);
        after.put(ExactlyOnceUtil.TIMESTAMP_COL_NAME, System.currentTimeMillis());
        ev.setExactlyOnceWriteCache(TapInsertRecordEvent.create().table(EngineRedLineAssertions.EXACTLY_ONCE_CACHE_TABLE).after(after));
        return ev;
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> target) {
        Throwable cur = t;
        for (int i = 0; cur != null && i < 12; i++, cur = cur.getCause()) {
            if (target.isInstance(cur)) {
                return true;
            }
        }
        return false;
    }

    private static String pgJdbcUrl(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }
}
