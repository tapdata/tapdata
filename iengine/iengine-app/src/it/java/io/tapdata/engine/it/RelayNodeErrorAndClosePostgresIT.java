package io.tapdata.engine.it;

import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.tapdata.entity.Connections;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataPreviewCompleteEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.exception.SourceAndTargetNodeExCode_38;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkSourceAndTargetTableNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-01.5 中继表节点（{@link HazelcastPdkSourceAndTargetTableNode}）{@code startTarget}/{@code startSource}
 * 初始化失败错误码 {@code 38003}/{@code 38002} 与双侧 {@code doClose} 释放，以及经真实 {@code close()} 生命周期收敛
 * {@code callCompleteMethodThreadPool} 终止与预览态透传（PostgreSQL 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#115} 2 条 PostgreSQL 用例：
 * {@code ENG-01.5-10}、{@code ENG-01.5-11}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.5 中继表节点初始化错码 38003/38002、双侧释放与 close 生命周期收敛（PostgreSQL）")
class RelayNodeErrorAndClosePostgresIT {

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
    @DisplayName("ENG-01.5-10 中继表节点 startTarget/startSource 初始化失败报 38003/38002 与双侧 doClose 释放")
    void eng01_5_10_relayInitFailuresThrow38003And38002ResetFlagAndCloseBothSides() throws Exception {
        // 1. 验证 startTarget 初始化失败抛 SourceAndTargetNodeExCode_38.INIT_TARGET_ERROR(38003) 且 doClose 释放双侧
        AtomicReference<Throwable> targetErrRef = new AtomicReference<>();
        DataProcessorContext tgtFailCtx = buildRelayContext(TaskDto.SYNC_TYPE_SYNC, "relay-pg-tgt-fail");
        HazelcastPdkSourceAndTargetTableNode tgtFailNode = new CapturingRelayNode(tgtFailCtx, targetErrRef);
        HazelcastSourcePdkDataNode mockSrc1 = mock(HazelcastSourcePdkDataNode.class);
        HazelcastTargetPdkDataNode mockTgt1 = mock(HazelcastTargetPdkDataNode.class);
        doThrow(new RuntimeException("pg_target_init_failed")).when(mockTgt1).init(any());
        ReflectionTestUtils.setField(tgtFailNode, "source", mockSrc1);
        ReflectionTestUtils.setField(tgtFailNode, "target", mockTgt1);
        ReflectionTestUtils.setField(tgtFailNode, "obsLogger", mock(ObsLogger.class));

        Processor.Context jetCtx = mock(Processor.Context.class);
        try {
            ReflectionTestUtils.invokeMethod(tgtFailNode, "startTarget", jetCtx);
            assertNotNull(targetErrRef.get(), "startTarget 失败必须调用 errorHandle 上报异常");
            TapCodeException tgtCodeEx = assertInstanceOf(TapCodeException.class, targetErrRef.get());
            assertEquals(SourceAndTargetNodeExCode_38.INIT_TARGET_ERROR, tgtCodeEx.getCode(),
                    "目标初始化失败必须报 38003，实际=" + tgtCodeEx.getCode());

            tgtFailNode.close();
            verify(mockSrc1, times(1)).close();
            verify(mockTgt1, times(1)).close();
        } finally {
            shutdownCompletePoolStrict(tgtFailNode);
        }

        // 2. 验证 startSource 初始化失败抛 INIT_SOURCE_ERROR(38002)、复位 sourceStartFlag=false 且 close 释放双侧
        AtomicReference<Throwable> sourceErrRef = new AtomicReference<>();
        DataProcessorContext srcFailCtx = buildRelayContext(TaskDto.SYNC_TYPE_SYNC, "relay-pg-src-fail");
        HazelcastPdkSourceAndTargetTableNode srcFailNode = new CapturingRelayNode(srcFailCtx, sourceErrRef);
        HazelcastSourcePdkDataNode mockSrc2 = mock(HazelcastSourcePdkDataNode.class);
        HazelcastTargetPdkDataNode mockTgt2 = mock(HazelcastTargetPdkDataNode.class);
        doThrow(new RuntimeException("pg_source_init_failed")).when(mockSrc2).init(any());
        ReflectionTestUtils.setField(srcFailNode, "source", mockSrc2);
        ReflectionTestUtils.setField(srcFailNode, "target", mockTgt2);
        ReflectionTestUtils.setField(srcFailNode, "obsLogger", mock(ObsLogger.class));

        try {
            ReflectionTestUtils.invokeMethod(srcFailNode, "startSource", jetCtx);
            assertNotNull(sourceErrRef.get(), "startSource 失败必须调用 errorHandle 上报异常");
            TapCodeException srcCodeEx = assertInstanceOf(TapCodeException.class, sourceErrRef.get());
            assertEquals(SourceAndTargetNodeExCode_38.INIT_SOURCE_ERROR, srcCodeEx.getCode(),
                    "源初始化失败必须报 38002，实际=" + srcCodeEx.getCode());

            AtomicBoolean flag = (AtomicBoolean) ReflectionTestUtils.getField(srcFailNode, "sourceStartFlag");
            assertNotNull(flag);
            assertFalse(flag.get(), "startSource 初始化异常后必须复位 sourceStartFlag=false");

            srcFailNode.close();
            verify(mockSrc2, times(1)).close();
            verify(mockTgt2, times(1)).close();
        } finally {
            shutdownCompletePoolStrict(srcFailNode);
        }

        // 3. 真 PG 端到端中继表（pg_src -> pg_tgt 表 A -> pg_tgt 表 B）验证真实 PG 中继节点正常运行与干净关闭
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("relay_pg_ok");
        String srcTable = pair.table() + "_s";
        String relayTable = pair.table() + "_r";
        String tgtTable = pair.table() + "_t";
        String srcNodeId = "pg-s-" + pair.table();
        String relayNodeId = "pg-r-" + pair.table();
        String tgtNodeId = "pg-t-" + pair.table();
        String srcUrl = pgJdbcUrl(pair.sourceSpec());
        String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
        String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
        String tgtUrl = pgJdbcUrl(pair.targetSpec());
        String tgtUser = String.valueOf(pair.targetSpec().config.get("user"));
        String tgtPwd = String.valueOf(pair.targetSpec().config.get("password"));
        String taskId = harness.newObjectIdHex();

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        harness.trackTask(taskId);
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), relayTable, tgtTable));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), srcTable));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.targetJdbc(), harness.tm(), taskId, tgtUrl, tgtUser, tgtPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name) VALUES (?, ?)", 1, "pg_relay_1");
            pair.sourceSpec().config.putIfAbsent("fileLog", false);
            pair.targetSpec().config.putIfAbsent("fileLog", false);

            TableNode nSrc = pgTableNode(srcNodeId, "pgSrc", pair.sourceSpec().id, srcTable);
            TableNode nRelay = pgTableNode(relayNodeId, "pgRelay", pair.targetSpec().id, relayTable);
            TableNode nTgt = pgTableNode(tgtNodeId, "pgTgt", pair.targetSpec().id, tgtTable);
            TaskDto pgRelayTask = new TaskDto();
            pgRelayTask.setId(new ObjectId(taskId));
            pgRelayTask.setName("it-eng015-10-pg-relay");
            pgRelayTask.setType(TaskDto.TYPE_INITIAL_SYNC);
            pgRelayTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            pgRelayTask.setShareCdcEnable(false);
            pgRelayTask.setFileLog(false);
            pgRelayTask.setDag(DAG.build(new Dag(
                    List.of(new Edge(srcNodeId, relayNodeId), new Edge(relayNodeId, tgtNodeId)),
                    List.of(nSrc, nRelay, nTgt))));

            TaskFixture.prepareCustom(harness.runtime(), pgRelayTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(
                            srcNodeId, List.of(TaskFixture.TableModelSpec.table(srcTable, Stage6ALifecycleSupport.pgIntPkFields())),
                            relayNodeId, List.of(TaskFixture.TableModelSpec.table(relayTable, Stage6ALifecycleSupport.pgIntPkFields()))));
            harness.runtime().submitTask(pgRelayTask);
            harness.runtime().awaitTaskStatus(taskId, 120, TaskDto.STATUS_COMPLETE);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 1, Map.of("name", "pg_relay_1"), Duration.ofSeconds(60));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.5-11 中继表节点经真实 close() 生命周期终止 callCompleteMethodThreadPool 与预览态透传")
    void eng01_5_11_relayForceStopTerminatesCompleteThreadPoolViaCloseAndPreviewModePassesThrough() throws Exception {
        // 1. 走生产真实 final close() 生命周期（HazelcastBaseNode#close 先置 running=false 再调 doClose()），
        //    定时轮询线程下一次调用 complete() 时观测到 !running.get() 返回 true 并执行 callCompleteMethodThreadPool.shutdownNow()，
        //    有界等待线程池彻底进入 terminated（撤销此前绕过 close() 直接调用 doClose() 产生的 6A-03 误报）
        DataProcessorContext normalCtx = buildRelayContext(TaskDto.SYNC_TYPE_SYNC, "relay-pg-close-lifecycle");
        HazelcastPdkSourceAndTargetTableNode normalNode = new HazelcastPdkSourceAndTargetTableNode(normalCtx);
        HazelcastSourcePdkDataNode mockSrc = mock(HazelcastSourcePdkDataNode.class);
        HazelcastTargetPdkDataNode mockTgt = mock(HazelcastTargetPdkDataNode.class);
        CountDownLatch pollStarted = new CountDownLatch(1);
        when(mockSrc.complete()).thenAnswer(inv -> {
            pollStarted.countDown();
            return false;
        });
        doNothing().when(mockSrc).init(any());
        doNothing().when(mockSrc).setHazelcastTaskNodeOffer(any());
        ReflectionTestUtils.setField(normalNode, "source", mockSrc);
        ReflectionTestUtils.setField(normalNode, "target", mockTgt);
        ReflectionTestUtils.setField(normalNode, "obsLogger", mock(ObsLogger.class));

        ScheduledExecutorService pool =
                (ScheduledExecutorService) ReflectionTestUtils.getField(normalNode, "callCompleteMethodThreadPool");
        assertNotNull(pool);

        try {
            ReflectionTestUtils.invokeMethod(normalNode, "startSource", mock(Processor.Context.class));
            assertTrue(pollStarted.await(5, TimeUnit.SECONDS), "callCompleteMethodThreadPool 定时轮询线程应已启动");
            assertFalse(pool.isShutdown(), "关闭前定时轮询线程池应保持活跃运行");

            // 经真实生产关闭入口 HazelcastBaseNode#close() 驱动停机生命周期
            normalNode.close();

            verify(mockSrc, times(1)).close();
            verify(mockTgt, times(1)).close();
            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(20),
                    () -> pool.isShutdown() && pool.isTerminated(),
                    "经真实 close() 置 running=false 后，callCompleteMethodThreadPool 必须在下轮 complete() 轮询中自动 shutdownNow 并彻底 terminated");
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        // 2. 对照：非正常任务（预览态 SYNC_TYPE_TEST_RUN -> isNormalTask()==false）时 target==null，
        //    process() 直接 offer 透传并在 TapdataPreviewCompleteEvent 置 running=false
        DataProcessorContext previewCtx = buildRelayContext(TaskDto.SYNC_TYPE_TEST_RUN, "relay-pg-preview");
        List<TapdataEvent> offered = new ArrayList<>();
        HazelcastPdkSourceAndTargetTableNode previewNode = new HazelcastPdkSourceAndTargetTableNode(previewCtx) {
            @Override
            protected boolean offer(TapdataEvent tapdataEvent) {
                offered.add(tapdataEvent);
                return true;
            }
        };
        assertNull(ReflectionTestUtils.getField(previewNode, "target"), "预览态中继节点 target 必须为 null");
        assertNull(ReflectionTestUtils.getField(previewNode, "source"), "预览态中继节点 source 必须为 null");

        TapdataEvent dataEvent = new TapdataEvent();
        dataEvent.setTapEvent(TapInsertRecordEvent.create().table("t_preview").after(Map.of("id", 1)));
        TapdataPreviewCompleteEvent previewDone = new TapdataPreviewCompleteEvent();

        Inbox inbox = mock(Inbox.class);
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<Object> sink = inv.getArgument(0);
            sink.add(dataEvent);
            sink.add(previewDone);
            return 2;
        }).when(inbox).drainTo(any());

        previewNode.process(0, inbox);

        assertEquals(2, offered.size(), "预览态 process() 必须直接 offer 透传全部事件");
        assertEquals(dataEvent, offered.get(0));
        assertEquals(previewDone, offered.get(1));
        AtomicBoolean runningFlag = (AtomicBoolean) ReflectionTestUtils.getField(previewNode, "running");
        assertNotNull(runningFlag);
        assertFalse(runningFlag.get(), "收到 TapdataPreviewCompleteEvent 后必须置 running=false");
    }

    private static DataProcessorContext buildRelayContext(String syncType, String nodeId) {
        TableNode relayNode = pgTableNode(nodeId, "relay_" + nodeId, new ObjectId().toHexString(), "t_pg_relay");
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("it-" + nodeId);
        task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        task.setSyncType(syncType);
        task.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(relayNode))));
        Connections srcConn = new Connections();
        srcConn.setName("pg_src_conn");
        Connections tgtConn = new Connections();
        tgtConn.setName("pg_tgt_conn");
        return DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(relayNode)
                .withSourceConn(srcConn)
                .withTargetConn(tgtConn)
                .build();
    }

    private static TableNode pgTableNode(String id, String name, String connId, String tableName) {
        TableNode n = new TableNode();
        n.setId(id);
        n.setName(name);
        n.setConnectionId(connId);
        n.setTableName(tableName);
        n.setDatabaseType("postgres");
        return n;
    }

    private static void shutdownCompletePoolStrict(HazelcastPdkSourceAndTargetTableNode node) throws InterruptedException {
        Object pool = ReflectionTestUtils.getField(node, "callCompleteMethodThreadPool");
        if (pool instanceof ScheduledExecutorService es) {
            es.shutdownNow();
            es.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static String pgJdbcUrl(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }

    private static final class CapturingRelayNode extends HazelcastPdkSourceAndTargetTableNode {
        private final AtomicReference<Throwable> captured;

        CapturingRelayNode(DataProcessorContext ctx, AtomicReference<Throwable> captured) {
            super(ctx);
            this.captured = captured;
        }

        @Override
        public synchronized TapCodeException errorHandle(Throwable t) {
            captured.set(t);
            return null;
        }
    }
}
