package io.tapdata.engine.it;

import com.tapdata.entity.TapdataCompleteSnapshotEvent;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourceConcurrentReadDataNode;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-02.2 多表并发全量读完成双发事件与跨线程锁/firstBatch/doClose 收敛核验（MongoDB 副本集真库端到端，{@code release-only}）。
 *
 * <p>覆盖 {@code ENG-02.2-10}、{@code ENG-02.2-11} 共 2 条 MongoDB 用例。
 */
@ReleaseOnly
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@DisplayName("ENG-02.2 多集合并发全量读双发完成事件与跨线程解锁/firstBatch/doClose 收敛（MongoDB 真库端到端，release-only）")
class SnapshotConcurrentReadMongoIT {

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
    @DisplayName("ENG-02.2-10 并发全量读完成双发 TapdataCompleteSnapshotEvent 与 notifyThrottleSourceInitialSyncCompleted 回归")
    void eng02_2_10_concurrentReadDuplicateCompleteSnapshotEventAndCdcContinuity() throws Exception {
        // 1. 真 MongoDB 多集合并发全量 + 增量迁移端到端：验证节点类型、全量一致性与 CDC 衔接无异常
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("conc10_dup");
        String c1 = pair.table() + "_c1";
        String c2 = pair.table() + "_c2";
        String c3 = pair.table() + "_c3";
        for (String c : List.of(c1, c2, c3)) {
            for (int i = 1; i <= 10; i++) {
                pair.sourceMongo().collection(c).insertOne(new Document("_id", c + "_" + i).append("name", "init_" + i).append("qty", i));
            }
        }

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng022-10-mongo-conc-cdc",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2, c3));
        Stage6BSnapshotSupport.configureConcurrentRead(task, true, 3);
        List<Field> fields = Stage6BSnapshotSupport.simpleMongoFields();

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(c1, fields),
                        TaskFixture.TableModelSpec.table(c2, fields),
                        TaskFixture.TableModelSpec.table(c3, fields)));
        try {
            EngineRedLineAssertions.assertNodeRuntimeClass(
                    taskId, TaskDtoBuilder.SOURCE_NODE_ID, "HazelcastSourceConcurrentReadDataNode");
            for (String c : List.of(c1, c2, c3)) {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), c, 10L, Duration.ofSeconds(45));
            }

            // 1. 核验目标三集合数据幂等无重行 + 里程碑序列（含 SNAPSHOT 与 CDC）
            for (String c : List.of(c1, c2, c3)) {
                assertEquals(10L, pair.targetMongo().count(c), "集合 " + c + " 全量落库应幂等保持精确 10 条");
                for (int i = 1; i <= 10; i++) {
                    Document d = pair.targetMongo().findFirstByField(c, "_id", c + "_" + i);
                    assertNotNull(d, "缺少文档 " + c + "_" + i);
                    assertEquals("init_" + i, d.getString("name"));
                }
            }
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200), () -> {
                List<Map<String, Object>> ms = harness.tm().getMilestoneSnapshots(taskId);
                String text = String.valueOf(ms);
                return text.contains("SNAPSHOT") && text.contains("CDC");
            }, "里程碑快照序列必须包含 SNAPSHOT 与 CDC 阶段");

            // 写入增量验证 CDC 衔接正常
            pair.sourceMongo().collection(c1).insertOne(new Document("_id", "cdc_new_1").append("name", "after_conc").append("qty", 99));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(c1, "_id", "cdc_new_1") != null,
                    "并发全量读完成后 CDC 增量必须正常写入目标 MongoDB");
            assertEquals("after_conc", pair.targetMongo().findFirstByField(c1, "_id", "cdc_new_1").getString("name"));
            assertEquals(11L, pair.targetMongo().count(c1), "CDC 插入 1 条后 c1 必须精确为 11 条");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

            // 2. 结合真实 Mongo 源 ConnectorNode 走完整 startSourceRunner，精确观测 TapdataCompleteSnapshotEvent 与
            //    notifyThrottleSourceInitialSyncCompleted 次数（子类 L81-82 + 父类 L353-354 双发）
            ConnectorNode realSrcConn = findConnectorNode(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
            assertNotNull(realSrcConn);
            AtomicInteger completeEventCount = new AtomicInteger(0);
            AtomicInteger throttleNotifyCount = new AtomicInteger(0);
            HazelcastSourceConcurrentReadDataNode probe = buildProbeConcurrentNode(
                    realSrcConn, List.of(c1, c2, c3), 2,
                    ev -> {
                        if (ev instanceof TapdataCompleteSnapshotEvent) {
                            completeEventCount.incrementAndGet();
                        }
                    },
                    throttleNotifyCount::incrementAndGet);
            try {
                Stage6BSnapshotSupport.invokePrivate(probe, "startSourceRunner");
            } finally {
                ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(probe, "concurrentReadThreadPool");
                if (pool != null) {
                    pool.shutdown();
                    pool.awaitTermination(5, TimeUnit.SECONDS);
                }
            }

            // 3. 核验全量完成收尾、完成事件与节流通知次数：不设互斥的 ==2 前置硬断言（保证生产修复后可直达 XPASS），
            //    仅允许已证实的精确双发组合 (2, 2, 2) 触发带固定 snippet 的 XFAIL，其余异常组合硬失败
            long targetAllTablesFinishedCount = harness.tm().getMonitoringLogs(taskId).stream()
                    .filter(m -> String.valueOf(m.get("message")).contains("Process after all table(s) initial sync are finished"))
                    .count();
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#117/ENG-DEF-TBD-6B-02",
                    "HazelcastSourceConcurrentReadDataNode:81-82 与父类 startSourceRunner:353-354 重复发射 2 次 TapdataCompleteSnapshotEvent 与 notifyThrottleSourceInitialSyncCompleted",
                    "已知缺陷 6B-02：并发全量读重复发射完成事件与节流通知（expected=1, actual=2）",
                    () -> {
                        boolean exactDoubleEmitDefect = targetAllTablesFinishedCount == 2L
                                && completeEventCount.get() == 2
                                && throttleNotifyCount.get() == 2;
                        if (exactDoubleEmitDefect) {
                            fail("已知缺陷 6B-02：并发全量读重复发射完成事件与节流通知（expected=1, actual=2），targetLogs="
                                    + targetAllTablesFinishedCount + ", completeEvents=" + completeEventCount.get()
                                    + ", throttleNotifies=" + throttleNotifyCount.get());
                        }
                        assertEquals(1L, targetAllTablesFinishedCount,
                                "目标端应仅执行 1 次全量完成收尾（非已知双发组合）");
                        assertEquals(1, completeEventCount.get(),
                                "startSourceRunner 应仅发射 1 次 TapdataCompleteSnapshotEvent（非已知双发组合）");
                        assertEquals(1, throttleNotifyCount.get(),
                                "startSourceRunner 应仅调用 1 次 notifyThrottleSourceInitialSyncCompleted（非已知双发组合）");
                    });
        } finally {
            harness.stopCleanly(taskId);
            for (String c : List.of(c1, c2, c3)) {
                pair.sourceMongo().dropCollection(c);
                pair.targetMongo().dropCollection(c);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.2-11 并发全量读跨线程解锁、firstBatch 共享竞态与 doClose 仅 shutdown() 线程收敛核验")
    void eng02_2_11_crossThreadUnlockSharedFirstBatchAndDoCloseShutdownConvergence() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("conc11_lock");
        String c1 = pair.table() + "_s1";
        String c2 = pair.table() + "_s2";
        pair.sourceMongo().collection(c1).insertOne(new Document("_id", "1").append("name", "a").append("qty", 1));
        pair.sourceMongo().collection(c2).insertOne(new Document("_id", "2").append("name", "b").append("qty", 2));

        // 1. 通过真实 MongoDB 并发全量任务，在慢集合在途时优雅停机触发 doClose()（仅 shutdown()），验证线程池最终退出无泄漏
        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                taskIdHex, "it-eng022-11-mongo-slow-close",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(c1, c2));
        Stage6BSnapshotSupport.configureConcurrentRead(task, true, 2);

        CountDownLatch enteredSlowRead = new CountDownLatch(1);
        CountDownLatch releaseSlowRead = new CountDownLatch(1);
        List<String> workerThreadNames = new CopyOnWriteArrayList<>();
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn -> {
                    BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                    cn.getConnectorFunctions().supportBatchRead((ctx, tbl, offset, bs, consumer) -> {
                        workerThreadNames.add(Thread.currentThread().getName());
                        if (c2.equals(tbl.getId())) {
                            enteredSlowRead.countDown();
                            releaseSlowRead.await(15, TimeUnit.SECONDS);
                        }
                        orig.batchRead(ctx, tbl, offset, bs, consumer);
                    });
                })) {
            List<Field> fields = Stage6BSnapshotSupport.simpleMongoFields();
            String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(c1, fields),
                            TaskFixture.TableModelSpec.table(c2, fields)),
                    TaskDtoBuilder.SOURCE_NODE_ID);
            try {
                assertTrue(enteredSlowRead.await(45, TimeUnit.SECONDS), "并发工作线程应进入慢集合 batchRead");
                assertTrue(workerThreadNames.stream().anyMatch(n -> n.startsWith("[initial-read-thread]-")),
                        "并发读工作线程名应含 [initial-read-thread]-，实际=" + workerThreadNames);

                // 在慢集合仍在途阻塞时请求停机，确认运行标志置 false 后放行退出；必须收敛至 stop/stopped（严禁跑成 complete 蒙混过关）
                harness.runtime().requestStopTask(taskId);
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(100), () -> {
                    var liveSrc = Stage6BSnapshotSupport.findLiveSourceNode(taskId);
                    String status = harness.runtime().getTaskStatus(taskId);
                    return (liveSrc != null && Boolean.FALSE.equals(ReflectionTestUtils.invokeMethod(liveSrc, "isRunning")))
                            || TaskDto.STATUS_STOPPING.equals(status)
                            || TaskDto.STATUS_STOP.equals(status);
                }, "请求停机后任务应进入 stopping 或将源节点置为非运行态");
                releaseSlowRead.countDown();
                harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");

                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> Thread.getAllStackTraces().keySet().stream()
                                .noneMatch(t -> t.isAlive() && t.getName().startsWith("[initial-read-thread]-")),
                        "doClose() 调 shutdown() 后所有 [initial-read-thread]- 工作线程必须收敛退出无泄漏");
            } finally {
                releaseSlowRead.countDown();
                harness.stopIfRunning(taskId);
                pair.sourceMongo().dropCollection(c1);
                pair.sourceMongo().dropCollection(c2);
                pair.targetMongo().dropCollection(c1);
                pair.targetMongo().dropCollection(c2);
            }
        }

        // 2. 精确核验跨线程解锁与共享 firstBatch 受控竞态重现（确定性触发两次首批路径）：
        AtomicInteger firstBatchTrueHits = new AtomicInteger(0);
        AtomicBoolean workerTriedUnlockWhileMainHeld = new AtomicBoolean(false);
        List<AtomicBoolean> observedFirstBatchRefs = new CopyOnWriteArrayList<>();
        CountDownLatch firstWorkerClearedFirstBatch = new CountDownLatch(1);
        CountDownLatch secondWorkerReenteredReset = new CountDownLatch(1);
        AtomicInteger processOrder = new AtomicInteger(0);
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto tDto = new TaskDto();
        tDto.setId(new ObjectId());
        tDto.setName("it-lock-probe");
        tDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
        DatabaseNode dbNode = new DatabaseNode();
        dbNode.setId("src-lock-probe");
        dbNode.setName("src-lock-probe");
        dbNode.setEnableConcurrentRead(true);
        dbNode.setConcurrentReadThreadNumber(2);
        TapTableMap<String, TapTable> tm = TapTableMap.create(dbNode.getId());
        tm.putNew(c1, new TapTable(c1), c1);
        tm.putNew(c2, new TapTable(c2), c2);
        when(ctx.getTaskDto()).thenReturn(tDto);
        doReturn(dbNode).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tm);

        HazelcastSourceConcurrentReadDataNode lockProbe = new HazelcastSourceConcurrentReadDataNode(ctx) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            protected io.tapdata.dao.DoSnapshotFunctions checkFunctions(List<String> tableList) {
                return new io.tapdata.dao.DoSnapshotFunctions(null, null, null, null, null);
            }

            @Override
            public void enqueue(TapdataEvent tapdataEvent) {
                // capture without needing live eventQueue
            }

            @Override
            protected void processDoSnapshot(String tableName, AtomicBoolean firstBatch) throws Throwable {
                int seq = processOrder.incrementAndGet();
                if (seq == 2) {
                    // 等线程 1 在 doSnapshotInvoke 消费掉共享 firstBatch(true->false) 后，
                    // 线程 2 再进入 super.processDoSnapshot(L107) 把同一个 firstBatch 重新 set(true)，确定性重现两次首批触发
                    firstWorkerClearedFirstBatch.await(5, TimeUnit.SECONDS);
                }
                super.processDoSnapshot(tableName, firstBatch);
            }

            @Override
            protected void doSnapshotInvoke(String tableName, io.tapdata.dao.DoSnapshotFunctions f, TapTable t, AtomicBoolean firstBatch, String tableId) {
                observedFirstBatchRefs.add(firstBatch);
                if (firstBatch.compareAndSet(true, false)) {
                    int hits = firstBatchTrueHits.incrementAndGet();
                    if (hits == 1) {
                        firstWorkerClearedFirstBatch.countDown();
                        try {
                            secondWorkerReenteredReset.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    } else {
                        secondWorkerReenteredReset.countDown();
                    }
                }
            }

            @Override
            protected void unLockBySourceRunnerLock() {
                ReentrantLock lock = (ReentrantLock) ReflectionTestUtils.getField(this, "sourceRunnerLock");
                if (lock != null && !lock.isHeldByCurrentThread() && lock.isLocked()) {
                    workerTriedUnlockWhileMainHeld.set(true);
                }
                super.unLockBySourceRunnerLock();
            }
        };
        ReflectionTestUtils.setField(lockProbe, "obsLogger", mock(io.tapdata.observable.logging.ObsLogger.class));
        ReflectionTestUtils.setField(lockProbe, "syncProgress", new com.tapdata.entity.dataflow.SyncProgress());
        ReflectionTestUtils.setField(lockProbe, "endSnapshotLoop", new AtomicBoolean(false));
        ReflectionTestUtils.setField(lockProbe, "sourceRunnerFirstTime", new AtomicBoolean(true));
        try {
            Stage6BSnapshotSupport.invokePrivate(lockProbe, "doSnapshot",
                    new Class<?>[]{List.class}, List.of(c1, c2));
            ReentrantLock mainLock = (ReentrantLock) ReflectionTestUtils.getField(lockProbe, "sourceRunnerLock");
            assertNotNull(mainLock);
            assertFalse(mainLock.isLocked(), "主线程 finally (L88) 最终必须释放 sourceRunnerLock");
            assertTrue(workerTriedUnlockWhileMainHeld.get(), "工作线程 finally 确实在非持锁状态下调用了 unLockBySourceRunnerLock()");
            assertEquals(2, observedFirstBatchRefs.size(), "两张表均应进入 doSnapshotInvoke");
            assertTrue(observedFirstBatchRefs.get(0) == observedFirstBatchRefs.get(1),
                    "多表并发工作线程共享同一个 AtomicBoolean firstBatch 实例");
            assertEquals(2, firstBatchTrueHits.get(),
                    "受控并发重现下两工作线程均命中共享 firstBatch 首批路径（精确触发 2 次）");
        } finally {
            firstWorkerClearedFirstBatch.countDown();
            secondWorkerReenteredReset.countDown();
            ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(lockProbe, "concurrentReadThreadPool");
            if (pool != null) {
                pool.shutdown();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private HazelcastSourceConcurrentReadDataNode buildProbeConcurrentNode(
            ConnectorNode realSrcConn,
            List<String> tables,
            int threads,
            java.util.function.Consumer<TapdataEvent> enqueueSink,
            Runnable throttleHook) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto tDto = new TaskDto();
        tDto.setId(new ObjectId());
        tDto.setName("it-conc-dup-probe");
        tDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        DatabaseNode dbNode = new DatabaseNode();
        dbNode.setId("src-dup-probe");
        dbNode.setName("src-dup-probe");
        dbNode.setEnableConcurrentRead(true);
        dbNode.setConcurrentReadThreadNumber(threads);
        rawDag.setNodes(List.of(dbNode));
        rawDag.setEdges(List.of());
        tDto.setDag(com.tapdata.tm.commons.dag.DAG.build(rawDag));

        TapTableMap<String, TapTable> tm = TapTableMap.create(dbNode.getId());
        for (String t : tables) {
            tm.putNew(t, new TapTable(t), t);
        }
        when(ctx.getTaskDto()).thenReturn(tDto);
        doReturn(dbNode).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tm);
        when(ctx.getDatabaseType()).thenReturn(new com.tapdata.entity.DatabaseTypeEnum.DatabaseType());

        HazelcastSourceConcurrentReadDataNode node = new HazelcastSourceConcurrentReadDataNode(ctx) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            public ConnectorNode getConnectorNode() {
                return realSrcConn;
            }

            @Override
            public boolean need2InitialSync(com.tapdata.entity.dataflow.SyncProgress sp) {
                return true;
            }

            @Override
            protected boolean need2CDC() {
                return false;
            }

            @Override
            protected void doSnapshotWithControl(List<String> tableList, boolean needRun) {
                doSnapshot(tableList);
            }

            @Override
            protected void doSnapshotInvoke(String tableName, io.tapdata.dao.DoSnapshotFunctions functions, TapTable tapTable, AtomicBoolean firstBatch, String tableId) {
                // fast no-op read to focus on completion event emission
            }

            @Override
            public void enqueue(TapdataEvent tapdataEvent) {
                enqueueSink.accept(tapdataEvent);
            }

            @Override
            protected void notifyThrottleSourceInitialSyncCompleted() {
                throttleHook.run();
            }

            @Override
            public java.util.Set<String> filterSubTableIfMasterExists() {
                return new java.util.LinkedHashSet<>(tables);
            }

            @Override
            protected io.tapdata.dao.DoSnapshotFunctions checkFunctions(List<String> tableList) {
                return new io.tapdata.dao.DoSnapshotFunctions(null, null, null, null, null);
            }

            @Override
            public synchronized io.tapdata.exception.TapCodeException errorHandle(Throwable throwable, String errorMessage, Runnable beforeStop) {
                throw new AssertionError("probe startSourceRunner 不应触发 errorHandle: " + errorMessage, throwable);
            }
        };
        ReflectionTestUtils.setField(node, "obsLogger", mock(io.tapdata.observable.logging.ObsLogger.class));
        ReflectionTestUtils.setField(node, "syncProgress", new com.tapdata.entity.dataflow.SyncProgress());
        ReflectionTestUtils.setField(node, "sourceRunnerFirstTime", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "endSnapshotLoop", new AtomicBoolean(false));
        ReflectionTestUtils.setField(node, "syncType", io.tapdata.flow.engine.V2.util.SyncTypeEnum.INITIAL_SYNC);
        ReflectionTestUtils.setField(node, "readBatchSize", 100);
        return node;
    }

    private static ConnectorNode findConnectorNode(String taskId, String nodeId) {
        try {
            java.lang.reflect.Field field = io.tapdata.node.pdk.ConnectorNodeService.class.getDeclaredField("connectorNodeMap");
            field.setAccessible(true);
            Map<?, ?> map = (Map<?, ?>) field.get(io.tapdata.node.pdk.ConnectorNodeService.getInstance());
            for (Object holder : map.values()) {
                java.lang.reflect.Method m = holder.getClass().getDeclaredMethod("getConnectorNode");
                m.setAccessible(true);
                ConnectorNode cn = (ConnectorNode) m.invoke(holder);
                if (cn != null && taskId.equals(cn.getDagId())
                        && cn.getAssociateId() != null && cn.getAssociateId().contains("_" + nodeId + "_")) {
                    return cn;
                }
            }
            return null;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
