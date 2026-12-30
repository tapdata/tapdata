package io.tapdata.engine.it;

import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffset;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.ReadPartitionOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourceConcurrentReadDataNode;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-02.2 多表并发全量读（{@link HazelcastSourceConcurrentReadDataNode}，PostgreSQL 真库端到端，{@code release-only}）。
 *
 * <p>覆盖 {@code ENG-02-04}、{@code ENG-02.2-03} ~ {@code ENG-02.2-09} 共 8 条 PostgreSQL 用例。
 */
@ReleaseOnly
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@DisplayName("ENG-02.2 多表并发全量读路由、并发度、空闲退出、断点跳过、热删表与异常收口（PostgreSQL 真库端到端，release-only）")
class SnapshotConcurrentReadPostgresIT {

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
    @DisplayName("ENG-02-04 多线程全量读（readBatchSize 多页并发拉取）零重零漏")
    void eng02_04_multiThreadMultiPageConcurrentSnapshotZeroDupZeroLoss() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c04_mp");
        List<String> tables = List.of(
                pair.table() + "_1", pair.table() + "_2", pair.table() + "_3",
                pair.table() + "_4", pair.table() + "_5", pair.table() + "_6");
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())) {
            for (String t : tables) {
                cleanup.bothTables(t);
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.sourceJdbc(), t, 160);
            }

            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex);
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-eng02-04-pg-conc",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            TaskDtoBuilder.configureBatchAndConcurrency(task, 50, null, null, null, null);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 3);

            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
            List<TaskFixture.TableModelSpec> specs = tables.stream()
                    .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), task, specs,
                    "pg-c04-" + Stage6BSnapshotSupport.randomSuffix(), 120);

            for (String t : tables) {
                assertEquals(160L, pair.targetJdbc().count(t), "表 " + t + " 行数必须精确为 160");
                List<Map<String, Object>> srcRows = pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + t + "\" ORDER BY id");
                List<Map<String, Object>> tgtRows = pair.targetJdbc().queryRows("SELECT id, name FROM \"" + t + "\" ORDER BY id");
                assertEquals(srcRows, tgtRows, "表 " + t + " 逐行内容必须与源表 100% 一致");
            }
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        }
    }

    @Test
    @DisplayName("ENG-02.2-03 HazelcastTaskService#createNode 路由优先级：并发读 vs 分片读 vs sync 普通读")
    void eng02_2_03_createNodeRoutingPriorityConcurrentVsPartitionVsSync() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c03_route");
        String tA = pair.table() + "_a";
        String tB = pair.table() + "_b";
        String tC = pair.table() + "_c";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(tA).bothTables(tB).bothTables(tC)) {
            for (String t : List.of(tA, tB, tC)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + t + "\" (id, name) VALUES (?, ?)", 1, "v1");
            }
            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();

            // A) MIGRATE + DatabaseNode(enableConcurrentRead=true) 未开分片读 -> HazelcastSourceConcurrentReadDataNode
            String idAHex = harness.newObjectIdHex();
            cleanup.task(idAHex);
            String nA = "pg-rt-a-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskA = TaskDtoBuilder.buildMigrateTask(
                    idAHex, "it-eng022-03-route-a",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tA));
            Stage6BSnapshotSupport.configureConcurrentRead(taskA, true, 2);
            String idA = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskA,
                    List.of(TaskFixture.TableModelSpec.table(tA, fields)), nA);
            EngineRedLineAssertions.assertNodeRuntimeClass(idA, nA, "HazelcastSourceConcurrentReadDataNode");
            harness.stopCleanly(idA);

            // B) 同时开 readPartitionOptions(enable=true, splitType!=NONE) -> 被 HazelcastSourcePartitionReadDataNode 抢占
            String idBHex = harness.newObjectIdHex();
            cleanup.task(idBHex);
            String nB = "pg-rt-b-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskB = TaskDtoBuilder.buildFullSyncTask(
                    idBHex, "it-eng022-03-route-b",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tB));
            Stage6BSnapshotSupport.configureConcurrentRead(taskB, true, 2);
            Stage6BSnapshotSupport.configureReadPartition(
                    taskB, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 100, 2, 2, 100, false);
            java.util.concurrent.atomic.AtomicReference<String> classB = new java.util.concurrent.atomic.AtomicReference<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskB.getId().toHexString(), nB, cn -> {
                        String assoc = cn.getAssociateId();
                        if (assoc != null && assoc.contains("_" + nB + "_")) {
                            classB.set(assoc.substring(0, assoc.indexOf("_" + nB + "_")));
                        }
                    })) {
                Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), taskB,
                        List.of(TaskFixture.TableModelSpec.table(tB, fields)), nB, 90);
                assertEquals("HazelcastSourcePartitionReadDataNode", classB.get(),
                        "同时开启分片读与并发读时，分片读优先级必须高于并发读");
            }

            // C) SYNC_TYPE_SYNC -> 普通 HazelcastSourcePdkDataNode
            String idCHex = harness.newObjectIdHex();
            cleanup.task(idCHex);
            String nC = "pg-rt-c-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskC = TaskDtoBuilder.buildTableSyncTask(
                    idCHex, "it-eng022-03-route-c",
                    pair.sourceSpec().id, tC, pair.targetSpec().id, tC, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            String idC = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskC,
                    List.of(TaskFixture.TableModelSpec.table(tC, fields)), nC);
            EngineRedLineAssertions.assertNodeRuntimeClass(idC, nC, "HazelcastSourcePdkDataNode");
            harness.stopCleanly(idC);
        }
    }

    @Test
    @DisplayName("ENG-02.2-04 多表并发拉取真实线程数 >1 验证（防静默退化单线程）与线程名竞态记录")
    void eng02_2_04_realConcurrentThreadsGreaterThanOneAnd12TablesConsistency() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c04_12t");
        List<String> tables = new ArrayList<>();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())) {
            for (int i = 1; i <= 12; i++) {
                String t = pair.table() + "_" + i;
                tables.add(t);
                cleanup.bothTables(t);
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.sourceJdbc(), t, 20);
            }

            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex);
            String srcNodeId = "pg-12t-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-04-12-tables-4-threads",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 4);

            AtomicInteger inFlight = new AtomicInteger(0);
            AtomicInteger maxInFlight = new AtomicInteger(0);
            Set<Long> distinctThreadIds = ConcurrentHashMap.newKeySet();
            Map<Long, String> threadIdToName = new ConcurrentHashMap<>();
            List<String> observedThreadNames = new CopyOnWriteArrayList<>();
            CountDownLatch twoThreadsInFlight = new CountDownLatch(2);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, srcNodeId, cn -> {
                        BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                            distinctThreadIds.add(Thread.currentThread().getId());
                            threadIdToName.put(Thread.currentThread().getId(), Thread.currentThread().getName());
                            observedThreadNames.add(Thread.currentThread().getName());
                            int cur = inFlight.incrementAndGet();
                            maxInFlight.accumulateAndGet(cur, Math::max);
                            twoThreadsInFlight.countDown();
                            // 短暂会合以确保观测到 >=2 线程真实并发在途（不退化单线程）
                            twoThreadsInFlight.await(5, TimeUnit.SECONDS);
                            try {
                                orig.batchRead(ctx, tapTable, offset, bs, consumer);
                            } finally {
                                inFlight.decrementAndGet();
                            }
                        });
                    })) {
                List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
                List<TaskFixture.TableModelSpec> specs = tables.stream()
                        .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task, specs, srcNodeId, 120);

                assertTrue(maxInFlight.get() > 1, "4 线程并发读 12 表同时在途 batchRead 线程峰值必须 >1，实际=" + maxInFlight.get());
                assertTrue(distinctThreadIds.size() > 1, "实际参与 batchRead 的线程数必须 >1，实际=" + distinctThreadIds.size());
                assertTrue(observedThreadNames.stream().allMatch(n -> n.startsWith("[initial-read-thread]-")),
                        "工作线程名应全部为 [initial-read-thread]-*，实际=" + observedThreadNames);
                for (String t : tables) {
                    assertEquals(20L, pair.targetJdbc().count(t), "表 " + t + " 必须完整同步 20 行");
                }
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            }

            // 确定性实证 HazelcastSourceConcurrentReadDataNode:59-75 的线程名竞态（runAsync 内部读共享 threadIndex.get()，
            // 主线程循环先完成 incrementAndGet 后提交执行的多个不同工作线程会获得完全相同的重名 "[initial-read-thread]-3"）
            DataProcessorContext nameCtx = mock(DataProcessorContext.class);
            TaskDto nameTask = new TaskDto();
            nameTask.setId(new ObjectId());
            nameTask.setName("it-eng022-04-name-race");
            nameTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
            DatabaseNode nameDb = new DatabaseNode();
            nameDb.setId("src-c04-name");
            nameDb.setEnableConcurrentRead(true);
            nameDb.setConcurrentReadThreadNumber(2);
            TapTableMap<String, TapTable> nameTm = TapTableMap.create(nameDb.getId());
            nameTm.putNew("t1", new TapTable("t1"), "t1");
            nameTm.putNew("t2", new TapTable("t2"), "t2");
            when(nameCtx.getTaskDto()).thenReturn(nameTask);
            doReturn(nameDb).when(nameCtx).getNode();
            when(nameCtx.getTapTableMap()).thenReturn(nameTm);

            Map<Long, String> raceThreadNames = new ConcurrentHashMap<>();
            CountDownLatch releaseSubmitGate = new CountDownLatch(1);
            CountDownLatch twoQueued = new CountDownLatch(2);
            ExecutorService delayedPool = java.util.concurrent.Executors.newFixedThreadPool(2);
            HazelcastSourceConcurrentReadDataNode nameNode = new HazelcastSourceConcurrentReadDataNode(nameCtx) {
                @Override
                public boolean isRunning() {
                    return true;
                }

                @Override
                protected io.tapdata.dao.DoSnapshotFunctions checkFunctions(List<String> tableList) {
                    return new io.tapdata.dao.DoSnapshotFunctions(null, null, null, null, null);
                }

                @Override
                public void enqueue(com.tapdata.entity.TapdataEvent ev) {
                }

                @Override
                protected void doSnapshotInvoke(String tableName, io.tapdata.dao.DoSnapshotFunctions f, TapTable t, AtomicBoolean fb, String tid) {
                    raceThreadNames.put(Thread.currentThread().getId(), Thread.currentThread().getName());
                    twoQueued.countDown();
                    try {
                        twoQueued.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
            ReflectionTestUtils.setField(nameNode, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(nameNode, "syncProgress", new SyncProgress());
            ReflectionTestUtils.setField(nameNode, "endSnapshotLoop", new AtomicBoolean(false));
            // 替换线程池为门控包装：等主线程提交完全部 2 个任务（threadIndex 递增至 3）后再统一放行，确定性复现线程重名
            ExecutorService origPool = (ExecutorService) ReflectionTestUtils.getField(nameNode, "concurrentReadThreadPool");
            if (origPool != null) {
                origPool.shutdownNow();
            }
            AtomicInteger submittedTasks = new AtomicInteger(0);
            ExecutorService gatedPool = new java.util.concurrent.AbstractExecutorService() {
                @Override public void shutdown() { delayedPool.shutdown(); }
                @Override public List<Runnable> shutdownNow() { return delayedPool.shutdownNow(); }
                @Override public boolean isShutdown() { return delayedPool.isShutdown(); }
                @Override public boolean isTerminated() { return delayedPool.isTerminated(); }
                @Override public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException { return delayedPool.awaitTermination(timeout, unit); }
                @Override public void execute(Runnable command) {
                    delayedPool.execute(() -> {
                        try {
                            releaseSubmitGate.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        command.run();
                    });
                    if (submittedTasks.incrementAndGet() >= 2) {
                        releaseSubmitGate.countDown();
                    }
                }
            };
            ReflectionTestUtils.setField(nameNode, "concurrentReadThreadPool", gatedPool);
            try {
                Stage6BSnapshotSupport.invokePrivate(nameNode, "doSnapshot",
                        new Class<?>[]{List.class}, List.of("t1", "t2"));
                assertEquals(2, raceThreadNames.size(), "2 个不同工作线程应并发执行");
                assertEquals(1, new java.util.HashSet<>(raceThreadNames.values()).size(),
                        "主线程循环先完成 incrementAndGet 后，2 个不同线程应复现重名竞态，实际=" + raceThreadNames);
            } finally {
                releaseSubmitGate.countDown();
                twoQueued.countDown();
                delayedPool.shutdownNow();
                delayedPool.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.2-05 表数少于线程数（2 表 / 8 线程）空闲工作线程 poll 返回 null 安全退出")
    void eng02_2_05_fewerTablesThanThreadsIdleWorkersExitSafelyWithoutNpe() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c05_2t8");
        String t1 = pair.table() + "_1";
        String t2 = pair.table() + "_2";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(t1).bothTables(t2)) {
            for (String t : List.of(t1, t2)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.sourceJdbc(), t, 15);
            }

            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex);
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-05-2t-8threads",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 8);
            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();

            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(t1, fields), TaskFixture.TableModelSpec.table(t2, fields)),
                    "pg-2t8-" + Stage6BSnapshotSupport.randomSuffix(), 90);

            assertEquals(15L, pair.targetJdbc().count(t1));
            assertEquals(15L, pair.targetJdbc().count(t2));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "6 个空闲线程 poll 返回 null 不得抛 NPE");

            // 确认 8 个并发读工作线程在任务完结后全部退出无泄漏
            io.tapdata.testsupport.ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> Thread.getAllStackTraces().keySet().stream()
                            .noneMatch(t -> t.isAlive() && t.getName().startsWith("[initial-read-thread]-")),
                    "2 表 / 8 线程任务完结后全部 8 个工作线程必须安全退出无泄漏");

            // 直检空 poll 返回 null / "" 传给 processDoSnapshot:97 安全返回零 NPE
            DataProcessorContext emptyPollCtx = mock(DataProcessorContext.class);
            TaskDto emptyTaskDto = new TaskDto();
            emptyTaskDto.setId(new ObjectId());
            emptyTaskDto.setName("it-eng022-05-nullpoll");
            emptyTaskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
            emptyTaskDto.setSyncType(ParentTaskDto.TYPE_INITIAL_SYNC);
            DatabaseNode dbNode = new DatabaseNode();
            dbNode.setId("src-c05-nullpoll");
            dbNode.setEnableConcurrentRead(true);
            dbNode.setConcurrentReadThreadNumber(8);
            doReturn(emptyTaskDto).when(emptyPollCtx).getTaskDto();
            doReturn(dbNode).when(emptyPollCtx).getNode();
            HazelcastSourceConcurrentReadDataNode emptyPollNode = new HazelcastSourceConcurrentReadDataNode(emptyPollCtx);
            try {
                Stage6BSnapshotSupport.invokePrivate(emptyPollNode, "processDoSnapshot",
                        new Class<?>[]{String.class, AtomicBoolean.class}, null, new AtomicBoolean(true));
                Stage6BSnapshotSupport.invokePrivate(emptyPollNode, "processDoSnapshot",
                        new Class<?>[]{String.class, AtomicBoolean.class}, "", new AtomicBoolean(true));
            } finally {
                ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(emptyPollNode, "concurrentReadThreadPool");
                if (pool != null) {
                    pool.shutdownNow();
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.2-06 并发全量读断点重启跳过已完成表（OVER）仅并发补拉剩余表")
    void eng02_2_06_concurrentReadResumeSkipsOverTablesAndReadsRemainingOnly() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c06_res");
        List<String> doneTables = List.of(pair.table() + "_d1", pair.table() + "_d2", pair.table() + "_d3");
        List<String> todoTables = List.of(pair.table() + "_r1", pair.table() + "_r2", pair.table() + "_r3");
        List<String> allTables = new ArrayList<>();
        allTables.addAll(doneTables);
        allTables.addAll(todoTables);

        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())) {
            for (String t : allTables) {
                cleanup.bothTables(t);
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.sourceJdbc(), t, 10);
            }
            // 在目标库预置 3 张已完成表（10 行）及 3 张未完成表的空表结构（断点恢复不重新全量建表）
            for (String t : doneTables) {
                pair.targetJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.targetJdbc(), t, 10);
            }
            for (String t : todoTables) {
                pair.targetJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            }

            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex);
            String srcNodeId = "pg-c06-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-06-concurrent-resume",
                    pair.sourceSpec().id, pair.targetSpec().id, allTables);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 3);
            Stage6BSnapshotSupport.renameSourceNode(task, srcNodeId);

            // 预置 syncProgress.batchOffset：采用 BatchOffsetUtil 标准 Map 结构标前 3 张表 OVER、后 3 张表 RUNNING
            SyncProgress preProgress = new SyncProgress();
            preProgress.setSyncStage(com.tapdata.entity.SyncStage.INITIAL_SYNC.name());
            preProgress.setType(SyncProgress.Type.NORMAL);
            preProgress.setBatchOffsetObj(new LinkedHashMap<>());
            for (String dt : doneTables) {
                BatchOffsetUtil.updateBatchOffset(preProgress, dt, null, TableBatchReadStatus.OVER.name());
            }
            for (String tt : todoTables) {
                BatchOffsetUtil.updateBatchOffset(preProgress, tt, null, TableBatchReadStatus.RUNNING.name());
            }
            preProgress.setBatchOffset(PdkUtil.encodeOffset(preProgress.getBatchOffsetObj()));
            String progressKey = "[\"" + srcNodeId + "\",\"" + TaskDtoBuilder.TARGET_NODE_ID + "\"]";
            String progressJson = com.tapdata.constant.JSONUtil.obj2Json(preProgress);
            Map<String, Object> attrs = new LinkedHashMap<>();
            attrs.put("syncProgress", Map.of(progressKey, progressJson));
            task.setAttrs(attrs);

            Set<String> actuallyReadTables = ConcurrentHashMap.newKeySet();
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<BatchReadFuncAspect> readObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getState() == BatchReadFuncAspect.STATE_START
                        && aspect.getTable() != null) {
                    actuallyReadTables.add(aspect.getTable().getId());
                }
            };
            am.registerAspectObserver(BatchReadFuncAspect.class, 1, readObs);
            try (LogCapture jobLogs = LogCapture.startByNames("job-file-log-" + taskIdHex)) {
                List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
                List<TaskFixture.TableModelSpec> specs = allTables.stream()
                        .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
                TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                        Map.of(srcNodeId, specs));
                String taskId = harness.runtime().submitTask(task);
                harness.trackTask(taskId);
                cleanup.task(taskId);
                // 写回 syncProgress 到 MockTM Task 文档（submitTask 会写初始 Task 文档，补确保 syncProgress 保留）
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

                for (String dt : doneTables) {
                    assertFalse(actuallyReadTables.contains(dt), "已完成表 " + dt + " 不应再触发源端 batchRead，实际读取=" + actuallyReadTables);
                    assertTrue(jobLogs.contains("TRACE", "Skip table [" + dt + "] in batch read, reason: last task, this table has been completed batch read"),
                            "已完成表 " + dt + " 必须记录恢复跳表 TRACE 日志");
                    assertEquals(10L, pair.targetJdbc().count(dt));
                }
                for (String tt : todoTables) {
                    assertTrue(actuallyReadTables.contains(tt), "未完成表 " + tt + " 必须被并发补拉");
                    assertEquals(10L, pair.targetJdbc().count(tt));
                }
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            } finally {
                am.unregisterAspectObserver(BatchReadFuncAspect.class, readObs);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.2-07 并发全量读运行期 removeTables 动态删表跳过且其余表零受影响")
    void eng02_2_07_concurrentReadRemoveTablesSkipsRemovedAndSyncsOthers() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c07_rm");
        List<String> fourTables = List.of(
                pair.table() + "_t1", pair.table() + "_t2", pair.table() + "_t3", pair.table() + "_t4");
        String taskIdHex = harness.newObjectIdHex();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .task(taskIdHex)) {
            for (String t : fourTables) {
                cleanup.bothTables(t);
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.sourceJdbc(), t, 8);
            }

            // 在同一个真实 PG 并发任务中提交完整 4 表（并发度 2）：
            // 前 2 个工作线程各自从 tapTableQueue 领取首表后，在首表 batchRead 钩子中从活节点的 tapTableQueue.peek()
            // 选取一张尚未领取的真实队列中表注入 liveSrc.removeTables，再放行全部在途线程，
            // 使后续领取到该表时确定命中 HazelcastSourceConcurrentReadDataNode:109-113 跳过！
            String srcNodeId = "pg-c07-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto realTask = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-07-pg-live-remove",
                    pair.sourceSpec().id, pair.targetSpec().id, fourTables);
            Stage6BSnapshotSupport.configureConcurrentRead(realTask, true, 2);

            Set<String> actuallyReadTables = ConcurrentHashMap.newKeySet();
            AtomicBoolean injectedRemove = new AtomicBoolean(false);
            AtomicReference<String> dynamicallyRemovedTable = new AtomicReference<>();
            CountDownLatch removeInjected = new CountDownLatch(1);
            try (LogCapture jobLogs = LogCapture.startByNames("job-file-log-" + taskIdHex);
                 AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(taskIdHex, srcNodeId, cn -> {
                BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                    actuallyReadTables.add(tapTable.getId());
                    if (injectedRemove.compareAndSet(false, true)) {
                        var liveSrc = Stage6BSnapshotSupport.findLiveSourceNode(taskIdHex);
                        assertNotNull(liveSrc, "必须获取到运行中真实 HazelcastSourceConcurrentReadDataNode");
                        @SuppressWarnings("unchecked")
                        Queue<String> queue = (Queue<String>) ReflectionTestUtils.getField(liveSrc, "tapTableQueue");
                        assertNotNull(queue, "运行中节点 tapTableQueue 不应为 null");
                        String candidate = queue.peek();
                        assertNotNull(candidate, "4 表并发 2 时 tapTableQueue 必须尚存未领取表供运行期动态删除");
                        dynamicallyRemovedTable.set(candidate);
                        ReflectionTestUtils.setField(liveSrc, "removeTables", new CopyOnWriteArrayList<>(List.of(candidate)));
                        removeInjected.countDown();
                    }
                    // 确保两个初始在途工作线程均等待 removeTables 注入完成后再继续从队列领取后续表
                    removeInjected.await(15, TimeUnit.SECONDS);
                    orig.batchRead(ctx, tapTable, offset, bs, consumer);
                });
            })) {
                List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
                List<TaskFixture.TableModelSpec> specs = fourTables.stream()
                        .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), realTask, specs, srcNodeId, 90);

                String removed = dynamicallyRemovedTable.get();
                assertNotNull(removed, "全量首表期间必须向运行中节点动态注入一张未领取表到 removeTables");
                Set<String> expectedKept = new java.util.LinkedHashSet<>(fourTables);
                expectedKept.remove(removed);

                assertFalse(actuallyReadTables.contains(removed),
                        "同一真实任务中动态删除的表 " + removed + " 严禁触发源端 batchRead，实际读取=" + actuallyReadTables);
                assertEquals(expectedKept, actuallyReadTables, "其余 3 张保留表必须全部读取");
                for (String kept : expectedKept) {
                    assertEquals(8L, pair.targetJdbc().count(kept), "保留表 " + kept + " 应完整同步 8 行");
                }
                assertFalse(pair.targetJdbc().tableExists(removed) && pair.targetJdbc().count(removed) > 0,
                        "动态跳过的表 " + removed + " 不得同步数据到目标库");
                assertTrue(jobLogs.contains("TRACE", "Table " + removed + " is detected that it has been removed, the snapshot read will be skipped"),
                        "任务 TRACE 日志必须打印动态删表跳过日志，removed=" + removed);
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            }
        }
    }

    @Test
    @DisplayName("ENG-02.2-08 并发全量读单表抛带 cause 异常时停止领取队列尾表并稳态收口 error")
    void eng02_2_08_singleTableExceptionWithCauseStopsClaimingTailAndReachesError() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c08_err");
        List<String> tables = new ArrayList<>();
        String taskIdHex = harness.newObjectIdHex();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .task(taskIdHex).taskRetry(taskIdHex)) {
            for (int i = 1; i <= 10; i++) {
                String t = pair.table() + "_" + i;
                tables.add(t);
                cleanup.bothTables(t);
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + t + "\" (id, name) VALUES (?, ?)", 1, "r1");
            }

            String srcNodeId = "pg-c08-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-08-single-table-fail",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 3);
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            Set<String> enteredTables = ConcurrentHashMap.newKeySet();
            Set<String> claimedAfterError = ConcurrentHashMap.newKeySet();
            AtomicReference<String> failingTable = new AtomicReference<>();
            CountDownLatch failureTriggered = new CountDownLatch(1);
            CountDownLatch errorReported = new CountDownLatch(1);
            AtomicBoolean nodeStoppedByError = new AtomicBoolean(false);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, srcNodeId, cn -> {
                        BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                            if (nodeStoppedByError.get()) {
                                claimedAfterError.add(tapTable.getId());
                            }
                            enteredTables.add(tapTable.getId());
                            if (failingTable.compareAndSet(null, tapTable.getId())) {
                                failureTriggered.countDown();
                                throw new IllegalStateException("pg-table1-boom", new RuntimeException("root-io-cause"));
                            }
                            // 其余在途 2 线程等待首表抛错且节点置 running=false 后再放行，严禁出错后再领取队列尾表
                            failureTriggered.await(15, TimeUnit.SECONDS);
                            errorReported.await(5, TimeUnit.SECONDS);
                            orig.batchRead(ctx, tapTable, offset, bs, consumer);
                        });
                    })) {
                List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
                List<TaskFixture.TableModelSpec> specs = tables.stream()
                        .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task, specs, srcNodeId);
                try {
                    assertTrue(failureTriggered.await(45, TimeUnit.SECONDS), "首表必须触发预设故障哨兵");
                    harness.awaitTaskError(taskId, 60);
                    nodeStoppedByError.set(true);
                    errorReported.countDown();
                    List<Map<String, Object>> errs = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                    String errText = String.valueOf(errs);
                    assertTrue(errText.contains("root-io-cause") || errText.contains("pg-table1-boom"),
                            "错误事件必须精准定位首表注入的带 cause 异常哨兵（非任意错误），实际=" + errText);
                    assertNotNull(failingTable.get(), "必须记录首个触发故障的表名");
                    assertTrue(enteredTables.contains(failingTable.get()), "故障首表必须在已领取集合中");
                    assertTrue(enteredTables.size() >= 1 && enteredTables.size() <= 3,
                            "并发度=3 时仅允许初始在途的 <=3 张表进入 batchRead，严禁继续领取队列尾表，entered=" + enteredTables);
                    assertTrue(claimedAfterError.isEmpty(),
                            "错误停机后严禁新增领取任何尾表，actual claimedAfterError=" + claimedAfterError);
                } finally {
                    errorReported.countDown();
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.2-09 并发全量读抛无 cause 的 TapCodeException 触发 errorHandle(null) 缺陷回归")
    void eng02_2_09_tapCodeExceptionWithoutCauseTriggersErrorHandleNullDefect() {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto tDto = new TaskDto();
        tDto.setId(new ObjectId());
        tDto.setName("it-eng022-09-nocause");
        tDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
        DatabaseNode dbNode = new DatabaseNode();
        dbNode.setId("src-c09");
        dbNode.setEnableConcurrentRead(true);
        dbNode.setConcurrentReadThreadNumber(2);
        TapTableMap<String, TapTable> tm = TapTableMap.create(dbNode.getId());
        tm.putNew("t_fail", new TapTable("t_fail"), "t_fail");
        when(ctx.getTaskDto()).thenReturn(tDto);
        doReturn(dbNode).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tm);

        List<Throwable> handledThrowables = new CopyOnWriteArrayList<>();
        List<com.tapdata.entity.TapdataEvent> enqueuedEvents = new CopyOnWriteArrayList<>();
        AtomicBoolean running = new AtomicBoolean(true);
        TapCodeException noCauseEx = new TapCodeException("36001", "concurrent-no-cause-error");
        class DirectSnapshotConcurrentNode extends HazelcastSourceConcurrentReadDataNode {
            DirectSnapshotConcurrentNode(DataProcessorContext c) {
                super(c);
            }

            void runDoSnapshot(List<String> tables) {
                doSnapshot(tables);
            }

            @Override
            public boolean isRunning() {
                return running.get();
            }

            @Override
            protected io.tapdata.dao.DoSnapshotFunctions checkFunctions(List<String> tableList) {
                return new io.tapdata.dao.DoSnapshotFunctions(null, null, null, null, null);
            }

            @Override
            public void enqueue(com.tapdata.entity.TapdataEvent ev) {
                enqueuedEvents.add(ev);
            }

            @Override
            protected void doSnapshotInvoke(String tableName, io.tapdata.dao.DoSnapshotFunctions f, TapTable t, AtomicBoolean fb, String tid) {
                // 无 cause 的 TapCodeException 经 handleThrowable:560 原样重新抛出至 startConcurrentReadConsumer:68
                throw noCauseEx;
            }

            @Override
            public synchronized TapCodeException errorHandle(Throwable throwable, String errorMessage, Runnable beforeStop) {
                // 模拟真实错误停机（置 running=false），保证修复 errorHandle(e) 后不会以 running=true 误入未初始化 eventQueue
                running.set(false);
                handledThrowables.add(throwable);
                return wrapTapCodeException(throwable);
            }
        }
        DirectSnapshotConcurrentNode node = new DirectSnapshotConcurrentNode(ctx);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "syncProgress", new SyncProgress());
        ReflectionTestUtils.setField(node, "endSnapshotLoop", new AtomicBoolean(false));
        ReflectionTestUtils.setField(node, "skipErrorTable", io.tapdata.task.skiperrortable.ISkipErrorTable.EMPTY);

        try {
            // 严格正确期望：修复后 startConcurrentReadConsumer 应把原始 TapCodeException(36001) 交给 errorHandle，
            // 令节点停机（running=false）、保留原始异常且不向队列发射 TapdataCompleteSnapshotEvent
            ItAssertions.expectKnownDefectException(
                    "tapdata/tapdata-baseit#117/ENG-DEF-TBD-6B-01",
                    "HazelcastSourceConcurrentReadDataNode#startConcurrentReadConsumer:68-71 调 errorHandle(e.getCause()) 对无 cause 的 TapCodeException 传 null，触发 wrapTapCodeException 抛 IllegalArgumentException('Input exception cannot be null')",
                    CompletionException.class,
                    "Input exception cannot be null",
                    () -> {
                        node.runDoSnapshot(Collections.singletonList("t_fail"));
                        assertFalse(running.get(), "errorHandle 触发后节点必须停机（running=false）");
                        assertEquals(1, handledThrowables.size(), "errorHandle 应被调用 1 次");
                        assertEquals(noCauseEx, handledThrowables.get(0), "必须将原始 TapCodeException(36001) 传入 errorHandle");
                        assertTrue(enqueuedEvents.stream().noneMatch(e -> e instanceof com.tapdata.entity.TapdataCompleteSnapshotEvent),
                                "异常停机后严禁再发射 TapdataCompleteSnapshotEvent");
                    });
        } finally {
            ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(node, "concurrentReadThreadPool");
            if (pool != null) {
                pool.shutdownNow();
            }
        }
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static void seedRows(DirectDbVerifiers.DirectJdbcVerifier jdbc, String table, int count) throws Exception {
        try (Connection conn = jdbc.openConnection();
             PreparedStatement ps = conn.prepareStatement("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)")) {
            for (int i = 1; i <= count; i++) {
                ps.setInt(1, i);
                ps.setString(2, "row_" + i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }
}
