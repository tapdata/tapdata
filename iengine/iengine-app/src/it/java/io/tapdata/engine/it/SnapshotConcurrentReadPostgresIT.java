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
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng022-eng02-04-pg-conc",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            TaskDtoBuilder.configureBatchAndConcurrency(task, 50, null, null, null, null);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 3);

            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
            List<TaskFixture.TableModelSpec> specs = tables.stream()
                    .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), task, specs,
                    "pg-c04-" + Stage6BSnapshotSupport.randomSuffix(), 120);
            cleanup.task(taskId);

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
            String nA = "pg-rt-a-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskA = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng022-03-route-a",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tA));
            Stage6BSnapshotSupport.configureConcurrentRead(taskA, true, 2);
            String idA = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskA,
                    List.of(TaskFixture.TableModelSpec.table(tA, fields)), nA);
            cleanup.task(idA);
            EngineRedLineAssertions.assertNodeRuntimeClass(idA, nA, "HazelcastSourceConcurrentReadDataNode");
            harness.stopCleanly(idA);

            // B) 同时开 readPartitionOptions(enable=true, splitType!=NONE) -> 被 HazelcastSourcePartitionReadDataNode 抢占
            String nB = "pg-rt-b-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskB = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng022-03-route-b",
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
                String idB = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), taskB,
                        List.of(TaskFixture.TableModelSpec.table(tB, fields)), nB, 90);
                cleanup.task(idB);
                assertEquals("HazelcastSourcePartitionReadDataNode", classB.get(),
                        "同时开启分片读与并发读时，分片读优先级必须高于并发读");
            }

            // C) SYNC_TYPE_SYNC -> 普通 HazelcastSourcePdkDataNode
            String nC = "pg-rt-c-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskC = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng022-03-route-c",
                    pair.sourceSpec().id, tC, pair.targetSpec().id, tC, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            String idC = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), taskC,
                    List.of(TaskFixture.TableModelSpec.table(tC, fields)), nC);
            cleanup.task(idC);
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
            String srcNodeId = "pg-12t-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-04-12-tables-4-threads",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 4);

            AtomicInteger inFlight = new AtomicInteger(0);
            AtomicInteger maxInFlight = new AtomicInteger(0);
            Set<Long> distinctThreadIds = ConcurrentHashMap.newKeySet();
            List<String> observedThreadNames = new CopyOnWriteArrayList<>();
            CountDownLatch twoThreadsInFlight = new CountDownLatch(2);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, srcNodeId, cn -> {
                        BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                            distinctThreadIds.add(Thread.currentThread().getId());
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
                cleanup.task(taskId);

                assertTrue(maxInFlight.get() > 1, "4 线程并发读 12 表同时在途 batchRead 线程峰值必须 >1，实际=" + maxInFlight.get());
                assertTrue(distinctThreadIds.size() > 1, "实际参与 batchRead 的线程数必须 >1，实际=" + distinctThreadIds.size());
                assertTrue(observedThreadNames.stream().allMatch(n -> n.startsWith("[initial-read-thread]-")),
                        "工作线程名应全部为 [initial-read-thread]-*，实际=" + observedThreadNames);
                for (String t : tables) {
                    assertEquals(20L, pair.targetJdbc().count(t), "表 " + t + " 必须完整同步 20 行");
                }
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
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

            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng022-05-2t-8threads",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 8);
            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();

            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(t1, fields), TaskFixture.TableModelSpec.table(t2, fields)),
                    "pg-2t8-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(taskId);

            assertEquals(15L, pair.targetJdbc().count(t1));
            assertEquals(15L, pair.targetJdbc().count(t2));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "6 个空闲线程 poll 返回 null 不得抛 NPE");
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
            try {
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
        String keep1 = pair.table() + "_k1";
        String removed = pair.table() + "_rm";
        String keep2 = pair.table() + "_k2";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(keep1).bothTables(removed).bothTables(keep2)) {
            for (String t : List.of(keep1, removed, keep2)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                seedRows(pair.sourceJdbc(), t, 8);
            }

            // 直接在真实 HazelcastSourceConcurrentReadDataNode 实例上预置 removeTables=[removed]，验证跳过日志、移除表名及仅读其余表
            DataProcessorContext ctx = mock(DataProcessorContext.class);
            TaskDto tDto = new TaskDto();
            tDto.setId(new ObjectId());
            tDto.setName("it-eng022-07-rm");
            tDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
            DatabaseNode dbNode = new DatabaseNode();
            dbNode.setId("src-c07-rm");
            dbNode.setEnableConcurrentRead(true);
            dbNode.setConcurrentReadThreadNumber(2);
            TapTableMap<String, TapTable> tm = TapTableMap.create(dbNode.getId());
            for (String t : List.of(keep1, removed, keep2)) {
                tm.putNew(t, new TapTable(t), t);
            }
            when(ctx.getTaskDto()).thenReturn(tDto);
            doReturn(dbNode).when(ctx).getNode();
            when(ctx.getTapTableMap()).thenReturn(tm);

            Set<String> readTables = ConcurrentHashMap.newKeySet();
            ObsLogger mockLogger = mock(ObsLogger.class);
            List<String> rmList = new CopyOnWriteArrayList<>(List.of(removed));
            HazelcastSourceConcurrentReadDataNode node = new HazelcastSourceConcurrentReadDataNode(ctx) {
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
                    readTables.add(tableName);
                }
            };
            ReflectionTestUtils.setField(node, "obsLogger", mockLogger);
            ReflectionTestUtils.setField(node, "syncProgress", new SyncProgress());
            ReflectionTestUtils.setField(node, "endSnapshotLoop", new AtomicBoolean(false));
            ReflectionTestUtils.setField(node, "removeTables", rmList);
            try {
                Stage6BSnapshotSupport.invokePrivate(node, "doSnapshot",
                        new Class<?>[]{List.class}, List.of(keep1, removed, keep2));
                assertEquals(Set.of(keep1, keep2), readTables, "removed 表必须被跳过，其余两表全部读取");
                assertFalse(rmList.contains(removed), "跳过后 removed 应从 removeTables 中移除");
                org.mockito.Mockito.verify(mockLogger).trace(
                        org.mockito.ArgumentMatchers.eq("Table {} is detected that it has been removed, the snapshot read will be skipped"),
                        org.mockito.ArgumentMatchers.eq(removed));
            } finally {
                ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(node, "concurrentReadThreadPool");
                if (pool != null) {
                    pool.shutdownNow();
                }
            }

            // 同时端到端验证其余表在真 PG 并发同步下 100% 落库一致
            TaskDto realTask = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng022-07-pg-keep",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(keep1, keep2));
            Stage6BSnapshotSupport.configureConcurrentRead(realTask, true, 2);
            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), realTask,
                    List.of(TaskFixture.TableModelSpec.table(keep1, fields), TaskFixture.TableModelSpec.table(keep2, fields)),
                    "pg-c07-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(taskId);
            assertEquals(8L, pair.targetJdbc().count(keep1));
            assertEquals(8L, pair.targetJdbc().count(keep2));
            assertFalse(pair.targetJdbc().tableExists(removed));
        }
    }

    @Test
    @DisplayName("ENG-02.2-08 并发全量读单表抛带 cause 异常时停止领取队列尾表并稳态收口 error")
    void eng02_2_08_singleTableExceptionWithCauseStopsClaimingTailAndReachesError() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("c08_err");
        List<String> tables = new ArrayList<>();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())) {
            for (int i = 1; i <= 10; i++) {
                String t = pair.table() + "_" + i;
                tables.add(t);
                cleanup.bothTables(t);
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + t + "\" (id, name) VALUES (?, ?)", 1, "r1");
            }

            String taskIdHex = harness.newObjectIdHex();
            String srcNodeId = "pg-c08-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng022-08-single-table-fail",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            Stage6BSnapshotSupport.configureConcurrentRead(task, true, 3);
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            Set<String> enteredTables = ConcurrentHashMap.newKeySet();
            String failingTable = tables.get(0);
            CountDownLatch failureTriggered = new CountDownLatch(1);
            CountDownLatch errorReported = new CountDownLatch(1);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, srcNodeId, cn -> {
                        BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                            enteredTables.add(tapTable.getId());
                            if (failingTable.equals(tapTable.getId())) {
                                failureTriggered.countDown();
                                throw new IllegalStateException("pg-table1-boom", new RuntimeException("root-io-cause"));
                            }
                            // 其余在途工作线程等待首表抛错并触发 errorHandle 置 running=false 后再放行，避免 10 张 1 行表在故障传播前被瞬间领空
                            failureTriggered.await(5, TimeUnit.SECONDS);
                            errorReported.await(2, TimeUnit.SECONDS);
                            orig.batchRead(ctx, tapTable, offset, bs, consumer);
                        });
                    })) {
                List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
                List<TaskFixture.TableModelSpec> specs = tables.stream()
                        .map(t -> TaskFixture.TableModelSpec.table(t, fields)).toList();
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task, specs, srcNodeId);
                cleanup.task(taskId);
                try {
                    harness.awaitTaskError(taskId, 60);
                    errorReported.countDown();
                    List<Map<String, Object>> errs = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                    assertFalse(errs.isEmpty(), "单表抛带 cause 异常必须上报 errorEvents 并稳态收口 error");
                    assertTrue(enteredTables.size() < tables.size(),
                            "置 running=false 后队列尾表不应继续被领取，entered=" + enteredTables.size() + " / " + tables.size());
                } finally {
                    errorReported.countDown();
                    TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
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
                return true;
            }

            @Override
            protected io.tapdata.dao.DoSnapshotFunctions checkFunctions(List<String> tableList) {
                return new io.tapdata.dao.DoSnapshotFunctions(null, null, null, null, null);
            }

            @Override
            protected void doSnapshotInvoke(String tableName, io.tapdata.dao.DoSnapshotFunctions f, TapTable t, AtomicBoolean fb, String tid) {
                // 无 cause 的 TapCodeException 经 handleThrowable:560 原样重新抛出至 startConcurrentReadConsumer:68
                throw noCauseEx;
            }

            @Override
            public synchronized TapCodeException errorHandle(Throwable throwable, String errorMessage, Runnable beforeStop) {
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
            // 严格正确期望：startConcurrentReadConsumer 应把原始 TapCodeException(36001) 交给 errorHandle，而不是传 e.getCause()==null 导致 IllegalArgumentException("Input exception cannot be null")
            ItAssertions.expectKnownDefectException(
                    "tapdata/tapdata-baseit#117/ENG-DEF-TBD-6B-01",
                    "HazelcastSourceConcurrentReadDataNode#startConcurrentReadConsumer:68-71 调 errorHandle(e.getCause()) 对无 cause 的 TapCodeException 传 null，触发 wrapTapCodeException 抛 IllegalArgumentException('Input exception cannot be null')",
                    CompletionException.class,
                    "Input exception cannot be null",
                    () -> {
                        node.runDoSnapshot(Collections.singletonList("t_fail"));
                        assertEquals(1, handledThrowables.size());
                        assertEquals(noCauseEx, handledThrowables.get(0));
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
