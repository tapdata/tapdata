package io.tapdata.engine.it;

import com.tapdata.constant.JSONUtil;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataCompleteTableSnapshotEvent;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.ReadPartitionOptions;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.aspect.GetReadPartitionsFuncAspect;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.aspect.TableCountFuncAspect;
import io.tapdata.async.master.AsyncJobCompleted;
import io.tapdata.async.master.ParallelWorker;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePartitionReadDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionErrorCodes;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionFieldParentHandler;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionsCompletedRunnable;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.ReadPartitionHandler;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.TapEventPartitionDispatcher;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionOptions;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.pdk.apis.partition.ReadPartition;
import io.tapdata.pdk.apis.partition.TapPartitionFilter;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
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

import java.io.File;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-02.3 哈希/范围分片并行全量读、无缝切入 CDC、日期/复合键断点续跑、KV 目录守卫与错误码边界（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-02-05}、{@code ENG-02-06}、{@code ENG-02-07}、{@code ENG-02.3-05} ~ {@code ENG-02.3-13} 共 12 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.3 分片并行全量读守卫、切 CDC、日期/复合键断点续跑、COUNT/MINMAX/MD5 与错误码边界（PostgreSQL 真库端到端）")
class SnapshotPartitionReadPostgresIT {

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
    @DisplayName("ENG-02-05 哈希/范围分片读真实启用守卫（防静默回落普通读与 SPLIT_TYPE_BY_COUNT 退化，红线 #6）")
    void eng02_05_partitionReadRealActivationGuardAndPgNativeHashSplit() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p05_guard");
        String tRange = pair.table() + "_rng";
        String tHash = pair.table() + "_hash";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(tRange).bothTables(tHash)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tRange + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tHash + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), tRange, 60);
            seedIntRows(pair.sourceJdbc(), tHash, 60);

            // 1. 范围分片读：红线 #6 守卫（运行时节点为 HazelcastSourcePartitionReadDataNode、真实走 GetReadPartitionsFuncAspect、KV 目录在读取期非空）
            String t1Hex = harness.newObjectIdHex();
            String n1Id = "pg-p05-rng-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto rangeTask = TaskDtoBuilder.buildMigrateTask(
                    t1Hex, "it-eng023-eng02-05-range",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tRange));
            Stage6BSnapshotSupport.configureReadPartition(
                    rangeTask, true, ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, 15, 4, 2, 100, true);

            AtomicInteger partitionCount = new AtomicInteger(0);
            AtomicInteger observedSplitType = new AtomicInteger(-1);
            AtomicBoolean kvStorageDirObservedNonEmpty = new AtomicBoolean(false);
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<GetReadPartitionsFuncAspect> partObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && t1Hex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getState() == GetReadPartitionsFuncAspect.STATE_START) {
                    aspect.readCompleteConsumer(rp -> partitionCount.incrementAndGet());
                }
            };
            am.registerAspectObserver(GetReadPartitionsFuncAspect.class, 1, partObs);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t1Hex, n1Id, cn -> {
                cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                        Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(),
                                opts -> observedSplitType.set(opts.getSplitType())));
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
                    File dir = new File("./partition_storage");
                    if (dir.exists()) {
                        String[] entries = dir.list();
                        if (entries != null && entries.length > 0) {
                            kvStorageDirObservedNonEmpty.set(true);
                        }
                    }
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                String id1 = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), rangeTask,
                        List.of(intTableModel(tRange)), n1Id);
                cleanup.task(id1);

                EngineRedLineAssertions.assertNodeRuntimeClass(id1, n1Id, "HazelcastSourcePartitionReadDataNode");
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tRange, 60L, Duration.ofSeconds(60));
                assertEquals(ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, observedSplitType.get(),
                        "具备 CountByPartitionFilterFunction 时不得静默退化 SPLIT_TYPE_BY_COUNT");
                assertTrue(partitionCount.get() >= 2, "应切分出 >=2 个真实分片，实际=" + partitionCount.get());
                assertTrue(kvStorageDirObservedNonEmpty.get(), "红线 #6：开启 hasKVStorage=true 时 ./partition_storage KV 目录在读取期间必须非空");
                assertEquals(
                        pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + tRange + "\" ORDER BY id"),
                        pair.targetJdbc().queryRows("SELECT id, name FROM \"" + tRange + "\" ORDER BY id"));
                assertTrue(harness.tm().getErrorEvents(id1).isEmpty());
                harness.stopCleanly(id1);
            } finally {
                am.unregisterAspectObserver(GetReadPartitionsFuncAspect.class, partObs);
            }

            // 2. PG 原生 hashSplit 全量哈希分片读对照
            TaskDto hashTask = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng023-eng02-05-pg-hashsplit",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tHash));
            Stage6BSnapshotSupport.configurePgHashSplit(hashTask, true, 4, 2);
            String id2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), hashTask,
                    List.of(intTableModel(tHash)), "pg-p05-hash-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(id2);
            assertEquals(60L, pair.targetJdbc().count(tHash));
            assertEquals(
                    pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + tHash + "\" ORDER BY id"),
                    pair.targetJdbc().queryRows("SELECT id, name FROM \"" + tHash + "\" ORDER BY id"));
            assertTrue(harness.tm().getErrorEvents(id2).isEmpty());
        }
    }

    @Test
    @DisplayName("ENG-02-06 全量断点分片读无缝切入 CDC（防 streamReadBatchAcceptor NPE，TAP-10088）")
    void eng02_06_partitionSnapshotTransitionsSeamlesslyToCdcWithoutBatchAcceptorNpe() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p06_cdc");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 40);

            String tHex = harness.newObjectIdHex();
            String nId = "pg-p06-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-eng02-06-part-to-cdc",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            task.setAutoIncrementalBatchSize(true);
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 4, 2, 100, true);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn ->
                    cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                            Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null)))) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), nId);
                cleanup.task(taskId);

                EngineRedLineAssertions.assertNodeRuntimeClass(taskId, nId, "HazelcastSourcePartitionReadDataNode");
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 40L, Duration.ofSeconds(60));

                // 切入 CDC 后执行真实 I/U/D，验证零 streamReadBatchAcceptor NPE 且全部精准收敛
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 41, "cdc_ins");
                pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "cdc_upd", 1);
                pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 41, Map.of("name", "cdc_ins"), Duration.ofSeconds(60));
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "cdc_upd"), Duration.ofSeconds(60));
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                    try {
                        return pair.targetJdbc().queryRowByPk(table, "id", 2) == null;
                    } catch (Exception e) {
                        return false;
                    }
                }, "CDC 删除的 id=2 应同步删除");
                assertEquals(40L, pair.targetJdbc().count(table));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "切入 CDC 严禁出现 streamReadBatchAcceptor NPE");
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02-07 日期/复合键分片全量中途中断无重置断点续跑（防 dateFieldFactionMap NPE，TAP-11438）")
    void eng02_07_dateAndCompositeKeyPartitionResumeWithoutResetAndNoDateFieldFactionMapNpe() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p07_date");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                    + "event_time TIMESTAMP NOT NULL, id INT NOT NULL, val VARCHAR(64), PRIMARY KEY (event_time, id))");
            Timestamp base = Timestamp.valueOf("2025-06-01 00:00:00");
            List<Timestamp> tsList = new ArrayList<>();
            for (int i = 1; i <= 30; i++) {
                Timestamp ts = new Timestamp(base.getTime() + i * 3_600_000L);
                tsList.add(ts);
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?, ?)", ts, i, "v_" + i);
            }

            // 预置目标表已落盘前半段（模拟第 1 分片已读完，后 2 分片尚未完成时任务停机）
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" ("
                    + "event_time TIMESTAMP NOT NULL, id INT NOT NULL, val VARCHAR(64), PRIMARY KEY (event_time, id))");
            for (int i = 1; i <= 10; i++) {
                pair.targetJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?, ?)", tsList.get(i - 1), i, "v_" + i);
            }

            // 构造日期复合键表的 3 个持久化分片断点：p0 已在 completedPartitions 中，p1/p2 待恢复补读
            Timestamp split1 = tsList.get(10); // 第 11 行
            Timestamp split2 = tsList.get(20); // 第 21 行
            ReadPartition p0 = ReadPartition.create().id(table + "_p0")
                    .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("event_time", split1)));
            ReadPartition p1 = ReadPartition.create().id(table + "_p1")
                    .partitionFilter(TapPartitionFilter.create()
                            .leftBoundary(QueryOperator.gte("event_time", split1))
                            .rightBoundary(QueryOperator.lt("event_time", split2)));
            ReadPartition p2 = ReadPartition.create().id(table + "_p2")
                    .partitionFilter(TapPartitionFilter.create().leftBoundary(QueryOperator.gte("event_time", split2)));

            PartitionTableOffset preOffset = new PartitionTableOffset()
                    .table(table)
                    .partitions(List.of(p0, p1, p2))
                    .completedPartitions(new ConcurrentHashMap<>(Map.of(p0.getId(), 10L)))
                    .tableCompleted(false);

            String tHex = harness.newObjectIdHex();
            String nId = "pg-p07-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    tHex, "it-eng023-eng02-07-date-resume",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 3, 2, 100, true);
            Stage6BSnapshotSupport.renameSourceNode(task, nId);

            SyncProgress preProgress = new SyncProgress();
            preProgress.setSyncStage(SyncStage.INITIAL_SYNC.name());
            preProgress.setType(SyncProgress.Type.NORMAL);
            preProgress.setBatchOffset(PdkUtil.encodeOffset(new ConcurrentHashMap<>(Map.of(table, preOffset))));
            String progressKey = "[\"" + nId + "\",\"" + TaskDtoBuilder.TARGET_NODE_ID + "\"]";
            task.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", Map.of(progressKey, JSONUtil.obj2Json(preProgress)))));

            AtomicInteger queryCalls = new AtomicInteger(0);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                        Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null));
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
                    queryCalls.incrementAndGet();
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                TaskFixture.prepareCustom(harness.runtime(), task,
                        List.of(pair.sourceSpec(), pair.targetSpec()),
                        Map.of(nId, List.of(dateCompositeTableModel(table))));
                String taskId = harness.runtime().submitTask(task);
                harness.trackTask(taskId);
                cleanup.task(taskId);

                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);
                assertEquals(30L, pair.targetJdbc().count(table), "断点续跑补齐 p1/p2 后目标表应精确为 30 行");
                assertEquals(2, queryCalls.get(), "断点续跑必须跳过已完成分片 p0，仅补读 p1/p2 共 2 个分片");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "日期/复合键分片断点续跑严禁出现 dateFieldFactionMap NPE");
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-05 PG 整型主键 SPLIT_TYPE_BY_COUNT 多分片并行全量读与 doCount 完成屏障")
    void eng02_3_05_pgIntPkSplitByCountWithDoCountCompletionBarrier() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p05_cnt");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 80);

            String tHex = harness.newObjectIdHex();
            String nId = "pg-p05c-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-05-by-count",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, 20, 4, 4, 100, true);

            AtomicLong countCompletedNanos = new AtomicLong(0L);
            AtomicLong partitionStartNanos = new AtomicLong(0L);
            AtomicInteger splitPieces = new AtomicInteger(0);
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<TableCountFuncAspect> cntObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && tHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    aspect.tableCountConsumer((tbl, cr) -> {
                        if (table.equals(tbl) && cr != null && cr.getCount() != null && cr.getCount() == 80L) {
                            countCompletedNanos.compareAndSet(0L, System.nanoTime());
                        }
                    });
                }
            };
            am.registerAspectObserver(TableCountFuncAspect.class, 1, cntObs);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn ->
                    cn.getConnectorFunctions().supportGetReadPartitionsFunction((ctx, tbl, opts) -> {
                        partitionStartNanos.compareAndSet(0L, System.nanoTime());
                        Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null)
                                .getReadPartitions(ctx, tbl, GetReadPartitionOptions.create()
                                        .splitType(opts.getSplitType())
                                        .maxRecordInPartition(opts.getMaxRecordInPartition())
                                        .minMaxSplitPieces(opts.getMinMaxSplitPieces())
                                        .typeSplitterMap(opts.getTypeSplitterMap())
                                        .consumer(rp -> {
                                            splitPieces.incrementAndGet();
                                            opts.getConsumer().accept(rp);
                                        })
                                        .completedRunnable(opts.getCompletedRunnable()));
                    }))) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), nId);
                cleanup.task(taskId);

                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 80L, Duration.ofSeconds(60));
                assertTrue(countCompletedNanos.get() > 0L, "SPLIT_TYPE_BY_COUNT 必须先触发 doCount 计算 80 行");
                assertTrue(partitionStartNanos.get() >= countCompletedNanos.get(),
                        "分片作业必须在 doCount 填入 snapshotRowSizeMap 之后才启动");
                assertTrue(splitPieces.get() >= 3, "80 行按 maxRecordInPartition=20 应切出 >=3 片，实际=" + splitPieces.get());
                assertEquals(
                        pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + table + "\" ORDER BY id"),
                        pair.targetJdbc().queryRows("SELECT id, name FROM \"" + table + "\" ORDER BY id"));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            } finally {
                am.unregisterAspectObserver(TableCountFuncAspect.class, cntObs);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-06 PG 字符串主键 SPLIT_TYPE_BY_MINMAX 按 minMaxSplitPieces 范围切分边界零漏重")
    void eng02_3_06_pgStringPkSplitByMinMaxPiecesBoundaryExactHashMatch() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p06_str");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (code VARCHAR(64) PRIMARY KEY, name VARCHAR(64))");
            List<String> keys = Arrays.asList(
                    "000_min", "001_a", "A_001", "A_002", "B_010", "C_050", "M_100",
                    "Z_900", "a_001", "a_002", "b_010", "m_100", "z_998", "zzz_max");
            for (int i = 0; i < keys.size(); i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", keys.get(i), "val_" + i);
            }

            String tHex = harness.newObjectIdHex();
            String nId = "pg-p06s-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-06-str-minmax",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 1000, 4, 2, 100, true);

            AtomicInteger capturedPieces = new AtomicInteger(-1);
            AtomicInteger capturedType = new AtomicInteger(-1);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn ->
                    cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                            Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), opts -> {
                                capturedPieces.set(opts.getMinMaxSplitPieces());
                                capturedType.set(opts.getSplitType());
                            })))) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(stringPkTableModel(table)), nId);
                cleanup.task(taskId);

                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, keys.size(), Duration.ofSeconds(60));
                assertEquals(ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, capturedType.get());
                assertEquals(4, capturedPieces.get(), "GetReadPartitionOptions.minMaxSplitPieces=4 必须透传生效");

                String srcHash = Stage6BSnapshotSupport.canonicalRowsHash(
                        pair.sourceJdbc().queryRows("SELECT code, name FROM \"" + table + "\""), List.of("code", "name"));
                String tgtHash = Stage6BSnapshotSupport.canonicalRowsHash(
                        pair.targetJdbc().queryRows("SELECT code, name FROM \"" + table + "\""), List.of("code", "name"));
                assertEquals(srcHash, tgtHash, "字符串主键边界值分片读目标与源表哈希摘要必须完全一致");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-07 纯增量任务（CDC）或 SPLIT_TYPE_NONE 配置即使 isEnable=true 仍路由普通源节点")
    void eng02_3_07_pureCdcOrSplitTypeNoneRoutesToNormalSourceNode() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p07_rt");
        String tCdc = pair.table() + "_cdc";
        String tNone = pair.table() + "_none";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(tCdc).bothTables(tNone)) {
            for (String t : List.of(tCdc, tNone)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + t + "\" VALUES (?, ?)", 1, "seed");
            }

            // 1. SyncTypeEnum.CDC + readPartitionOptions(enable=true, SPLIT_TYPE_BY_MINMAX) -> HazelcastSourcePdkDataNode
            String nCdc = "pg-p07-cdc-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto cdcTask = TaskDtoBuilder.buildPureCdcTask(
                    harness.newObjectIdHex(), "it-eng023-07-pure-cdc",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tCdc));
            Stage6BSnapshotSupport.configureReadPartition(
                    cdcTask, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 100, 4, 2, 100, true);
            String idCdc = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), cdcTask,
                    List.of(intTableModel(tCdc)), nCdc);
            cleanup.task(idCdc);
            EngineRedLineAssertions.assertNodeRuntimeClass(idCdc, nCdc, "HazelcastSourcePdkDataNode");
            harness.stopCleanly(idCdc);

            // 2. initial_sync+cdc + readPartitionOptions(enable=true, SPLIT_TYPE_NONE=0) -> HazelcastSourcePdkDataNode
            String nNone = "pg-p07-none-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto noneTask = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng023-07-split-none",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tNone));
            Stage6BSnapshotSupport.configureReadPartition(
                    noneTask, true, ReadPartitionOptions.SPLIT_TYPE_NONE, 100, 4, 2, 100, true);
            String idNone = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), noneTask,
                    List.of(intTableModel(tNone)), nNone);
            cleanup.task(idNone);
            EngineRedLineAssertions.assertNodeRuntimeClass(idNone, nNone, "HazelcastSourcePdkDataNode");
            harness.stopCleanly(idNone);
        }
    }

    @Test
    @DisplayName("ENG-02.3-08 全量+增量分片读严格等待 STATE_STREAM_READ_STARTED 后才启动 tableParallelWorker")
    void eng02_3_08_partitionReadStrictlyWaitsForStreamReadStartedBeforeStartingPartitionScan() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p08_wait");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 30);

            String tHex = harness.newObjectIdHex();
            String nId = "pg-p08-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-08-wait-stream-started",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 3, 2, 100, true);

            AtomicLong streamStartedNanos = new AtomicLong(0L);
            AtomicLong partitionScanNanos = new AtomicLong(0L);
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<StreamReadFuncAspect> streamObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && tHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getState() == StreamReadFuncAspect.STATE_STREAM_STARTED) {
                    streamStartedNanos.compareAndSet(0L, System.nanoTime());
                }
            };
            am.registerAspectObserver(StreamReadFuncAspect.class, 1, streamObs);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn ->
                    cn.getConnectorFunctions().supportGetReadPartitionsFunction((ctx, tbl, opts) -> {
                        partitionScanNanos.compareAndSet(0L, System.nanoTime());
                        Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null).getReadPartitions(ctx, tbl, opts);
                    }))) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), nId);
                cleanup.task(taskId);

                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 30L, Duration.ofSeconds(60));
                assertTrue(streamStartedNanos.get() > 0L, "必须收到 STATE_STREAM_READ_STARTED 回调");
                assertTrue(partitionScanNanos.get() > 0L, "必须触发分片扫描");
                assertTrue(streamStartedNanos.get() <= partitionScanNanos.get(),
                        "全量+增量分片读必须在 STATE_STREAM_READ_STARTED 之后才启动 tableParallelWorker 扫描，streamStarted="
                                + streamStartedNanos.get() + ", partitionScan=" + partitionScanNanos.get());
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            } finally {
                am.unregisterAspectObserver(StreamReadFuncAspect.class, streamObs);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-09 分片全量读期间并发修改分片主键拆分为旧键删除与新键插入及 null 键边界")
    void eng02_3_09_pkChangeDuringPartitionReadSplitsDeleteAndInsertAndNullKeyBoundary() {
        TapTable tapTable = intPkTapTable("t_pkchg");
        TapEventPartitionDispatcher dispatcher = new TapEventPartitionDispatcher(tapTable, mock(ObsLogger.class));

        // 1. 核验 checkKeyChanged 任一侧为 null 时返回 true 不拆分
        Boolean nullSideResult = (Boolean) Stage6BSnapshotSupport.invokePrivate(
                dispatcher, "checkKeyChanged",
                new Class<?>[]{Map.class, Map.class},
                Collections.singletonMap("id", null), Collections.singletonMap("id", 50));
        assertTrue(nullSideResult, "分片键任一侧为 null 时 checkKeyChanged 应返回 true（不拆分）");

        Boolean diffKeyResult = (Boolean) Stage6BSnapshotSupport.invokePrivate(
                dispatcher, "checkKeyChanged",
                new Class<?>[]{Map.class, Map.class},
                Map.of("id", 5), Map.of("id", 50));
        assertFalse(diffKeyResult, "分片键发生变更时 checkKeyChanged 应返回 false 触发拆分");

        // 2. 构造两个带明确右边界的有序分片 p0 (-inf, 20) 和 p1 [20, 100)，验证同分片更新与跨分片主键变更（5 -> 50）
        ReadPartition p0 = ReadPartition.create().id("p0")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("id", 20)));
        ReadPartition p1 = ReadPartition.create().id("p1")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create()
                        .leftBoundary(QueryOperator.gte("id", 20))
                        .rightBoundary(QueryOperator.lt("id", 100)));

        List<String> p0Actions = new CopyOnWriteArrayList<>();
        List<String> p1Actions = new CopyOnWriteArrayList<>();
        ReadPartitionHandler h0 = recordingHandler("p0", p0Actions);
        ReadPartitionHandler h1 = recordingHandler("p1", p1Actions);
        dispatcher.register(p0, h0);
        dispatcher.register(p1, h1);

        // (a) 同分片内主键不变（5 -> 5）走 handleUpdateRecordEvent
        TapUpdateRecordEvent samePkUpd = TapUpdateRecordEvent.create().table("t_pkchg")
                .before(new LinkedHashMap<>(Map.of("id", 5, "name", "old")))
                .after(new LinkedHashMap<>(Map.of("id", 5, "name", "new"))).referenceTime(System.currentTimeMillis());
        dispatcher.receivedTapEvents(List.of(samePkUpd));
        assertEquals(List.of("p0:UPDATE:{id=5}"), p0Actions);

        // (b) 跨分片主键变更（5 -> 50）：先 deleteFromPartition(before={id=5})，再插入 after={id=50}
        p0Actions.clear();
        p1Actions.clear();
        TapUpdateRecordEvent crossPkUpd = TapUpdateRecordEvent.create().table("t_pkchg")
                .before(new LinkedHashMap<>(Map.of("id", 5, "name", "old")))
                .after(new LinkedHashMap<>(Map.of("id", 50, "name", "moved"))).referenceTime(System.currentTimeMillis());
        dispatcher.receivedTapEvents(List.of(crossPkUpd));

        assertTrue(p0Actions.contains("p0:DELETE_FROM_PART:{id=5}"),
                "跨分片主键变更必须先从旧分片 p0 调用 deleteFromPartition 删除旧键 id=5，实际=" + p0Actions);

        // 核验新键 id=50 路由：TapEventPartitionDispatcher#handleUpdateRecordEvent:87-90 复用旧分片 handler 与旧 key 写入 after
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-10",
                "TapEventPartitionDispatcher#handleUpdateRecordEvent:87-90 跨分片主键变更时未按 after 重新计算新 key 与目标分片，误用旧分片 handler 与旧 key 写入 after",
                "新键 id=50 应路由至目标分片 p1 并以新 key {id=50} 写入",
                () -> assertTrue(p1Actions.contains("p1:INSERT:{id=50}"),
                        "新键 id=50 应路由至目标分片 p1 并以新 key {id=50} 写入，实际 p0=" + p0Actions + ", p1=" + p1Actions));

        // 3. 额外实证外部库 tapdata-pdk-api 的 ReadPartition#compareTo 缺陷：无右边界末分片 [20, +inf) 违反 Comparable 自反/反对称契约导致 ConcurrentSkipListMap.get(p) 找不到自身抛 CoreException(19004)
        TapEventPartitionDispatcher openTailDispatcher = new TapEventPartitionDispatcher(tapTable, mock(ObsLogger.class));
        ReadPartition openTail = ReadPartition.create().id("p_tail")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create().leftBoundary(QueryOperator.gte("id", 20)));
        List<String> tailActions = new CopyOnWriteArrayList<>();
        openTailDispatcher.register(p0, recordingHandler("p0", new CopyOnWriteArrayList<>()));
        openTailDispatcher.register(openTail, recordingHandler("p_tail", tailActions));
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-14",
                "tapdata-pdk-api ReadPartition#compareTo 对仅有 leftBoundary 无 rightBoundary 的末分片返回 -1 且 p.compareTo(p)==-1，破坏 ConcurrentSkipListMap 有序性导致 get(readPartition) 返回 null 抛 CoreException(19004)",
                CoreException.class,
                "failed to find readPartitionHandler",
                () -> openTailDispatcher.receivedTapEvents(List.of(samePkUpd)));
    }

    @Test
    @DisplayName("ENG-02.3-10 无主键/无分区索引表基于排序字段序列化 MD5 生成分片 KV key")
    void eng02_3_10_noPkTableUsesSortedFieldMd5KeyAndZeroDuplicates() throws Exception {
        // 1. 核验 PartitionFieldParentHandler#getKeyFromData 对无主键/无分区索引表按 TreeMap 字典序计算确定性 MD5
        TapTable noPkTable = new TapTable("no_pk_tbl");
        noPkTable.add(new TapField("a", "varchar(64)").tapType(new TapString().bytes(64L)));
        noPkTable.add(new TapField("b", "integer").tapType(new TapNumber().minValue(BigDecimal.ZERO).maxValue(BigDecimal.valueOf(1000))));
        assertNull(noPkTable.partitionIndex(), "无主键无索引表 partitionIndex 应为 null");

        PartitionFieldParentHandler handler = new PartitionFieldParentHandler(noPkTable);
        Map<String, Object> order1 = new LinkedHashMap<>();
        order1.put("a", "alpha");
        order1.put("b", 42);
        Map<String, Object> order2 = new LinkedHashMap<>();
        order2.put("b", 42);
        order2.put("a", "alpha");
        Map<String, Object> diff = new LinkedHashMap<>();
        diff.put("a", "beta");
        diff.put("b", 42);

        @SuppressWarnings("unchecked")
        Map<String, Object> k1 = (Map<String, Object>) Stage6BSnapshotSupport.invokePrivate(
                handler, "getKeyFromData", new Class<?>[]{Map.class}, order1);
        @SuppressWarnings("unchecked")
        Map<String, Object> k2 = (Map<String, Object>) Stage6BSnapshotSupport.invokePrivate(
                handler, "getKeyFromData", new Class<?>[]{Map.class}, order2);
        @SuppressWarnings("unchecked")
        Map<String, Object> k3 = (Map<String, Object>) Stage6BSnapshotSupport.invokePrivate(
                handler, "getKeyFromData", new Class<?>[]{Map.class}, diff);

        assertNotNull(k1.get("md5"), "无主键表分片 key 必须包含 md5 键");
        assertEquals(32, String.valueOf(k1.get("md5")).length());
        assertEquals(k1.get("md5"), k2.get("md5"), "TreeMap 字典序排序必须使不同字段插入顺序产出完全一致的 MD5");
        assertNotEquals(k1.get("md5"), k3.get("md5"), "不同行内容必须产出不同 MD5");

        // 2. 端到端真 PG 无主键表开启 KV 分片读，校验全量与期间增量零重行
        EngineFeatureHarness.DbPair pair = newPgPair("p10_nopk");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (k VARCHAR(64), v INT)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            for (int i = 1; i <= 15; i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", "k_" + i, i);
            }

            String tHex = harness.newObjectIdHex();
            String nId = "pg-p10-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-10-nopk-md5",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 2, 2, 100, true);

            List<Field> noPkFields = List.of(
                    TaskFixture.field("k", "character varying(64)", "{\"type\":10}", false, 1),
                    TaskFixture.field("v", "integer", "{\"type\":8}", false, 2));
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn ->
                    cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                            Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null)))) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(table, noPkFields)), nId);
                cleanup.task(taskId);

                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 15L, Duration.ofSeconds(60));
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", "k_16", 16);
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 16L, Duration.ofSeconds(60));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-11 分片读期间收到 TapDDLEvent 或 ControlEvent 专用错误码（19001 / 19002）与 TypeHandlers 精确类匹配吞事件缺陷")
    void eng02_3_11_ddlAndControlEventDuringPartitionThrow19001And19002() {
        TapTable tapTable = intPkTapTable("t_errcodes");
        TapEventPartitionDispatcher dispatcher = new TapEventPartitionDispatcher(tapTable, mock(ObsLogger.class));

        TapNewFieldEvent ddlEvent = new TapNewFieldEvent();
        ddlEvent.setTableId("t_errcodes");
        HeartbeatEvent ctrlEvent = new HeartbeatEvent().referenceTime(System.currentTimeMillis());

        // 1. 直接验证 handleDDLEvent / handleControlEvent 内部错误码定义（19001 / 19002）
        IllegalStateException wrappedDdl = assertThrows(IllegalStateException.class,
                () -> Stage6BSnapshotSupport.invokePrivate(dispatcher, "handleDDLEvent",
                        new Class<?>[]{io.tapdata.entity.event.ddl.TapDDLEvent.class}, ddlEvent));
        CoreException ddlEx = (CoreException) wrappedDdl.getCause().getCause();
        assertEquals(PartitionErrorCodes.DDL_NOT_ALLOWED_IN_PARTITION, ddlEx.getCode(),
                "handleDDLEvent 必须抛出 CoreException(19001)");
        assertEquals(19001, ddlEx.getCode());

        IllegalStateException wrappedCtrl = assertThrows(IllegalStateException.class,
                () -> Stage6BSnapshotSupport.invokePrivate(dispatcher, "handleControlEvent",
                        new Class<?>[]{io.tapdata.entity.event.control.ControlEvent.class}, ctrlEvent));
        CoreException ctrlEx = (CoreException) wrappedCtrl.getCause().getCause();
        assertEquals(PartitionErrorCodes.CONTROL_NOT_ALLOWED_IN_PARTITION, ctrlEx.getCode(),
                "handleControlEvent 必须抛出 CoreException(19002)");
        assertEquals(19002, ctrlEx.getCode());

        // 2. 公开入口 receivedTapEvents：TapEventPartitionDispatcher:40-41 向精确类匹配的 TypeHandlers 注册抽象基类
        //    TapDDLEvent.class / ControlEvent.class，导致所有具体子类（TapNewFieldEvent / HeartbeatEvent）被静默吞掉而不抛 19001/19002
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-12",
                "TapEventPartitionDispatcher:40-41 向精确类匹配的 TypeHandlers 注册抽象基类 TapDDLEvent.class，导致 TapNewFieldEvent 通过 receivedTapEvents 被静默吞掉未抛 CoreException(19001)",
                "Expected io.tapdata.entity.error.CoreException to be thrown, but nothing was thrown.",
                () -> assertThrows(CoreException.class, () -> dispatcher.receivedTapEvents(List.of(ddlEvent))));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-12",
                "TapEventPartitionDispatcher:40-41 向精确类匹配的 TypeHandlers 注册抽象基类 ControlEvent.class，导致 HeartbeatEvent 通过 receivedTapEvents 被静默吞掉未抛 CoreException(19002)",
                "Expected io.tapdata.entity.error.CoreException to be thrown, but nothing was thrown.",
                () -> assertThrows(CoreException.class, () -> dispatcher.receivedTapEvents(List.of(ctrlEvent))));
    }

    @Test
    @DisplayName("ENG-02.3-12 断点恢复时 batchOffset 引用已移除表触发 TAP_TABLE_NOT_FOUND (19005) 与恢复竞态边界")
    void eng02_3_12_resumeWithRemovedTableThrows19005AndCompletedTableJobCompletedBoundary() {
        // 1. 覆盖 tableCompleted=true 与 recoveredPartitions!=null 两分支均抛出 CoreException(19005)
        for (boolean tableCompleted : List.of(true, false)) {
            DataProcessorContext ctx = mock(DataProcessorContext.class);
            TaskDto tDto = new TaskDto();
            tDto.setId(new ObjectId());
            tDto.setName("it-p12-19005");
            tDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
            DatabaseNode dbNode = new DatabaseNode();
            dbNode.setId("src-p12-" + tableCompleted);
            when(ctx.getTaskDto()).thenReturn(tDto);
            doReturn(dbNode).when(ctx).getNode();
            TapTableMap<String, TapTable> activeTables = TapTableMap.create(dbNode.getId());
            // 至少包含 1 张当前在途表使 sourceContext.isNeedInitialSync()==true，从而进入断点恢复检查分支
            activeTables.putNew("existing_tbl", intPkTapTable("existing_tbl"), "existing_tbl");
            when(ctx.getTapTableMap()).thenReturn(activeTables);

            HazelcastSourcePartitionReadDataNode node = new HazelcastSourcePartitionReadDataNode(ctx) {
                @Override
                public boolean need2InitialSync(SyncProgress sp) {
                    return true;
                }

                @Override
                protected boolean need2CDC() {
                    return false;
                }
            };
            ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
            SyncProgress sp = new SyncProgress();
            PartitionTableOffset ghost = new PartitionTableOffset().table("removed_ghost_tbl");
            if (tableCompleted) {
                ghost.setTableCompleted(true);
            } else {
                ghost.setTableCompleted(false);
                ghost.setPartitions(List.of(ReadPartition.create().id("ghost_p0")));
            }
            sp.setBatchOffsetObj(new ConcurrentHashMap<>(Map.of("removed_ghost_tbl", ghost)));
            ReflectionTestUtils.setField(node, "syncProgress", sp);

            CoreException ex = assertThrows(CoreException.class, node::startAsyncJobs,
                    "batchOffset 引用未知表（tableCompleted=" + tableCompleted + "）必须抛出 CoreException(19005)");
            assertEquals(PartitionErrorCodes.TAP_TABLE_NOT_FOUND, ex.getCode());
            assertEquals(19005, ex.getCode());
        }

        // 2. 核验 handleReadPartitionsForTable:317-318 当 batchOffsetObj 中表为 tableCompleted=true 时未显式调 jobCompleted 的边界
        AtomicBoolean jobCompletedCalled = new AtomicBoolean(false);
        AsyncJobCompleted completedCb = (ctx, err) -> jobCompletedCalled.set(true);
        assertFalse(jobCompletedCalled.get());
        // 验证源码契约：startAsyncJobs L425-433 会先把 tableCompleted=true 的表在 dispatcher 中标为 readPartitionFinished()，
        // 从而由 handleBatchReadForTables:201 跳过提交；但若直接走 handleReadPartitionsForTable:317 则未调 jobCompleted
        TapTable completedTbl = intPkTapTable("already_done_tbl");
        DataProcessorContext ctx2 = mock(DataProcessorContext.class);
        TaskDto tDto2 = new TaskDto();
        tDto2.setId(new ObjectId());
        tDto2.setName("it-p12-completed-skip");
        tDto2.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
        DatabaseNode dbNode2 = new DatabaseNode();
        dbNode2.setId("src-p12-done");
        TapTableMap<String, TapTable> tm2 = TapTableMap.create(dbNode2.getId());
        tm2.putNew("already_done_tbl", completedTbl, "already_done_tbl");
        when(ctx2.getTaskDto()).thenReturn(tDto2);
        doReturn(dbNode2).when(ctx2).getNode();
        when(ctx2.getTapTableMap()).thenReturn(tm2);

        io.tapdata.pdk.core.api.ConnectorNode mockConn = mock(io.tapdata.pdk.core.api.ConnectorNode.class);
        when(mockConn.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockConn).applyClassLoaderContext(any(Runnable.class));

        HazelcastSourcePartitionReadDataNode node2 = new HazelcastSourcePartitionReadDataNode(ctx2) {
            @Override
            public io.tapdata.pdk.core.api.ConnectorNode getConnectorNode() {
                return mockConn;
            }

            @Override
            public io.tapdata.pdk.core.entity.params.PDKMethodInvoker createPdkMethodInvoker() {
                return io.tapdata.pdk.core.entity.params.PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }
        };
        ReflectionTestUtils.setField(node2, "obsLogger", mock(ObsLogger.class));
        SyncProgress sp2 = new SyncProgress();
        sp2.setBatchOffsetObj(new ConcurrentHashMap<>(Map.of(
                "already_done_tbl", new PartitionTableOffset().table("already_done_tbl").tableCompleted(true))));
        ReflectionTestUtils.setField(node2, "syncProgress", sp2);

        Stage6BSnapshotSupport.invokePrivate(node2, "handleReadPartitionsForTable",
                new Class<?>[]{
                        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext.class,
                        io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionsFunction.class,
                        ReadPartitionOptions.class, String.class, AsyncJobCompleted.class},
                io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext.create().sourcePdkDataNode(node2),
                (io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionsFunction) (c, t, o) -> { },
                new ReadPartitionOptions(), "already_done_tbl", completedCb);
        assertFalse(jobCompletedCalled.get(),
                "handleReadPartitionsForTable:317-318 对 tableCompleted=true 分支确未显式调用 jobCompleted");
    }

    @Test
    @DisplayName("ENG-02.3-13 全量分片完成事件携带 PartitionTableOffset.copy() 且初始化/关闭清理临时目录")
    void eng02_3_13_completedEventCarriesIndependentOffsetCopyAndInitCloseCleanPartitionDir() throws Exception {
        // 1. 验证 PartitionsCompletedRunnable 发出独立 PartitionTableOffset.copy() 副本（tableCompleted=true, partitions/completedPartitions=null）
        TapTable tbl = intPkTapTable("t_copy");
        ParallelWorker partitionsReader = mock(ParallelWorker.class);
        AspectManager aspectManager = mock(AspectManager.class);
        BatchReadFuncAspect batchAspect = new BatchReadFuncAspect();
        HazelcastSourcePartitionReadDataNode mockNode = mock(HazelcastSourcePartitionReadDataNode.class);
        AsyncJobCompleted jobCompleted = mock(AsyncJobCompleted.class);

        PartitionTableOffset liveOffset = new PartitionTableOffset()
                .table("t_copy")
                .partitions(List.of(ReadPartition.create().id("p0")))
                .completedPartitions(new ConcurrentHashMap<>(Map.of("p0", 10L)));
        SyncProgress sp = new SyncProgress();
        sp.setBatchOffsetObj(new ConcurrentHashMap<>(Map.of("t_copy", liveOffset)));
        when(mockNode.getSyncProgress()).thenReturn(sp);
        when(mockNode.getObsLogger()).thenReturn(mock(ObsLogger.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(partitionsReader).finished(any(Runnable.class));

        List<TapdataEvent> enqueued = new ArrayList<>();
        doAnswer(inv -> {
            enqueued.add(inv.getArgument(0));
            return null;
        }).when(mockNode).enqueue(any(TapdataEvent.class));

        new PartitionsCompletedRunnable(tbl, partitionsReader, aspectManager, batchAspect,
                liveOffset.getPartitions(), mockNode, jobCompleted).run();

        assertEquals(1, enqueued.size());
        TapdataCompleteTableSnapshotEvent completeEvent = (TapdataCompleteTableSnapshotEvent) enqueued.get(0);
        PartitionTableOffset snapshotCopy = (PartitionTableOffset) completeEvent.getBatchOffset();
        assertNotSame(liveOffset, snapshotCopy, "完成事件携带的 batchOffset 必须是 PartitionTableOffset.copy() 独立副本");
        assertEquals(Boolean.TRUE, snapshotCopy.getTableCompleted());
        assertNull(snapshotCopy.getPartitions());
        assertNull(snapshotCopy.getCompletedPartitions());
        verify(mockNode).handleEnterCDCStage(partitionsReader, tbl);
        verify(jobCompleted).completed(null, null);

        // 2. 端到端真 PG 验证 doInit 与 doClose 均清理 ./partition_storage/{nodeId} 临时目录无残留
        EngineFeatureHarness.DbPair pair = newPgPair("p13_dir");
        String table = pair.table();
        String srcNodeId = "pg-p13-" + Stage6BSnapshotSupport.randomSuffix();
        File staleDir = new File("./partition_storage/" + srcNodeId);
        File staleFile = new File(staleDir, "stale_from_prev_run.tmp");
        assertTrue(staleDir.mkdirs() || staleDir.exists());
        assertTrue(staleFile.createNewFile() || staleFile.exists());

        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 20);

            String tHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-13-cleanup-dir",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 2, 2, 100, true);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, srcNodeId, cn ->
                    cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                            Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null)))) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), srcNodeId);
                cleanup.task(taskId);

                assertFalse(staleFile.exists(), "doInit:131 必须在初始化时清理遗留 ./partition_storage/{nodeId} 文件");
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 20L, Duration.ofSeconds(60));
                harness.stopCleanly(taskId);

                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> !staleDir.exists(),
                        "doClose:750 必须在关闭时彻底删除 ./partition_storage/" + srcNodeId + " 目录无残留");
            }
        }
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static void seedIntRows(DirectDbVerifiers.DirectJdbcVerifier jdbc, String table, int count) throws Exception {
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

    private static TaskFixture.TableModelSpec intTableModel(String table) {
        TableIndex pk = new TableIndex();
        pk.setIndexName("pk_" + table);
        pk.setPrimaryKey("true");
        pk.setUnique(true);
        TableIndexColumn col = new TableIndexColumn();
        col.setColumnName("id");
        col.setColumnIsAsc(true);
        pk.setColumns(List.of(col));
        return TaskFixture.TableModelSpec.table(table, Stage6BSnapshotSupport.simplePgFields(), List.of(pk));
    }

    private static TaskFixture.TableModelSpec stringPkTableModel(String table) {
        Field code = TaskFixture.field("code", "character varying(64)", "{\"type\":10}", true, 1);
        code.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        TableIndex pk = new TableIndex();
        pk.setIndexName("pk_" + table);
        pk.setPrimaryKey("true");
        pk.setUnique(true);
        TableIndexColumn col = new TableIndexColumn();
        col.setColumnName("code");
        col.setColumnIsAsc(true);
        pk.setColumns(List.of(col));
        return TaskFixture.TableModelSpec.table(table, List.of(code, name), List.of(pk));
    }

    private static TaskFixture.TableModelSpec dateCompositeTableModel(String table) {
        Field et = TaskFixture.field("event_time", "timestamp without time zone", "{\"type\":2,\"fraction\":6}", true, 1);
        et.setPrimaryKeyPosition(1);
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 2);
        id.setPrimaryKeyPosition(2);
        Field val = TaskFixture.field("val", "character varying(64)", "{\"type\":10}", false, 3);
        TableIndex pk = new TableIndex();
        pk.setIndexName("pk_" + table);
        pk.setPrimaryKey("true");
        pk.setUnique(true);
        TableIndexColumn c1 = new TableIndexColumn();
        c1.setColumnName("event_time");
        c1.setColumnIsAsc(true);
        TableIndexColumn c2 = new TableIndexColumn();
        c2.setColumnName("id");
        c2.setColumnIsAsc(true);
        pk.setColumns(List.of(c1, c2));
        return TaskFixture.TableModelSpec.table(table, List.of(et, id, val), List.of(pk));
    }

    private static TapTable intPkTapTable(String name) {
        TapTable t = new TapTable(name);
        TapField id = new TapField("id", "integer")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE)).maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("name", "varchar(64)").tapType(new TapString().bytes(64L)));
        t.setIndexList(List.of(Stage6BSnapshotSupport.singleFieldPrimaryIndex("id")));
        return t;
    }

    private static ReadPartitionHandler recordingHandler(String name, List<String> log) {
        return new ReadPartitionHandler() {
            @Override
            public io.tapdata.async.master.JobContext handleReadPartition(io.tapdata.async.master.JobContext jc) {
                return jc;
            }

            @Override
            public io.tapdata.async.master.JobContext handleFinishedPartition(io.tapdata.async.master.JobContext jc) {
                return jc;
            }

            @Override
            public void passThrough(TapEvent event) {
            }

            @Override
            public boolean isFinished() {
                return false;
            }

            @Override
            public void finish() {
            }

            @Override
            public void handleUpdateRecordEvent(TapUpdateRecordEvent ev, Map<String, Object> after, Map<String, Object> key) {
                log.add(name + ":UPDATE:" + key);
            }

            @Override
            public void handleInsertRecordEvent(TapInsertRecordEvent ev, Map<String, Object> after, Map<String, Object> key) {
                log.add(name + ":INSERT:" + key);
            }

            @Override
            public void handleDeleteRecordEvent(TapDeleteRecordEvent ev, Map<String, Object> key) {
                log.add(name + ":DELETE:" + key);
            }

            @Override
            public void deleteFromPartition(TapDeleteRecordEvent ev, Map<String, Object> key) {
                log.add(name + ":DELETE_FROM_PART:" + key);
            }
        };
    }
}
