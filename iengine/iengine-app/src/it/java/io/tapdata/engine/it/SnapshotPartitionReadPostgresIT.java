package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.functions.connector.source.BatchCountFunction;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionOptions;
import io.tapdata.pdk.apis.functions.connector.source.StreamReadFunction;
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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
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

            // 1. 范围分片读：红线 #6 守卫（运行时节点为 HazelcastSourcePartitionReadDataNode、真实走 GetReadPartitionsFuncAspect、本节点专属 KV 目录非空）
            String t1Hex = harness.newObjectIdHex();
            String n1Id = "pg-p05-rng-" + Stage6BSnapshotSupport.randomSuffix();
            File nodeKvDir = new File("./partition_storage/" + n1Id);
            cleanup.task(t1Hex).dir(nodeKvDir);
            TaskDto rangeTask = TaskDtoBuilder.buildMigrateTask(
                    t1Hex, "it-eng023-eng02-05-range",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tRange));
            Stage6BSnapshotSupport.configureReadPartition(
                    rangeTask, true, ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, 15, 4, 2, 100, true);

            AtomicInteger partitionCount = new AtomicInteger(0);
            AtomicInteger observedSplitType = new AtomicInteger(-1);
            AtomicBoolean nodeKvDirObservedNonEmpty = new AtomicBoolean(false);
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
                    // 仅核查本节点专属 ./partition_storage/{n1Id}，绝不依赖共享根目录残留
                    if (nodeKvDir.exists()) {
                        String[] entries = nodeKvDir.list();
                        if (entries != null && entries.length > 0) {
                            nodeKvDirObservedNonEmpty.set(true);
                        }
                    }
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                String id1 = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), rangeTask,
                        List.of(intTableModel(tRange)), n1Id);

                EngineRedLineAssertions.assertNodeRuntimeClass(id1, n1Id, "HazelcastSourcePartitionReadDataNode");
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tRange, 60L, Duration.ofSeconds(60));
                assertEquals(ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, observedSplitType.get(),
                        "具备 CountByPartitionFilterFunction 时不得静默退化 SPLIT_TYPE_BY_COUNT");
                assertTrue(partitionCount.get() >= 2, "应切分出 >=2 个真实分片，实际=" + partitionCount.get());
                assertTrue(nodeKvDirObservedNonEmpty.get(),
                        "红线 #6：开启 hasKVStorage=true 时本节点专属 KV 目录 " + nodeKvDir + " 在读取期间必须非空");
                assertEquals(
                        pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + tRange + "\" ORDER BY id"),
                        pair.targetJdbc().queryRows("SELECT id, name FROM \"" + tRange + "\" ORDER BY id"));
                assertTrue(harness.tm().getErrorEvents(id1).isEmpty());
                harness.stopCleanly(id1);
            } finally {
                am.unregisterAspectObserver(GetReadPartitionsFuncAspect.class, partObs);
            }

            // 2. PG 原生 hashSplit 全量哈希分片读对照：验证实际走了 hashSplit 多线程分片回调而非普通单线程读
            String t2Hex = harness.newObjectIdHex();
            String n2Id = "pg-p05-hash-" + Stage6BSnapshotSupport.randomSuffix();
            cleanup.task(t2Hex);
            TaskDto hashTask = TaskDtoBuilder.buildFullSyncTask(
                    t2Hex, "it-eng023-eng02-05-pg-hashsplit",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tHash));
            Stage6BSnapshotSupport.configurePgHashSplit(hashTask, true, 4, 2);
            Set<String> hashCallbackThreads = ConcurrentHashMap.newKeySet();
            List<Object> observedHashOffsets = new CopyOnWriteArrayList<>();
            AtomicInteger hashCallbackBatches = new AtomicInteger(0);
            try (AutoCloseable hashHook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t2Hex, n2Id, cn -> {
                BatchReadFunction origBr = cn.getConnectorFunctions().getBatchReadFunction();
                cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) ->
                        origBr.batchRead(ctx, tapTable, offset, bs, (events, off) -> {
                            hashCallbackThreads.add(Thread.currentThread().getName());
                            hashCallbackBatches.incrementAndGet();
                            if (off != null) {
                                observedHashOffsets.add(off);
                            }
                            consumer.accept(events, off);
                        }));
            })) {
                String id2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), hashTask,
                        List.of(intTableModel(tHash)), n2Id, 90);
                assertEquals(60L, pair.targetJdbc().count(tHash));
                assertEquals(
                        pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + tHash + "\" ORDER BY id"),
                        pair.targetJdbc().queryRows("SELECT id, name FROM \"" + tHash + "\" ORDER BY id"));
                // PG batchReadWithHashSplit(maxSplit=4) 会为 4 个哈希桶分别拉取触发 >=2 批（普通读 batchSize=500 仅 1 批）
                assertTrue(hashCallbackBatches.get() >= 2,
                        "PG 原生 hashSplit(maxSplit=4) 60 行应触发多哈希桶分批回调（而非普通单批），实际批次数="
                                + hashCallbackBatches.get() + ", threads=" + hashCallbackThreads + ", offsets=" + observedHashOffsets);
                assertTrue(harness.tm().getErrorEvents(id2).isEmpty());
            }
        }
    }

    @Test
    @DisplayName("ENG-02-06 全量断点分片读无缝切入 CDC（防 streamReadBatchAcceptor NPE，TAP-10088）")
    void eng02_06_partitionSnapshotTransitionsSeamlesslyToCdcWithoutBatchAcceptorNpe() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p06_cdc");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p06-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 40);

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
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p07-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                    + "event_time TIMESTAMP NOT NULL, id INT NOT NULL, val VARCHAR(64), PRIMARY KEY (event_time, id))");
            Timestamp base = Timestamp.valueOf("2025-06-01 00:00:00");
            for (int i = 1; i <= 30; i++) {
                Timestamp ts = new Timestamp(base.getTime() + i * 3_600_000L);
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?, ?)", ts, i, "v_" + i);
            }

            // 真实两阶段中断 + 无重置断点续跑：
            // 阶段 1：真实启动 3 分片全量任务（maxPartitionConcurrency=1 保证按 p0->p1->p2 顺序执行），
            //        p0 读完登记 completedPartitions -> p1 读取并携带含 p0 的 batchOffset 刷盘至 MockTM 后，
            //        暂停在 p2 读取钩子并等待 MockTM 真实持久化 completedPartitions(size>=1) 后真实中断任务；
            // 阶段 2：无重置 resubmitExistingTask 重启，跳过已持久化完成的 p0（仅补读剩余分片），逐行逐列对账 30 行且零 dateFieldFactionMap NPE！
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    tHex, "it-eng023-eng02-07-date-real-resume",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 3, 1, 100, true);
            Stage6BSnapshotSupport.renameSourceNode(task, nId);

            AtomicBoolean resumePhase = new AtomicBoolean(false);
            AtomicInteger phase1QueryCalls = new AtomicInteger(0);
            AtomicInteger phase2QueryCalls = new AtomicInteger(0);
            CountDownLatch enteredThirdPartitionInPhase1 = new CountDownLatch(1);
            CountDownLatch releasePhase1Pause = new CountDownLatch(1);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                        Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null));
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
                    if (!resumePhase.get()) {
                        int n = phase1QueryCalls.incrementAndGet();
                        if (n == 3) {
                            enteredThirdPartitionInPhase1.countDown();
                            releasePhase1Pause.await(60, TimeUnit.SECONDS);
                            throw new InterruptedException("phase1-simulated-stop-before-p2");
                        }
                        if (n > 3) {
                            throw new InterruptedException("phase1-simulated-stop-tail");
                        }
                    } else {
                        phase2QueryCalls.incrementAndGet();
                    }
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                TaskFixture.prepareCustom(harness.runtime(), task,
                        List.of(pair.sourceSpec(), pair.targetSpec()),
                        Map.of(nId, List.of(dateCompositeTableModel(table))));
                String taskId = harness.runtime().submitTask(task);
                harness.trackTask(taskId);

                ObjectMapper om = new ObjectMapper();
                AtomicInteger persistedCompletedBeforeStop = new AtomicInteger(0);
                try {
                    assertTrue(enteredThirdPartitionInPhase1.await(60, TimeUnit.SECONDS),
                            "阶段 1 应完成 p0/p1 并进入第 3 个分片等待中断");
                    // 等待 p0/p1 数据真实写入目标库且 MockTM 的 syncProgress.batchOffset 中已持久化至少 1 个已完成分片
                    EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 20L, Duration.ofSeconds(60));
                    ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                        int c = maxPersistedCompletedPartitions(harness.tm().getSyncProgressHistory(taskId), table, om);
                        persistedCompletedBeforeStop.set(c);
                        return c >= 1;
                    }, "阶段 1 中断前 MockTM syncProgress.batchOffset 必须已持久化 completedPartitions（>=1）");

                    long countBeforeStop = pair.targetJdbc().count(table);
                    assertTrue(countBeforeStop >= 10L && countBeforeStop < 30L,
                            "阶段 1 中断时目标表应处于部分同步态（[10, 30)），实际=" + countBeforeStop);

                    // 真实停机中断阶段 1：先发停机请求并等待源节点真实进入 !isRunning() 状态后再放行阻塞的 p2，
                    // 防止 p2 在停机生效前提前跑完把 tableCompleted 置为 true
                    harness.runtime().requestStopTask(taskId);
                    ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100), () -> {
                        var liveSrc = Stage6BSnapshotSupport.findLiveSourceNode(tHex);
                        return liveSrc == null || !Boolean.TRUE.equals(
                                Stage6BSnapshotSupport.invokePrivate(liveSrc, "isRunning", new Class<?>[0]));
                    }, "等待 Stop-Task-Operation-Handler 真实将阶段 1 源节点置为停止态");
                    releasePhase1Pause.countDown();
                    harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
                } finally {
                    releasePhase1Pause.countDown();
                }

                // 阶段 2：无重置重启，仅补读未完成分片并自然 complete（注：停机刷盘也可能把 p1 一并落盘）
                int finalPersistedCompleted = maxPersistedCompletedPartitions(harness.tm().getSyncProgressHistory(taskId), table, om);
                assertTrue(finalPersistedCompleted >= 1 && finalPersistedCompleted < 3,
                        "阶段 1 停机后持久化已完成分片数应在 [1, 2]，实际=" + finalPersistedCompleted);
                resumePhase.set(true);
                harness.runtime().resubmitExistingTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

                assertEquals(30L, pair.targetJdbc().count(table), "无重置断点续跑后目标表应精确为 30 行");
                assertEquals(3 - finalPersistedCompleted, phase2QueryCalls.get(),
                        "断点续跑必须跳过已持久化完成的 " + finalPersistedCompleted + " 个分片，仅补读剩余分片");
                assertEquals(
                        pair.sourceJdbc().queryRows("SELECT event_time, id, val FROM \"" + table + "\" ORDER BY event_time, id"),
                        pair.targetJdbc().queryRows("SELECT event_time, id, val FROM \"" + table + "\" ORDER BY event_time, id"),
                        "断点续跑后目标 30 行必须与源表逐行逐列 100% 一致");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "日期/复合键分片断点续跑严禁出现 dateFieldFactionMap NPE");
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-05 PG 整型主键 SPLIT_TYPE_BY_COUNT 多分片并行全量读与 doCount 完成屏障")
    void eng02_3_05_pgIntPkSplitByCountWithDoCountCompletionBarrier() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p05_cnt");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p05c-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 80);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-05-by-count",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_COUNT, 20, 4, 4, 100, true);

            CountDownLatch countEntered = new CountDownLatch(1);
            CountDownLatch allowCountFinish = new CountDownLatch(1);
            CountDownLatch partitionStarted = new CountDownLatch(1);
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
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                // 挂起真实 BatchCountFunction，证明计数完成前分片作业严格阻塞不启动
                BatchCountFunction origCount = cn.getConnectorFunctions().getBatchCountFunction();
                cn.getConnectorFunctions().supportBatchCount((ctx, tbl) -> {
                    if (table.equals(tbl.getId())) {
                        countEntered.countDown();
                        allowCountFinish.await(15, TimeUnit.SECONDS);
                    }
                    return origCount.count(ctx, tbl);
                });
                cn.getConnectorFunctions().supportGetReadPartitionsFunction((ctx, tbl, opts) -> {
                    partitionStartNanos.compareAndSet(0L, System.nanoTime());
                    partitionStarted.countDown();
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
                });
            })) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), nId);
                try {
                    assertTrue(countEntered.await(45, TimeUnit.SECONDS), "必须先进入 doCount 计数阶段");
                    // 计数挂起期间，分片作业在 400ms 观测窗口内严禁提前启动（实证完成屏障！）
                    assertFalse(partitionStarted.await(400, TimeUnit.MILLISECONDS),
                            "doCount 未放行前，分片作业严禁越过完成屏障提前启动");
                    allowCountFinish.countDown();

                    assertTrue(partitionStarted.await(45, TimeUnit.SECONDS), "放行 doCount 后分片作业必须立即启动");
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
                    allowCountFinish.countDown();
                }
            } finally {
                am.unregisterAspectObserver(TableCountFuncAspect.class, cntObs);
            }
        }

        // 2. 补充真正进入异步计数分支（tapTableMap.size() == 101 > ASYNCLY_COUNT_SNAPSHOT_ROW_SIZE_TABLE_THRESHOLD=100）
        //    与 HazelcastSourcePartitionReadDataNode:189-195 异步计数等待屏障的受控验证：
        //    挂起 Snapshot-Row-Size-Query-Thread 异步计数期间，table#t_000 分片作业绝不能提前提交；放行后立即提交。
        verifyAsyncCountCompletionBarrierAbove100Tables();
    }

    private void verifyAsyncCountCompletionBarrierAbove100Tables() throws Exception {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto tDto = new TaskDto();
        tDto.setId(new ObjectId());
        tDto.setName("it-p05-async-count-barrier");
        tDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
        DatabaseNode dbNode = new DatabaseNode();
        dbNode.setId("src-p05-async-barrier");
        ReadPartitionOptions opts = new ReadPartitionOptions();
        opts.setEnable(true);
        opts.setSplitType(ReadPartitionOptions.SPLIT_TYPE_BY_COUNT);
        opts.setMaxRecordInPartition(20);
        opts.setPartitionThreadCount(1);
        dbNode.setReadPartitionOptions(opts);

        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create(dbNode.getId());
        for (int i = 0; i < 101; i++) {
            String tn = String.format("t_%03d", i);
            tapTableMap.putNew(tn, intPkTapTable(tn), tn);
        }
        when(ctx.getTaskDto()).thenReturn(tDto);
        doReturn(dbNode).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);
        when(ctx.getDatabaseType()).thenReturn(new com.tapdata.entity.DatabaseTypeEnum.DatabaseType());

        CountDownLatch asyncCountEntered = new CountDownLatch(1);
        CountDownLatch allowAsyncCountFinish = new CountDownLatch(1);
        CountDownLatch jobSubmitted = new CountDownLatch(1);
        AtomicReference<String> asyncCountThreadName = new AtomicReference<>();
        AtomicLong asyncCountFinishedNanos = new AtomicLong(0L);
        AtomicLong jobSubmittedNanos = new AtomicLong(0L);
        List<String> submittedJobIds = new CopyOnWriteArrayList<>();
        AtomicBoolean nodeRunning = new AtomicBoolean(true);

        io.tapdata.pdk.apis.functions.ConnectorFunctions fns = new io.tapdata.pdk.apis.functions.ConnectorFunctions();
        fns.supportCountByPartitionFilterFunction((c, tbl, flt) -> 80L);
        fns.supportBatchCount((c, tbl) -> {
            asyncCountThreadName.set(Thread.currentThread().getName());
            asyncCountEntered.countDown();
            allowAsyncCountFinish.await(15, TimeUnit.SECONDS);
            asyncCountFinishedNanos.set(System.nanoTime());
            return 80L;
        });
        fns.supportGetReadPartitionsFunction((c, tbl, o) -> { });

        io.tapdata.pdk.core.api.ConnectorNode mockConn = mock(io.tapdata.pdk.core.api.ConnectorNode.class);
        when(mockConn.getConnectorFunctions()).thenReturn(fns);
        when(mockConn.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockConn).applyClassLoaderContext(any(Runnable.class));

        ParallelWorker recordingWorker = mock(ParallelWorker.class);
        doAnswer(inv -> {
            String jobId = inv.getArgument(0);
            submittedJobIds.add(jobId);
            jobSubmittedNanos.compareAndSet(0L, System.nanoTime());
            jobSubmitted.countDown();
            return null;
        }).when(recordingWorker).job(org.mockito.ArgumentMatchers.anyString(), any(), any());
        io.tapdata.async.master.JobMaster mockAsyncMaster = mock(io.tapdata.async.master.JobMaster.class);
        when(mockAsyncMaster.createAsyncParallelWorker(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(recordingWorker);

        HazelcastSourcePartitionReadDataNode asyncNode = new HazelcastSourcePartitionReadDataNode(ctx) {
            @Override
            protected boolean isRunning() {
                return nodeRunning.get();
            }

            @Override
            public io.tapdata.pdk.core.api.ConnectorNode getConnectorNode() {
                return mockConn;
            }

            @Override
            public io.tapdata.pdk.core.entity.params.PDKMethodInvoker createPdkMethodInvoker() {
                return io.tapdata.pdk.core.entity.params.PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }
        };
        ReflectionTestUtils.setField(asyncNode, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(asyncNode, "asyncMaster", mockAsyncMaster);
        ReflectionTestUtils.setField(asyncNode, "sourceRunnerFirstTime", new AtomicBoolean(false));
        SyncProgress sp = new SyncProgress();
        sp.setBatchOffsetObj(new ConcurrentHashMap<>());
        ReflectionTestUtils.setField(asyncNode, "syncProgress", sp);

        io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext pdkSourceCtx =
                io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext.create()
                        .sourcePdkDataNode(asyncNode)
                        .pendingInitialSyncTables(List.of("t_000"))
                        .needCDC(false);

        AtomicReference<Throwable> driverError = new AtomicReference<>();
        CountDownLatch driverDone = new CountDownLatch(1);
        Thread driver = new Thread(() -> {
            try {
                Stage6BSnapshotSupport.invokePrivate(asyncNode, "handleBatchReadForTables",
                        new Class<?>[]{io.tapdata.async.master.JobContext.class},
                        io.tapdata.async.master.JobContext.create(null).context(pdkSourceCtx));
            } catch (Throwable t) {
                driverError.set(t);
            } finally {
                driverDone.countDown();
            }
        }, "it-p05-async-barrier-driver");
        driver.start();
        try {
            assertTrue(asyncCountEntered.await(15, TimeUnit.SECONDS),
                    "101 张表 (>100) 必须进入 asyncCountTable 异步计数线程执行 batchCount, driverError=" + driverError.get());
            assertNotNull(asyncCountThreadName.get());
            assertTrue(asyncCountThreadName.get().startsWith("Snapshot-Row-Size-Query-Thread-"),
                    "必须由异步计数线程 Snapshot-Row-Size-Query-Thread-* 执行而非同步线程，实际=" + asyncCountThreadName.get());
            // 挂起异步计数期间，HazelcastSourcePartitionReadDataNode:189-195 屏障必须阻塞 table#t_000 分片作业提交
            assertFalse(jobSubmitted.await(450, TimeUnit.MILLISECONDS),
                    "异步计数尚未写入 snapshotRowSizeMap 前，table#t_000 分片作业严禁越过等待屏障提前提交");

            allowAsyncCountFinish.countDown();
            assertTrue(jobSubmitted.await(15, TimeUnit.SECONDS),
                    "放行异步计数写入 snapshotRowSizeMap 后，table#t_000 分片作业必须立即提交");
            assertTrue(driverDone.await(15, TimeUnit.SECONDS), "handleBatchReadForTables 驱动线程应正常退出");
            if (driverError.get() != null) {
                fail("受控异步屏障验证不应抛出异常: " + driverError.get(), driverError.get());
            }
            assertEquals(List.of("table#t_000"), submittedJobIds, "应提交 table#t_000 分片作业");
            assertTrue(jobSubmittedNanos.get() >= asyncCountFinishedNanos.get(),
                    "分片作业提交时间戳必须严格晚于异步计数完成时间");
            @SuppressWarnings("unchecked")
            Map<String, Long> rowSizeMap = (Map<String, Long>) ReflectionTestUtils.getField(asyncNode, "snapshotRowSizeMap");
            assertNotNull(rowSizeMap);
            assertEquals(80L, rowSizeMap.get("t_000"), "snapshotRowSizeMap 必须记录异步计数结果 80L");
        } finally {
            nodeRunning.set(false);
            allowAsyncCountFinish.countDown();
            driver.interrupt();
            driver.join(5_000L);
            java.util.concurrent.ExecutorService pool =
                    (java.util.concurrent.ExecutorService) ReflectionTestUtils.getField(asyncNode, "snapshotRowSizeThreadPool");
            if (pool != null) {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-06 PG 字符串主键 SPLIT_TYPE_BY_MINMAX 按 minMaxSplitPieces 范围切分边界零漏重")
    void eng02_3_06_pgStringPkSplitByMinMaxPiecesBoundaryExactHashMatch() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p06_str");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p06s-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (code VARCHAR(64) PRIMARY KEY, name VARCHAR(64))");
            List<String> keys = Arrays.asList(
                    "000_min", "001_a", "A_001", "A_002", "B_010", "C_050", "M_100",
                    "Z_900", "a_001", "a_002", "b_010", "m_100", "z_998", "zzz_max");
            for (int i = 0; i < keys.size(); i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", keys.get(i), "val_" + i);
            }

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
        String cdcTaskHex = harness.newObjectIdHex();
        String noneTaskHex = harness.newObjectIdHex();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(tCdc).bothTables(tNone).task(cdcTaskHex).task(noneTaskHex)) {
            for (String t : List.of(tCdc, tNone)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + t + "\" VALUES (?, ?)", 1, "seed");
            }

            // 1. SyncTypeEnum.CDC + readPartitionOptions(enable=true, SPLIT_TYPE_BY_MINMAX) -> HazelcastSourcePdkDataNode
            String nCdc = "pg-p07-cdc-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto cdcTask = TaskDtoBuilder.buildPureCdcTask(
                    cdcTaskHex, "it-eng023-07-pure-cdc",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tCdc));
            Stage6BSnapshotSupport.configureReadPartition(
                    cdcTask, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 100, 4, 2, 100, true);
            String idCdc = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), cdcTask,
                    List.of(intTableModel(tCdc)), nCdc);
            EngineRedLineAssertions.assertNodeRuntimeClass(idCdc, nCdc, "HazelcastSourcePdkDataNode");
            harness.stopCleanly(idCdc);

            // 2. initial_sync+cdc + readPartitionOptions(enable=true, SPLIT_TYPE_NONE=0) -> HazelcastSourcePdkDataNode
            String nNone = "pg-p07-none-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto noneTask = TaskDtoBuilder.buildMigrateTask(
                    noneTaskHex, "it-eng023-07-split-none",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tNone));
            Stage6BSnapshotSupport.configureReadPartition(
                    noneTask, true, ReadPartitionOptions.SPLIT_TYPE_NONE, 100, 4, 2, 100, true);
            String idNone = harness.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), noneTask,
                    List.of(intTableModel(tNone)), nNone);
            EngineRedLineAssertions.assertNodeRuntimeClass(idNone, nNone, "HazelcastSourcePdkDataNode");
            harness.stopCleanly(idNone);
        }
    }

    @Test
    @DisplayName("ENG-02.3-08 全量+增量分片读严格等待 STATE_STREAM_READ_STARTED 后才启动 tableParallelWorker")
    void eng02_3_08_partitionReadStrictlyWaitsForStreamReadStartedBeforeStartingPartitionScan() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("p08_wait");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p08-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 30);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-08-wait-stream-started",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 3, 2, 100, true);

            CountDownLatch streamReadEntered = new CountDownLatch(1);
            CountDownLatch allowStreamStarted = new CountDownLatch(1);
            CountDownLatch partitionScanStarted = new CountDownLatch(1);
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
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                // 挂起 StreamReadFunction，在未调用 streamReadStarted 前证明 tableParallelWorker 严禁启动
                StreamReadFunction origStream = cn.getConnectorFunctions().getStreamReadFunction();
                cn.getConnectorFunctions().supportStreamRead((ctx, tables, offset, bs, consumer) -> {
                    streamReadEntered.countDown();
                    allowStreamStarted.await(15, TimeUnit.SECONDS);
                    origStream.streamRead(ctx, tables, offset, bs, consumer);
                });
                cn.getConnectorFunctions().supportGetReadPartitionsFunction((ctx, tbl, opts) -> {
                    partitionScanNanos.compareAndSet(0L, System.nanoTime());
                    partitionScanStarted.countDown();
                    Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null).getReadPartitions(ctx, tbl, opts);
                });
            })) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), nId);
                try {
                    assertTrue(streamReadEntered.await(45, TimeUnit.SECONDS), "必须进入 StreamReadFunction");
                    assertFalse(partitionScanStarted.await(400, TimeUnit.MILLISECONDS),
                            "在 streamReadStarted() 未回调前，分片扫描严禁提前启动");
                    allowStreamStarted.countDown();

                    assertTrue(partitionScanStarted.await(45, TimeUnit.SECONDS), "回调 streamReadStarted 后分片扫描必须立即启动");
                    EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 30L, Duration.ofSeconds(60));
                    assertTrue(streamStartedNanos.get() > 0L, "必须收到 STATE_STREAM_READ_STARTED 回调");
                    assertTrue(partitionScanNanos.get() > 0L, "必须触发分片扫描");
                    assertTrue(streamStartedNanos.get() <= partitionScanNanos.get(),
                            "全量+增量分片读必须在 STATE_STREAM_READ_STARTED 之后才启动 tableParallelWorker 扫描，streamStarted="
                                    + streamStartedNanos.get() + ", partitionScan=" + partitionScanNanos.get());
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                    harness.stopCleanly(taskId);
                } finally {
                    allowStreamStarted.countDown();
                }
            } finally {
                am.unregisterAspectObserver(StreamReadFuncAspect.class, streamObs);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-09 分片全量读期间并发修改分片主键拆分为旧键删除与新键插入及 null 键边界")
    void eng02_3_09_pkChangeDuringPartitionReadSplitsDeleteAndInsertAndNullKeyBoundary() throws Exception {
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

        // 2. 使用 assertAll 彻底隔离 6B-10 与 6B-14（tapdata-common-lib），避免任一修复触发 XPASS 时短路另一项
        assertAll(
                () -> verifyCrossPartitionPkChangeDefect6B10(tapTable),
                () -> verifyOpenTailComparatorDefect6B14(tapTable),
                () -> verifyRealPgPkChangeDuringPartitionWindow()
        );
    }

    private void verifyCrossPartitionPkChangeDefect6B10(TapTable tapTable) {
        TapEventPartitionDispatcher dispatcher = new TapEventPartitionDispatcher(tapTable, mock(ObsLogger.class));
        ReadPartition p0 = ReadPartition.create().id("p0")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("id", 20)));
        ReadPartition p1 = ReadPartition.create().id("p1")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create()
                        .leftBoundary(QueryOperator.gte("id", 20))
                        .rightBoundary(QueryOperator.lt("id", 100)));

        List<String> timeline = new CopyOnWriteArrayList<>();
        List<String> p0Actions = new CopyOnWriteArrayList<>();
        List<String> p1Actions = new CopyOnWriteArrayList<>();
        dispatcher.register(p0, recordingHandler("p0", p0Actions, timeline));
        dispatcher.register(p1, recordingHandler("p1", p1Actions, timeline));

        // (a) 同分片内主键不变（5 -> 5）走 handleUpdateRecordEvent
        TapUpdateRecordEvent samePkUpd = TapUpdateRecordEvent.create().table("t_pkchg")
                .before(new LinkedHashMap<>(Map.of("id", 5, "name", "old")))
                .after(new LinkedHashMap<>(Map.of("id", 5, "name", "new"))).referenceTime(System.currentTimeMillis());
        dispatcher.receivedTapEvents(List.of(samePkUpd));
        assertEquals(List.of("p0:UPDATE:{id=5}"), p0Actions);

        // (b) 跨分片主键变更（5 -> 50）：先从旧分片 p0 deleteFromPartition({id=5})，再向目标分片 p1 插入 {id=50}
        timeline.clear();
        p0Actions.clear();
        p1Actions.clear();
        TapUpdateRecordEvent crossPkUpd = TapUpdateRecordEvent.create().table("t_pkchg")
                .before(new LinkedHashMap<>(Map.of("id", 5, "name", "old")))
                .after(new LinkedHashMap<>(Map.of("id", 50, "name", "moved"))).referenceTime(System.currentTimeMillis());
        dispatcher.receivedTapEvents(List.of(crossPkUpd));

        assertTrue(p0Actions.contains("p0:DELETE_FROM_PART:{id=5}"),
                "跨分片主键变更必须先从旧分片 p0 调用 deleteFromPartition 删除旧键 id=5，实际=" + p0Actions);

        // 核验新键 id=50 路由：旧分片不得再收到多余 INSERT，新键必须按序路由至目标分片 p1
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-10",
                "TapEventPartitionDispatcher#handleUpdateRecordEvent:87-90 跨分片主键变更时未按 after 重新计算新 key 与目标分片，误用旧分片 handler 与旧 key 写入 after",
                "新键 id=50 应路由至目标分片 p1 并以新 key {id=50} 写入",
                () -> {
                    assertTrue(p1Actions.contains("p1:INSERT:{id=50}"),
                            "新键 id=50 应路由至目标分片 p1 并以新 key {id=50} 写入，实际 p0=" + p0Actions + ", p1=" + p1Actions);
                    assertTrue(p0Actions.stream().noneMatch(a -> a.startsWith("p0:INSERT:")),
                            "旧分片 p0 不得收到多余 INSERT，实际 p0=" + p0Actions);
                    assertEquals(List.of("p0:DELETE_FROM_PART:{id=5}", "p1:INSERT:{id=50}"), timeline,
                            "动作顺序必须严格为先删旧分片旧键再插新分片新键，实际=" + timeline);
                });
    }

    private void verifyOpenTailComparatorDefect6B14(TapTable tapTable) {
        ReadPartition p0 = ReadPartition.create().id("p0")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("id", 20)));
        ReadPartition openTail = ReadPartition.create().id("p_tail")
                .partitionIndex(tapTable.partitionIndex())
                .partitionFilter(TapPartitionFilter.create().leftBoundary(QueryOperator.gte("id", 20)));

        TapEventPartitionDispatcher openTailDispatcher = new TapEventPartitionDispatcher(tapTable, mock(ObsLogger.class));
        List<String> p0Actions = new CopyOnWriteArrayList<>();
        List<String> tailActions = new CopyOnWriteArrayList<>();
        openTailDispatcher.register(p0, recordingHandler("p0", p0Actions, new CopyOnWriteArrayList<>()));
        openTailDispatcher.register(openTail, recordingHandler("p_tail", tailActions, new CopyOnWriteArrayList<>()));

        TapUpdateRecordEvent updId5 = TapUpdateRecordEvent.create().table("t_pkchg")
                .before(new LinkedHashMap<>(Map.of("id", 5, "name", "old")))
                .after(new LinkedHashMap<>(Map.of("id", 5, "name", "new"))).referenceTime(System.currentTimeMillis());
        TapInsertRecordEvent insId50 = TapInsertRecordEvent.create().table("t_pkchg")
                .after(new LinkedHashMap<>(Map.of("id", 50, "name", "tail_50"))).referenceTime(System.currentTimeMillis());

        // 外部仓 tapdata-common-lib (ReadPartition#compareTo) 缺陷：无右边界末分片自比返回 -1 且破坏 ConcurrentSkipListMap 导致 CoreException(19004)
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-14",
                "外部仓 tapdata-common-lib ReadPartition#compareTo 对仅有 leftBoundary 无 rightBoundary 的末分片返回 -1 且 p.compareTo(p)==-1，破坏 ConcurrentSkipListMap 有序性导致 get(readPartition) 返回 null 抛 CoreException(19004)",
                "不应抛 CoreException(19004)",
                () -> {
                    try {
                        openTailDispatcher.receivedTapEvents(List.of(updId5));
                        openTailDispatcher.receivedTapEvents(List.of(insId50));
                    } catch (CoreException ce) {
                        fail("不应抛 CoreException(" + ce.getCode() + "): " + ce.getMessage(), ce);
                    }
                    assertEquals(0, openTail.compareTo(openTail), "Comparable 自反性契约：openTail.compareTo(openTail) 必须为 0");
                    assertEquals(List.of("p0:UPDATE:{id=5}"), p0Actions, "修复后 id=5 应精准路由至 p0 handler");
                    assertEquals(List.of("p_tail:INSERT:{id=50}"), tailActions, "修复后 id=50 应精准路由至 p_tail handler");
                });
    }

    private void verifyRealPgPkChangeDuringPartitionWindow() throws Exception {
        // 真实 PG 分片窗口内并发改键端到端验证（采用带明确右边界的两片 [0,20) / [20,100) 覆盖同分片内主键变更与数据一致）
        EngineFeatureHarness.DbPair pair = newPgPair("p09_pk");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p09-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            seedIntRows(pair.sourceJdbc(), table, 30);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-09-real-pg-pk-change",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 15, 2, 1, 100, true);

            CountDownLatch inPartitionScan = new CountDownLatch(1);
            CountDownLatch pkMovedConsumedInStoring = new CountDownLatch(1);
            CountDownLatch pkUpdatedInWindow = new CountDownLatch(1);
            AtomicInteger scanCount = new AtomicInteger(0);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                cn.getConnectorFunctions().supportGetReadPartitionsFunction((ctx, tapTbl, opts) -> {
                    opts.getConsumer().accept(ReadPartition.create().id(table + "_p0")
                            .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("id", 20))));
                    opts.getConsumer().accept(ReadPartition.create().id(table + "_p1")
                            .partitionFilter(TapPartitionFilter.create()
                                    .leftBoundary(QueryOperator.gte("id", 20))
                                    .rightBoundary(QueryOperator.lt("id", 100))));
                    if (opts.getCompletedRunnable() != null) {
                        opts.getCompletedRunnable().run();
                    }
                });
                StreamReadFunction origStream = cn.getConnectorFunctions().getStreamReadFunction();
                cn.getConnectorFunctions().supportStreamRead((ctx, tableList, offsetState, recordSize, consumer) -> {
                    StreamReadConsumer wrapped = StreamReadConsumer.create((events, off) -> {
                        consumer.accept(events, off);
                        if (events != null) {
                            for (TapEvent ev : events) {
                                Map<String, Object> after = null;
                                if (ev instanceof TapInsertRecordEvent ins) {
                                    after = ins.getAfter();
                                } else if (ev instanceof TapUpdateRecordEvent upd) {
                                    after = upd.getAfter();
                                }
                                if (after != null && "pk_moved_19".equals(after.get("name"))) {
                                    pkMovedConsumedInStoring.countDown();
                                }
                            }
                        }
                    }).stateListener((from, to) -> {
                        if (to == StreamReadConsumer.STATE_STREAM_READ_STARTED) {
                            consumer.streamReadStarted();
                        } else if (to == StreamReadConsumer.STATE_STREAM_READ_ENDED) {
                            consumer.streamReadEnded();
                        }
                    });
                    origStream.streamRead(ctx, tableList, offsetState, recordSize, wrapped);
                });
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, flt, tbl, consumer) -> {
                    orig.query(ctx, flt, tbl, consumer);
                    if (scanCount.incrementAndGet() == 1) {
                        // 旧快照（含 id=3 与旧 id=19）已写入 partitionSequenceStorage，但尚未进入 sending 阶段；
                        // 挂起等待改键 WAL 完整落入 partitionCDCStorage 后再放行，确定性验证存储期 KV 改键合并覆盖
                        inPartitionScan.countDown();
                        pkUpdatedInWindow.await(30, TimeUnit.SECONDS);
                    }
                });
            })) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(intTableModel(table)), nId);
                try {
                    assertTrue(inPartitionScan.await(45, TimeUnit.SECONDS), "应进入首个分片存储期窗口");
                    // 在分片存储窗口内同分片改键 id=3 -> id=19（均在 p0 内），等待改键 WAL 完整落入 partitionCDCStorage
                    pair.sourceJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 19);
                    pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET id = ?, name = ? WHERE id = ?", 19, "pk_moved_19", 3);
                    assertTrue(pkMovedConsumedInStoring.await(30, TimeUnit.SECONDS),
                            "改键后的 pk_moved_19 WAL 事件必须在分片存储期（进入 sending 前）真实送入 partitionCDCStorage");
                    pkUpdatedInWindow.countDown();

                    harness.runtime().awaitSyncStage(taskId, "CDC", 120);
                    pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 90, "sentinel_90");
                    EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 90, Map.of("name", "sentinel_90"), Duration.ofSeconds(60));
                    assertNull(pair.targetJdbc().queryRowByPk(table, "id", 3), "分片期间改键后的旧主键 id=3 不得残留");
                    assertEquals("pk_moved_19", pair.targetJdbc().queryRowByPk(table, "id", 19).get("name"), "分片期间改键后的新主键 id=19 必须准确落库");
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                    harness.stopCleanly(taskId);
                } finally {
                    pkUpdatedInWindow.countDown();
                }
            }
        }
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

        // 2. 端到端真 PG 无主键表开启 KV 分片读：在分片扫描窗口内并发写入 DML 验证分片期间 KV 合并零重行
        EngineFeatureHarness.DbPair pair = newPgPair("p10_nopk");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String nId = "pg-p10-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).taskRetry(tHex).dir(new File("./partition_storage/" + nId))) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (k VARCHAR(64), v INT)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            for (int i = 1; i <= 15; i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", "k_" + i, i);
            }

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    tHex, "it-eng023-10-nopk-md5",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6BSnapshotSupport.configureReadPartition(
                    task, true, ReadPartitionOptions.SPLIT_TYPE_BY_MINMAX, 10, 2, 2, 100, true);
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            List<Field> noPkFields = List.of(
                    TaskFixture.field("k", "character varying(64)", "{\"type\":10}", false, 1),
                    TaskFixture.field("v", "integer", "{\"type\":8}", false, 2));
            CountDownLatch inNoPkPartitionScan = new CountDownLatch(1);
            CountDownLatch cdcSawK16DuringScan = new CountDownLatch(1);
            CountDownLatch dmlDuringNoPkScanDone = new CountDownLatch(1);
            AtomicReference<Throwable> cdcDispatchError = new AtomicReference<>();
            AtomicInteger noPkScans = new AtomicInteger(0);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                cn.getConnectorFunctions().supportGetReadPartitionsFunction(
                        Stage6BSnapshotSupport.pgRangePartitionFunction(pair.sourceJdbc(), null));
                StreamReadFunction origStream = cn.getConnectorFunctions().getStreamReadFunction();
                cn.getConnectorFunctions().supportStreamRead((ctx, tableList, offsetState, recordSize, consumer) -> {
                    StreamReadConsumer wrapped = StreamReadConsumer.create((events, off) -> {
                        boolean hasK16 = events != null && events.stream().anyMatch(ev ->
                                ev instanceof TapInsertRecordEvent ins && ins.getAfter() != null
                                        && "k_16".equals(ins.getAfter().get("k")));
                        try {
                            consumer.accept(events, off);
                            if (hasK16) {
                                cdcSawK16DuringScan.countDown();
                            }
                        } catch (Throwable t) {
                            if (hasK16) {
                                cdcDispatchError.compareAndSet(null, t);
                                cdcSawK16DuringScan.countDown();
                            }
                            throw t;
                        }
                    }).stateListener((from, to) -> {
                        if (to == StreamReadConsumer.STATE_STREAM_READ_STARTED) {
                            consumer.streamReadStarted();
                        } else if (to == StreamReadConsumer.STATE_STREAM_READ_ENDED) {
                            consumer.streamReadEnded();
                        }
                    });
                    origStream.streamRead(ctx, tableList, offsetState, recordSize, wrapped);
                });
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, flt, tbl, consumer) -> {
                    if (noPkScans.incrementAndGet() == 1) {
                        inNoPkPartitionScan.countDown();
                        dmlDuringNoPkScanDone.await(30, TimeUnit.SECONDS);
                    }
                    orig.query(ctx, flt, tbl, consumer);
                });
            })) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(table, noPkFields)), nId);
                try {
                    assertTrue(inNoPkPartitionScan.await(45, TimeUnit.SECONDS), "无主键表应进入分片扫描窗口");
                    // 在真实分片扫描窗口内并发写入 INSERT（k_16）并等待其 WAL CDC 事件到达分片分发器
                    pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", "k_16", 16);
                    assertTrue(cdcSawK16DuringScan.await(30, TimeUnit.SECONDS),
                            "分片窗口内插入的 k_16 WAL CDC 事件必须在分片扫描结束前送达 TapEventPartitionDispatcher");
                    dmlDuringNoPkScanDone.countDown();

                    // Strict XFAIL 6B-18：锁住真实生产缺陷——无主键表虽由 PartitionFieldParentHandler#getKeyFromData 生成 {md5:...}，
                    // 但 TapEventPartitionDispatcher#handleInsertRecordEvent:55,75,100,118 仍无条件传入 ConcurrentSkipListMap.ceilingKey，
                    // 触发 ReadPartition#compareTo:68 抛 CoreException(1003)，精确限定 CoreException(1003) + 目标消息（不单靠文字）
                    ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-18",
                            "无主键/无分区索引表开启分片读并在分片窗口内收到并发 CDC 时，TapEventPartitionDispatcher:55,75,100,118 仍将 {md5:...} 构造的临时 ReadPartition 传入 ConcurrentSkipListMap.ceilingKey，触发 ReadPartition#compareTo:68 抛 CoreException(1003: at least exist one partitionIndex for readPartition)，导致无主键表分片期 CDC 崩溃无法完成 KV MD5 去重合并（注：本 IT 由测试钩子注入 PG 分片函数）",
                            "CoreException(1003): at least exist one partitionIndex for readPartition",
                            () -> {
                                Throwable err = cdcDispatchError.get();
                                if (err != null) {
                                    CoreException ce = findCoreExceptionCause(err);
                                    if (ce != null && ce.getCode() == 1003
                                            && String.valueOf(ce.getMessage()).contains("at least exist one partitionIndex for readPartition")) {
                                        fail("无主键表分片窗口内收到并发 CDC 事件 k_16 触发 CoreException(1003): " + ce.getMessage(), ce);
                                    }
                                    fail("无主键表分片窗口内收到非预期异常（非 CoreException(1003)）: " + err, err);
                                }
                                try {
                                    harness.runtime().awaitSyncStage(taskId, "CDC", 120);
                                    pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", "k_17", 17);
                                    ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(200),
                                            () -> {
                                                try {
                                                    return !pair.targetJdbc().queryRows("SELECT k, v FROM \"" + table + "\" WHERE k = 'k_17'").isEmpty();
                                                } catch (Exception e) {
                                                    return false;
                                                }
                                            },
                                            "等待 CDC 阶段写入的 k_17 同步至目标无主键表");
                                    List<Map<String, Object>> tgtRows = pair.targetJdbc().queryRows("SELECT k, v FROM \"" + table + "\" ORDER BY v");
                                    assertEquals(17, tgtRows.size(), "无主键表分片期间并发插入 k_16 经 MD5 KV 去重合并后目标必须精确 17 行零重行，实际=" + tgtRows);
                                    for (int i = 1; i <= 17; i++) {
                                        assertEquals("k_" + i, tgtRows.get(i - 1).get("k"));
                                        assertEquals(i, ((Number) tgtRows.get(i - 1).get("v")).intValue());
                                    }
                                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                                } catch (Exception e) {
                                    fail("无主键表分片期间并发 CDC 合并端到端验证异常: " + e.getMessage(), e);
                                }
                            });
                } finally {
                    dmlDuringNoPkScanDone.countDown();
                    harness.runtime().requestStopTask(taskId);
                    harness.runtime().awaitTaskStatus(taskId, 60,
                            TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR, TaskDto.STATUS_COMPLETE);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.3-11 分片读期间收到 TapDDLEvent 抛 19001（TypeHandlers 吞 DDL 缺陷）与 ControlEvent 内部契约/真实转发路径验证")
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
                "handleControlEvent 内部契约必须抛出 CoreException(19002)");
        assertEquals(19002, ctrlEx.getCode());

        // 2. 真实入口路由核验（HazelcastSourcePartitionReadDataNode#handleStreamEventsReceivedDuringPartition:541-563）：
        //    - HeartbeatEvent（非 TapBaseEvent）直接走 otherEvents 转发给 handleStreamEventsReceived，不进入 dispatcher（故非生产缺陷）
        //    - TapNewFieldEvent（TapBaseEvent 子类）确实路由至 dispatcher.receivedTapEvents(...)，触发 6B-12 生产缺陷
        DataProcessorContext rtCtx = mock(DataProcessorContext.class);
        TaskDto rtTask = new TaskDto();
        rtTask.setId(new ObjectId());
        rtTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        DatabaseNode rtDb = new DatabaseNode();
        rtDb.setId("src-p11-route");
        when(rtCtx.getTaskDto()).thenReturn(rtTask);
        doReturn(rtDb).when(rtCtx).getNode();

        List<TapEvent> directlyForwarded = new CopyOnWriteArrayList<>();
        HazelcastSourcePartitionReadDataNode routeNode = new HazelcastSourcePartitionReadDataNode(rtCtx) {
            @Override
            public void handleStreamEventsReceived(List<TapEvent> tapEvents, Object offsetObj) {
                directlyForwarded.addAll(tapEvents);
            }
        };
        SyncProgress rtSp = new SyncProgress();
        rtSp.setSyncStage(SyncStage.INITIAL_SYNC.name());
        ReflectionTestUtils.setField(routeNode, "syncProgress", rtSp);
        @SuppressWarnings("unchecked")
        Map<String, TapEventPartitionDispatcher> dispMap =
                (Map<String, TapEventPartitionDispatcher>) ReflectionTestUtils.getField(routeNode, "tableEventPartitionDispatcher");
        dispMap.put("t_errcodes", dispatcher);

        // (a) 真实入口对 HeartbeatEvent 直接转发，验证控制事件真实转发路径
        Stage6BSnapshotSupport.invokePrivate(routeNode, "handleStreamEventsReceivedDuringPartition",
                new Class<?>[]{List.class, Object.class}, List.of(ctrlEvent), "off_hb");
        assertEquals(List.of(ctrlEvent), directlyForwarded,
                "真实入口 handleStreamEventsReceivedDuringPartition:552-563 必须将非 TapBaseEvent 的 HeartbeatEvent 直接转发而不经 dispatcher");

        // (b) 真实入口对 TapNewFieldEvent 路由至 dispatcher -> Strict XFAIL 锁住 6B-12 生产缺陷（精确校验 19001）
        directlyForwarded.clear();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#118/ENG-DEF-TBD-6B-12",
                "TapEventPartitionDispatcher:40 向精确类匹配的 TypeHandlers 注册抽象基类 TapDDLEvent.class，导致经真实入口路由进来的 TapNewFieldEvent 被静默吞掉未抛 CoreException(19001)",
                "Expected io.tapdata.entity.error.CoreException to be thrown, but nothing was thrown.",
                () -> {
                    CoreException thrown = assertThrows(CoreException.class, () -> {
                        try {
                            Stage6BSnapshotSupport.invokePrivate(routeNode, "handleStreamEventsReceivedDuringPartition",
                                    new Class<?>[]{List.class, Object.class}, List.of(ddlEvent), "off_ddl");
                        } catch (IllegalStateException reflWrap) {
                            Throwable root = reflWrap.getCause() != null ? reflWrap.getCause().getCause() : reflWrap;
                            if (root instanceof RuntimeException re) {
                                throw re;
                            }
                            throw reflWrap;
                        }
                    });
                    assertEquals(PartitionErrorCodes.DDL_NOT_ALLOWED_IN_PARTITION, thrown.getCode(),
                            "分片期间经真实入口收到 TapNewFieldEvent 必须抛出 CoreException(19001)");
                    assertTrue(directlyForwarded.isEmpty(), "DDL 事件不得被绕过直接转发");
                });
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

        // 3. 补测 tableCompleted=false && recoveredPartitions != null 未完成恢复分支：跳过已完成 p0，仅恢复 p1 并调用 jobCompleted
        TapTable partialTbl = intPkTapTable("partial_resume_tbl");
        DataProcessorContext ctx3 = mock(DataProcessorContext.class);
        TaskDto tDto3 = new TaskDto();
        tDto3.setId(new ObjectId());
        tDto3.setName("it-p12-partial-resume");
        tDto3.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
        DatabaseNode dbNode3 = new DatabaseNode();
        dbNode3.setId("src-p12-partial");
        ReadPartitionOptions unKvOpts3 = new ReadPartitionOptions();
        unKvOpts3.setEnable(true);
        unKvOpts3.hasKVStorage(false);
        dbNode3.setReadPartitionOptions(unKvOpts3);
        TapTableMap<String, TapTable> tm3 = TapTableMap.create(dbNode3.getId());
        tm3.putNew("partial_resume_tbl", partialTbl, "partial_resume_tbl");
        when(ctx3.getTaskDto()).thenReturn(tDto3);
        doReturn(dbNode3).when(ctx3).getNode();
        when(ctx3.getTapTableMap()).thenReturn(tm3);

        List<TapAdvanceFilter> queriedFilters = new CopyOnWriteArrayList<>();
        io.tapdata.pdk.apis.functions.ConnectorFunctions fns3 = new io.tapdata.pdk.apis.functions.ConnectorFunctions();
        fns3.supportQueryByAdvanceFilter((c, flt, tbl, consumer) -> {
            queriedFilters.add(flt);
            consumer.accept(new io.tapdata.pdk.apis.entity.FilterResults());
        });
        io.tapdata.pdk.core.api.ConnectorNode mockConn3 = mock(io.tapdata.pdk.core.api.ConnectorNode.class);
        when(mockConn3.getConnectorFunctions()).thenReturn(fns3);
        when(mockConn3.getConnectorContext()).thenReturn(mock(io.tapdata.pdk.apis.context.TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockConn3).applyClassLoaderContext(any(Runnable.class));

        CountDownLatch partialJobCompleted = new CountDownLatch(1);
        AsyncJobCompleted partialCompletedCb = (jc, err) -> partialJobCompleted.countDown();
        HazelcastSourcePartitionReadDataNode node3 = new HazelcastSourcePartitionReadDataNode(ctx3) {
            @Override
            public io.tapdata.pdk.core.api.ConnectorNode getConnectorNode() {
                return mockConn3;
            }

            @Override
            public io.tapdata.pdk.core.entity.params.PDKMethodInvoker createPdkMethodInvoker() {
                return io.tapdata.pdk.core.entity.params.PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }

            @Override
            public void enqueue(TapdataEvent ev) {
            }
        };
        ReflectionTestUtils.setField(node3, "obsLogger", mock(ObsLogger.class));
        ReadPartition rpDone = ReadPartition.create().id("p_done")
                .partitionFilter(TapPartitionFilter.create().rightBoundary(QueryOperator.lt("id", 10)));
        ReadPartition rpPending = ReadPartition.create().id("p_pending")
                .partitionFilter(TapPartitionFilter.create().leftBoundary(QueryOperator.gte("id", 10)));
        SyncProgress sp3 = new SyncProgress();
        sp3.setBatchOffsetObj(new ConcurrentHashMap<>(Map.of(
                "partial_resume_tbl", new PartitionTableOffset()
                        .table("partial_resume_tbl")
                        .partitions(List.of(rpDone, rpPending))
                        .completedPartitions(new ConcurrentHashMap<>(Map.of("p_done", 10L)))
                        .tableCompleted(false))));
        ReflectionTestUtils.setField(node3, "syncProgress", sp3);
        try {
            Stage6BSnapshotSupport.invokePrivate(node3, "handleReadPartitionsForTable",
                    new Class<?>[]{
                            io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext.class,
                            io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionsFunction.class,
                            ReadPartitionOptions.class, String.class, AsyncJobCompleted.class},
                    io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.PDKSourceContext.create().sourcePdkDataNode(node3),
                    (io.tapdata.pdk.apis.functions.connector.source.GetReadPartitionsFunction) (c, t, o) -> {
                        throw new AssertionError("已存在 recoveredPartitions 时不得重新调用 GetReadPartitionsFunction");
                    },
                    unKvOpts3, "partial_resume_tbl", partialCompletedCb);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(50),
                    () -> partialJobCompleted.getCount() == 0,
                    "未完成恢复分支（tableCompleted=false && recoveredPartitions!=null）必须恢复执行 p_pending 并回调 jobCompleted");
            assertEquals(1, queriedFilters.size(), "未完成恢复分支必须跳过已完成 p_done，仅查询 p_pending 1 次");
            assertEquals(10, queriedFilters.get(0).getOperators().get(0).getValue(), "恢复查询必须对应 p_pending (id >= 10)");
        } finally {
            @SuppressWarnings("unchecked")
            Map<String, ParallelWorker> pwMap = (Map<String, ParallelWorker>) ReflectionTestUtils.getField(node3, "tablePartitionReaderMap");
            if (pwMap != null) {
                pwMap.values().forEach(ParallelWorker::stop);
            }
        }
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

        // 2. 端到端真 PG 验证 doInit 与 doClose 均清理 ./partition_storage/{nodeId} 临时目录无残留（创建前纳入 finally 兜底）
        EngineFeatureHarness.DbPair pair = newPgPair("p13_dir");
        String table = pair.table();
        String tHex = harness.newObjectIdHex();
        String srcNodeId = "pg-p13-" + Stage6BSnapshotSupport.randomSuffix();
        File staleDir = new File("./partition_storage/" + srcNodeId);
        File staleFile = new File(staleDir, "stale_from_prev_run.tmp");

        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(tHex).dir(staleDir)) {
            assertTrue(staleDir.mkdirs() || staleDir.exists());
            assertTrue(staleFile.createNewFile() || staleFile.exists());
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            seedIntRows(pair.sourceJdbc(), table, 20);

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

    private static ReadPartitionHandler recordingHandler(String name, List<String> log, List<String> timeline) {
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
                String entry = name + ":UPDATE:" + key;
                log.add(entry);
                timeline.add(entry);
            }

            @Override
            public void handleInsertRecordEvent(TapInsertRecordEvent ev, Map<String, Object> after, Map<String, Object> key) {
                String entry = name + ":INSERT:" + key;
                log.add(entry);
                timeline.add(entry);
            }

            @Override
            public void handleDeleteRecordEvent(TapDeleteRecordEvent ev, Map<String, Object> key) {
                String entry = name + ":DELETE:" + key;
                log.add(entry);
                timeline.add(entry);
            }

            @Override
            public void deleteFromPartition(TapDeleteRecordEvent ev, Map<String, Object> key) {
                String entry = name + ":DELETE_FROM_PART:" + key;
                log.add(entry);
                timeline.add(entry);
            }
        };
    }

    private static int maxPersistedCompletedPartitions(List<Map<String, Object>> history, String table, ObjectMapper om) {
        int max = 0;
        if (history == null) {
            return 0;
        }
        for (Map<String, Object> entry : history) {
            if (entry == null) {
                continue;
            }
            for (Object val : entry.values()) {
                if (val == null) {
                    continue;
                }
                try {
                    JsonNode node = (val instanceof String s) ? om.readTree(s) : om.valueToTree(val);
                    String batchOffsetStr = node.path("batchOffset").asText("");
                    if (batchOffsetStr.isEmpty()) {
                        continue;
                    }
                    Object decoded = EngineFeatureHarness.decodeJdkStreamOffset(batchOffsetStr);
                    if (decoded instanceof Map<?, ?> map) {
                        Object tblOff = map.get(table);
                        if (tblOff instanceof PartitionTableOffset pto && pto.getCompletedPartitions() != null) {
                            max = Math.max(max, pto.getCompletedPartitions().size());
                        }
                    }
                } catch (Exception ignored) {
                    // 非目标节点或尚无有效分片 batchOffset，继续扫描后续历史记录
                }
            }
        }
        return max;
    }

    private static CoreException findCoreExceptionCause(Throwable t) {
        Throwable cur = t;
        int depth = 0;
        while (cur != null && depth++ < 16) {
            if (cur instanceof CoreException ce) {
                return ce;
            }
            cur = cur.getCause();
        }
        return null;
    }
}
