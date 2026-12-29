package io.tapdata.engine.it;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.skiperrortable.SkipErrorTableStatusEnum;
import com.tapdata.tm.skiperrortable.vo.SkipErrorTableReportVo;
import io.tapdata.PDKExCode_10;
import io.tapdata.aspect.taskmilestones.SnapshotWriteTableCompleteAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.task.skiperrortable.ISkipErrorTable;
import io.tapdata.task.skiperrortable.SkipErrorTable;
import io.tapdata.task.skiperrortable.SkipErrorTableException;
import io.tapdata.task.skiperrortable.SkipErrorTableStorage;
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

import java.lang.reflect.Constructor;
import java.sql.BatchUpdateException;
import java.sql.SQLDataException;
import java.sql.SQLWarning;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * ENG-08.4 复制任务全量跳过错误表（{@link SkipErrorTable}）门控矩阵、单表跳表上报、多批短路、
 * 异常分流与 {@code 08*} 禁跳、全量完 5s 延迟抛 {@code HAS_SKIP_ERROR_TABLE(15025)}、无跳表直进 CDC、
 * CDC 阶段忽略已跳表/拒绝新跳表，以及 {@code RECOVERING} 单表恢复/失败回退/部分恢复（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#171} 12 条 PostgreSQL 用例：
 * {@code ENG-08.4-01} ~ {@code ENG-08.4-12}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-08.4 复制任务全量跳过错误表与 RECOVERING 单表恢复（PostgreSQL 真库）")
class SkipErrorTableAndRecoveryPostgresIT {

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
    @DisplayName("ENG-08.4-01 ISkipErrorTable.create 启用门控全矩阵及 L57-L60 残留 Disable 互斥缺陷回归")
    void eng08_4_01_createGatingMatrixAndResidualDisableMutuallyExclusiveDefect() {
        ClientMongoOperator httpOperator = harness.runtime().getBean(ClientMongoOperator.class);
        assertTrue(httpOperator instanceof HttpClientMongoOperator);
        ClientMongoOperator nonHttpOperator = mock(ClientMongoOperator.class);

        // 负向门控矩阵：不满足任一条件均必须返回 ISkipErrorTable.EMPTY
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(null, httpOperator), "null TaskDto 返回 EMPTY");

        TaskDto syncTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_SYNC, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(syncTask, httpOperator), "syncType=sync 必须返回 EMPTY");

        TaskDto testTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, true, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(testTask, httpOperator), "isTestTask=true 必须返回 EMPTY");

        TaskDto previewTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, true,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(previewTask, httpOperator), "isPreviewTask=true 必须返回 EMPTY");

        TaskDto disableTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.Disable);
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(disableTask, httpOperator), "errorMode=Disable 必须返回 EMPTY");

        TaskDto skipDataTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipData);
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(skipDataTask, httpOperator), "errorMode=SkipData 必须返回 EMPTY");

        TaskDto validTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        assertSame(ISkipErrorTable.EMPTY, ISkipErrorTable.create(validTask, nonHttpOperator),
                "非 HttpClientMongoOperator 必须返回 EMPTY");

        // 正向合法复制任务：ISkipErrorTable.java:57-60 虽含冗余 Disable==mode 分支，但尾部 .orElse(dto) 兜底放行，必须返回有效 SkipErrorTable 实例
        ISkipErrorTable created = ISkipErrorTable.create(validTask, httpOperator);
        try {
            assertNotSame(ISkipErrorTable.EMPTY, created,
                    "合法复制任务 ISkipErrorTable.create 必须返回有效 SkipErrorTable 实例");
            assertSame(created, ISkipErrorTable.get(validTask.getId().toHexString()));
        } finally {
            try {
                created.close();
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    @DisplayName("ENG-08.4-02 全量阶段单表触发可跳过错跳表并上报 TM，其余正常表完整落库")
    void eng08_4_02_snapshotSingleBadTableSkippedReportedAndHealthyTablesPersisted() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st02_ok_bad");
        String ok1 = pair.table() + "_ok1";
        String ok2 = pair.table() + "_ok2";
        String bad = pair.table() + "_bad";

        pair.sourceJdbc().execute("CREATE TABLE \"" + ok1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + ok2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        // 目标端预建窄列 VARCHAR(5) 触发真实 PG 超长写入失败
        pair.targetJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok1 + "\" (id, name) VALUES (?, ?)", 1, "ok1_a");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok1 + "\" (id, name) VALUES (?, ?)", 2, "ok1_b");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok2 + "\" (id, name) VALUES (?, ?)", 10, "ok2_a");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad + "\" (id, name) VALUES (?, ?)", 1, "VALUE_TOO_LONG_FOR_VARCHAR5");

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng084-02-skip-bad",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(bad, ok1, ok2));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        preparePgTaskIsolated(task, pair.sourceSpec(), pair.targetSpec(),
                List.of(
                        TaskFixture.TableModelSpec.table(bad, simplePgFields()),
                        TaskFixture.TableModelSpec.table(ok1, simplePgFields()),
                        TaskFixture.TableModelSpec.table(ok2, simplePgFields())),
                "pg-src-" + pair.table());

        try {
            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);

            // 校验 TM 上报完整字段
            Map<String, Map<String, Object>> reported = harness.tm().getSkippedErrorTables(taskId);
            assertEquals(1, reported.size(), "TM 必须收到 1 张跳过错误表上报，实际=" + reported);
            Map<String, Object> badReport = reported.get(bad);
            assertNotNull(badReport);
            assertEquals(bad, badReport.get("sourceTable"));
            assertEquals(bad, badReport.get("targetTable"));
            assertNotNull(badReport.get("errorMessage"));

            // 其余 2 张正常表全量 100% 写入目标 PG
            assertEquals(2L, pair.targetJdbc().count(ok1), "正常表 ok1 必须 100% 落库");
            assertEquals(1L, pair.targetJdbc().count(ok2), "正常表 ok2 必须 100% 落库");
            assertEquals("ok1_a", pair.targetJdbc().queryRowByPk(ok1, "id", 1).get("name"));
            assertEquals("ok1_b", pair.targetJdbc().queryRowByPk(ok1, "id", 2).get("name"));
            assertEquals("ok2_a", pair.targetJdbc().queryRowByPk(ok2, "id", 10).get("name"));
            assertEquals(0L, pair.targetJdbc().count(bad), "故障表 bad 不应写入任何行");

            // 同步验证原生 SQLDataException 走 SkipErrorTable#skipTable 直接跳表并上报 TM
            ISkipErrorTable unitSkip = ISkipErrorTable.create(task, harness.runtime().getBean(ClientMongoOperator.class));
            try {
                unitSkip.setSyncStage(SyncStage.INITIAL_SYNC);
                assertTrue(unitSkip.skipTable("t_sql_data_ex",
                        new SQLDataException("numeric overflow", "22003"),
                        () -> SkipErrorTableReportVo.create().sourceTableName("t_sql_data_ex")
                                .targetTableName("t_sql_data_ex").skipStage("INITIAL_SYNC")
                                .errorCode("22003").errorMessage("numeric overflow")));
                assertTrue(unitSkip.isSkipped("t_sql_data_ex"));
                assertTrue(harness.tm().getSkippedErrorTables(taskId).containsKey("t_sql_data_ex"));
            } finally {
                unitSkip.close();
            }
        } finally {
            stopAndCleanupPg(taskId, pair, ok1, ok2, bad);
        }
    }

    @Test
    @DisplayName("ENG-08.4-03 全量多批次表触发 BatchUpdateException 跳表并短路剩余批次（errorSkipped=true）")
    void eng08_4_03_multiBatchTableShortCircuitsWithSkipErrorTableExceptionAndAspectErrorSkipped() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st03_shortcircuit");
        String bad = pair.table() + "_bad_multi";
        String ok = pair.table() + "_ok";

        pair.sourceJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + ok + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.targetJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

        // 多批次表：readBatchSize=5，写入 40 行超长数据，首批即触发跳表，后续批次由源端 isSkipped 短路
        pair.sourceJdbc().execute("INSERT INTO \"" + bad + "\" (id, name) SELECT g, 'TOO_LONG_MULTI_' || g FROM generate_series(1, 40) AS g");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok + "\" (id, name) VALUES (?, ?)", 1, "good_1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok + "\" (id, name) VALUES (?, ?)", 2, "good_2");

        List<SnapshotWriteTableCompleteAspect> completeAspects = new CopyOnWriteArrayList<>();
        AspectObserver<io.tapdata.entity.aspect.Aspect> observer = aspect -> {
            if (aspect instanceof SnapshotWriteTableCompleteAspect s) {
                completeAspects.add(s);
            }
        };
        AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
        aspectManager.registerObserver(SnapshotWriteTableCompleteAspect.class, 100, observer, true);

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng084-03-shortcircuit",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(bad, ok));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
        TaskDtoBuilder.configureBatchAndConcurrency(task, 5, 5, 100L, 1, 1);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        preparePgTaskIsolated(task, pair.sourceSpec(), pair.targetSpec(),
                List.of(
                        TaskFixture.TableModelSpec.table(bad, simplePgFields()),
                        TaskFixture.TableModelSpec.table(ok, simplePgFields())),
                "pg-src-" + pair.table());

        try {
            // 验证 getSkipErrorTableException 沿 cause 链解包
            assertNotNull(ISkipErrorTable.EMPTY.getSkipErrorTableException(new RuntimeException("outer", new SkipErrorTableException(bad))));

            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);

            assertTrue(harness.tm().getSkippedErrorTables(taskId).containsKey(bad), "多批次表 bad 必须已被跳表并上报 TM");
            assertEquals(2L, pair.targetJdbc().count(ok), "正常表 ok 必须不受短路影响完整落库");
            assertEquals(0L, pair.targetJdbc().count(bad));

            boolean badAspectMarkedSkipped = completeAspects.stream()
                    .anyMatch(a -> bad.equals(a.getSourceTableName()) && Boolean.TRUE.equals(a.isErrorSkipped()));
            boolean okAspectNotSkipped = completeAspects.stream()
                    .anyMatch(a -> ok.equals(a.getSourceTableName()) && !a.isErrorSkipped());
            assertTrue(badAspectMarkedSkipped,
                    "被跳表的 SnapshotWriteTableCompleteAspect 必须标记 errorSkipped=true，实际=" + completeAspects.size());
            assertTrue(okAspectNotSkipped, "正常表的 SnapshotWriteTableCompleteAspect 必须标记 errorSkipped=false");

            // 显式核验非 08* BatchUpdateException 触发 skipTable 返回 true
            ISkipErrorTable batchProbe = ISkipErrorTable.create(task, harness.runtime().getBean(ClientMongoOperator.class));
            try {
                batchProbe.setSyncStage(SyncStage.INITIAL_SYNC);
                assertTrue(batchProbe.skipTable("t_batch_ex",
                        new BatchUpdateException("batch write failed", "22001", new int[0]),
                        () -> SkipErrorTableReportVo.create().sourceTableName("t_batch_ex").targetTableName("t_batch_ex")));
            } finally {
                batchProbe.close();
            }
        } finally {
            aspectManager.unregisterObserver(SnapshotWriteTableCompleteAspect.class, observer);
            stopAndCleanupPg(taskId, pair, bad, ok);
        }
    }

    @Test
    @DisplayName("ENG-08.4-04 TapCodeException 仅 skippable=true && !recoverable 可跳，可恢复或普通异常禁跳")
    void eng08_4_04_tapCodeExceptionSkippableAndNonRecoverableGate() throws Exception {
        String taskId = harness.newObjectIdHex();
        TaskDto task = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        task.setId(new ObjectId(taskId));
        ISkipErrorTable skipTable = registerRealSkipErrorTable(task);
        try {
            skipTable.setSyncStage(SyncStage.INITIAL_SYNC);

            // 1. PDKExCode_10.WRITE_TYPE (skippable=true && !recoverable) -> 跳表并上报 TM
            assertTrue(skipTable.skipTable("t_write_type",
                    new TapCodeException(PDKExCode_10.WRITE_TYPE, "type err"),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_write_type").targetTableName("t_write_type")));
            assertTrue(skipTable.isSkipped("t_write_type"));
            assertTrue(harness.tm().getSkippedErrorTables(taskId).containsKey("t_write_type"));

            // 2. TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED ('15019', recoverable=true) -> 严禁跳表也不上报 TM
            assertFalse(skipTable.skipTable("t_recoverable",
                    new TapCodeException(TaskTargetProcessorExCode_15.WRITE_RECORD_COMMON_FAILED, "transient"),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_recoverable").targetTableName("t_recoverable")));
            assertFalse(skipTable.isSkipped("t_recoverable"));
            assertFalse(harness.tm().getSkippedErrorTables(taskId).containsKey("t_recoverable"));

            // 3. 普通 RuntimeException -> 严禁跳表也不上报 TM
            assertFalse(skipTable.skipTable("t_plain_rt",
                    new RuntimeException("unexpected bug"),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_plain_rt").targetTableName("t_plain_rt")));
            assertFalse(skipTable.isSkipped("t_plain_rt"));
            assertFalse(harness.tm().getSkippedErrorTables(taskId).containsKey("t_plain_rt"));
        } finally {
            skipTable.close();
        }
    }

    @Test
    @DisplayName("ENG-08.4-05 SQL 标准 08* 连接异常（08001/08003/08006/08S01）与真实 PG 断连绝对禁止跳表")
    void eng08_4_05_sqlState08AndRealPgDisconnectNeverSkipTable() throws Exception {
        // 1. 直接核验全部 4 个 08* SQLState 均拒绝跳表、不入 skippedSet、不上报 TM
        String unitTaskId = harness.newObjectIdHex();
        TaskDto unitTask = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        unitTask.setId(new ObjectId(unitTaskId));
        ISkipErrorTable unitSkip = registerRealSkipErrorTable(unitTask);
        try {
            unitSkip.setSyncStage(SyncStage.INITIAL_SYNC);
            for (String state : List.of("08001", "08003", "08006", "08S01")) {
                String tbl = "t_conn_" + state;
                assertFalse(unitSkip.skipTable(tbl,
                        new BatchUpdateException("pg conn broken", state, new int[0]),
                        () -> SkipErrorTableReportVo.create().sourceTableName(tbl).targetTableName(tbl)),
                        "SQLState=" + state + " 绝对禁止跳表");
                assertFalse(unitSkip.isSkipped(tbl));
            }
            assertTrue(harness.tm().getSkippedErrorTables(unitTaskId).isEmpty());
        } finally {
            unitSkip.close();
        }

        // 2. 真 PG 全量写入期间切断目标 CuttableLink：表绝不被跳表或上报 TM，必须走故障停机（maxRetryTimeMinute=0）
        EngineFeatureHarness.DbPair pair = newPgPair("st05_conn_noskip");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" (id, name) SELECT g, 'row_' || g FROM generate_series(1, 150) AS g");

        try (CuttableLink targetLink = CuttableLink.wrap(pair.targetSpec())) {
            String taskId = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskId, "it-eng084-05-pg-conn-noskip",
                    pair.sourceSpec().id, targetLink.proxiedSpec().id, List.of(table));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(0L);
            TaskDtoBuilder.configureBatchAndConcurrency(task, 10, 10, 150L, 1, 1);

            TaskDtoBuilder.configureSkipErrorEvent(
                    task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                    TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);
            preparePgTaskIsolated(task, pair.sourceSpec(), targetLink.proxiedSpec(),
                    List.of(TaskFixture.TableModelSpec.table(table, simplePgFields())),
                    "pg-src-" + pair.table());

            try {
                harness.runtime().submitTask(task);
                harness.trackTask(taskId);
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(50), () -> {
                    try {
                        return pair.targetJdbc().tableExists(table) && pair.targetJdbc().count(table) > 0L;
                    } catch (Exception e) {
                        return false;
                    }
                }, "等待目标 PG 开始写入数据后切断链路");

                targetLink.cut();
                harness.awaitTaskError(taskId, 90);

                assertTrue(harness.tm().getSkippedErrorTables(taskId).isEmpty(),
                        "目标 PG 断连（08*）绝不可将表加入 skippedSet 或向 TM 上报跳表记录");
            } finally {
                targetLink.restore();
                stopAndCleanupPg(taskId, pair, table);
            }
        }
    }

    @Test
    @DisplayName("ENG-08.4-06 包装异常 cause 链中的 SQLException 解包判定（可跳 SQLDataException vs 08* 禁跳）")
    void eng08_4_06_wrappedCauseSqlExceptionUnwrapVs08Denied() throws Exception {
        String taskId = harness.newObjectIdHex();
        TaskDto task = buildSkipTableCandidate(TaskDto.SYNC_TYPE_MIGRATE, false, false,
                TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot);
        task.setId(new ObjectId(taskId));
        ISkipErrorTable skipTable = registerRealSkipErrorTable(task);
        try {
            skipTable.setSyncStage(SyncStage.INITIAL_SYNC);

            assertTrue(skipTable.skipTable("t_wrap_data",
                    new RuntimeException("driver wrapper", new SQLDataException("bad date", "22007")),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_wrap_data").targetTableName("t_wrap_data")));
            assertTrue(skipTable.skipTable("t_wrap_warn",
                    new RuntimeException("driver wrapper", new SQLWarning("data truncated", "01004")),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_wrap_warn").targetTableName("t_wrap_warn")));
            assertTrue(skipTable.skipTable("t_wrap_batch",
                    new RuntimeException("driver wrapper", new BatchUpdateException("batch err", "22001", new int[0])),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_wrap_batch").targetTableName("t_wrap_batch")));

            assertFalse(skipTable.skipTable("t_wrap_08006",
                    new RuntimeException("driver wrapper", new BatchUpdateException("conn lost", "08006", new int[0])),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_wrap_08006").targetTableName("t_wrap_08006")));
            assertFalse(skipTable.skipTable("t_wrap_08S01",
                    new RuntimeException("driver wrapper", new BatchUpdateException("link fail", "08S01", new int[0])),
                    () -> SkipErrorTableReportVo.create().sourceTableName("t_wrap_08S01").targetTableName("t_wrap_08S01")));

            assertEquals(3, skipTable.getSkipCounts());
            assertFalse(skipTable.isSkipped("t_wrap_08006"));
            assertFalse(skipTable.isSkipped("t_wrap_08S01"));
        } finally {
            skipTable.close();
        }
    }

    @Test
    @DisplayName("ENG-08.4-07 全量结束后存在跳过错误表延迟 5s 抛 HAS_SKIP_ERROR_TABLE(15025) 停止任务")
    void eng08_4_07_snapshotCompleteWithSkippedTablesWaits5sAndThrows15025() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st07_15025");
        String bad1 = pair.table() + "_bad1";
        String bad2 = pair.table() + "_bad2";
        String ok = pair.table() + "_ok";

        pair.sourceJdbc().execute("CREATE TABLE \"" + bad1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + bad2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + ok + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.targetJdbc().execute("CREATE TABLE \"" + bad1 + "\" (id INT PRIMARY KEY, name VARCHAR(5))");
        pair.targetJdbc().execute("CREATE TABLE \"" + bad2 + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad1 + "\" (id, name) VALUES (?, ?)", 1, "BAD_TABLE_ONE_OVERFLOW");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad2 + "\" (id, name) VALUES (?, ?)", 1, "BAD_TABLE_TWO_OVERFLOW");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok + "\" (id, name) VALUES (?, ?)", 1, "ok_row");

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng084-07-15025",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(bad1, bad2, ok));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        preparePgTaskIsolated(task, pair.sourceSpec(), pair.targetSpec(),
                List.of(
                        TaskFixture.TableModelSpec.table(bad1, simplePgFields()),
                        TaskFixture.TableModelSpec.table(bad2, simplePgFields()),
                        TaskFixture.TableModelSpec.table(ok, simplePgFields())),
                "pg-src-" + pair.table());

        try {
            // 先精确验证 checkOnSnapshotCompleted() 的 5s 休眠与 dynamicDescriptionParameters=[2]
            SkipErrorTable directProbe = newMockStorageSkipErrorTable(harness.newObjectIdHex());
            directProbe.setSyncStage(SyncStage.INITIAL_SYNC);
            directProbe.skipTable("a", new TapCodeException(PDKExCode_10.WRITE_TYPE, "e1"),
                    () -> SkipErrorTableReportVo.create().sourceTableName("a").targetTableName("a"));
            directProbe.skipTable("b", new TapCodeException(PDKExCode_10.WRITE_TYPE, "e2"),
                    () -> SkipErrorTableReportVo.create().sourceTableName("b").targetTableName("b"));
            long t0 = System.currentTimeMillis();
            TapCodeException codeEx = assertThrows(TapCodeException.class, directProbe::checkOnSnapshotCompleted);
            long delayMs = System.currentTimeMillis() - t0;
            assertTrue(delayMs >= 4_900L, "checkOnSnapshotCompleted 存在跳过表时必须延迟 5s 等指标上报，实际=" + delayMs + "ms");
            assertEquals(TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE, codeEx.getCode());
            assertEquals("2", codeEx.getDynamicDescriptionParameters()[0]);

            // 端到端真 PG 验证：2 张故障表跳过 + 1 张正常表落库，全量完抛 15025 停机
            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);

            assertEquals(2, harness.tm().getSkippedErrorTables(taskId).size());
            assertEquals(1L, pair.targetJdbc().count(ok), "正常表数据必须完整留存目标 PG");
            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
            assertTrue(errors.stream().anyMatch(e -> TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE.equals(String.valueOf(e.get("code")))
                            && String.valueOf(e.get("message")).contains("2 error tables have been skipped")),
                    "全量完必须以 HAS_SKIP_ERROR_TABLE(15025) 且含跳过表数 2 停止任务，实际=" + errors);
        } finally {
            stopAndCleanupPg(taskId, pair, bad1, bad2, ok);
        }
    }

    @Test
    @DisplayName("ENG-08.4-08 开启 SkipErrorTable 但无跳表时全量完成不休眠不抛 15025 并无缝进入 CDC")
    void eng08_4_08_zeroSkippedTablesDoesNotSleepOrThrow15025AndEntersCdc() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st08_no_skip_cdc");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "snap_ok");

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng084-08-zero-skip-cdc",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSkipErrorEvent(
                task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

        SkipErrorTable zeroProbe = newMockStorageSkipErrorTable(harness.newObjectIdHex());
        // 直接断言 skipCounts==0 时 checkOnSnapshotCompleted 毫秒级立即返回不休眠
        long t0 = System.currentTimeMillis();
        zeroProbe.checkOnSnapshotCompleted();
        assertTrue(System.currentTimeMillis() - t0 < 1_000L, "无跳表时 checkOnSnapshotCompleted 不得休眠 5s");

        try {
            harness.prepareAndStartCdc(pair, task, simplePgFields(), "pg-src-" + table);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1L, Duration.ofSeconds(60));

            // 写入实时增量验证已平滑切入 CDC
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "live_cdc_2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "live_cdc_2"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getSkippedErrorTables(taskId).isEmpty());
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopAndCleanupPg(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-08.4-09 CDC 阶段已跳表事件静默忽略，未跳表遇可跳数据错绝不新增跳过")
    void eng08_4_09_cdcStageIgnoresAlreadySkippedTableAndRefusesNewSkip() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st09_cdc_stage");
        String alreadySkipped = pair.table() + "_pre_skipped";
        String normal = pair.table() + "_normal";

        pair.sourceJdbc().execute("CREATE TABLE \"" + alreadySkipped + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + normal + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        // 目标端 normal 预建窄列 VARCHAR(5)，全量数据合法，增量写入超长值触发数据错
        pair.targetJdbc().execute("CREATE TABLE \"" + normal + "\" (id INT PRIMARY KEY, name VARCHAR(5))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + normal + "\" (id, name) VALUES (?, ?)", 1, "ok1");

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildPureCdcTask(
                taskId, "it-eng084-09-cdc-stage",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(alreadySkipped, normal));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);

        // 预先将 alreadySkipped 标记为已跳过表（模拟已跳表）
        ISkipErrorTable skipTable = registerRealSkipErrorTable(task);
        skipTable.setSyncStage(SyncStage.INITIAL_SYNC);
        assertTrue(skipTable.skipTable(alreadySkipped, new TapCodeException(PDKExCode_10.WRITE_TYPE, "pre-skipped"),
                () -> SkipErrorTableReportVo.create().sourceTableName(alreadySkipped).targetTableName(alreadySkipped)));

        try {
            harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(
                            TaskFixture.TableModelSpec.table(alreadySkipped, simplePgFields()),
                            TaskFixture.TableModelSpec.table(normal, simplePgFields())),
                    "pg-src-" + pair.table());

            // (a) 向已跳表 alreadySkipped 写入超长增量数据 + 向正常表 normal 写入合法增量数据：
            //     alreadySkipped 增量事件被静默忽略不报错、normal 合法行落库 PG
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + alreadySkipped + "\" (id, name) VALUES (?, ?)", 10, "IGNORED_LONG_VALUE");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + normal + "\" (id, name) VALUES (?, ?)", 2, "ok2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), normal, "id", 2, Map.of("name", "ok2"), Duration.ofSeconds(60));
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            assertFalse(pair.targetJdbc().tableExists(alreadySkipped) && pair.targetJdbc().count(alreadySkipped) > 0L,
                    "CDC 阶段已跳表的增量事件必须被静默忽略，不得写入目标表");

            // 验证 CDC 阶段 skipTable 对已跳表返回 true，对未跳表返回 false
            assertTrue(skipTable.skipTable(alreadySkipped, new SQLDataException("cdc", "22001"), () -> null));
            assertFalse(skipTable.skipTable(normal, new SQLDataException("cdc new bad", "22001"), () -> null));

            // (b) 未跳表 normal 在 CDC 阶段写入超长脏值：严禁新增跳过，任务必须停止进入 error
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + normal + "\" (id, name) VALUES (?, ?)", 3, "CDC_OVERFLOW_STOP_TASK");
            harness.awaitTaskError(taskId, 60);
            assertFalse(skipTable.isSkipped(normal), "CDC 阶段未跳表遇数据错绝不可新增跳过");
            assertFalse(harness.tm().getSkippedErrorTables(taskId).containsKey(normal),
                    "CDC 阶段绝不可向 TM 上报新增跳表");
        } finally {
            skipTable.close();
            stopAndCleanupPg(taskId, pair, alreadySkipped, normal);
        }
    }

    @Test
    @DisplayName("ENG-08.4-10 RECOVERING 单表恢复：重启仅重跑该表全量并上报 TM 已恢复后进 CDC")
    void eng08_4_10_recoveringSingleTableRerunsOnlyThatTableReportsRecoveredAndEntersCdc() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st10_recover");
        String ok = pair.table() + "_ok";
        String bad = pair.table() + "_bad";
        String taskId = harness.newObjectIdHex();

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + ok + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            // 首轮目标 bad 窄列导致跳表
            pair.targetJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok + "\" (id, name) VALUES (?, ?)", 1, "ok_row_1");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad + "\" (id, name) VALUES (?, ?)", 1, "RECOVER_VAL_1");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad + "\" (id, name) VALUES (?, ?)", 2, "RECOVER_VAL_2");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng084-10-recover-ok",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(ok, bad));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(0L);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
            TaskDtoBuilder.configureSkipErrorEvent(
                    task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                    TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

            preparePgTaskIsolated(task, pair.sourceSpec(), pair.targetSpec(),
                    List.of(
                            TaskFixture.TableModelSpec.table(ok, simplePgFields()),
                            TaskFixture.TableModelSpec.table(bad, simplePgFields())),
                    "pg-src-" + pair.table());

            // 1. 首轮执行：bad 跳表上报 TM，ok 完整落库，全量结束抛 15025 停机
            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);
            assertTrue(harness.tm().getSkippedErrorTables(taskId).containsKey(bad));
            assertEquals(1L, pair.targetJdbc().count(ok));
            assertEquals(0L, pair.targetJdbc().count(bad));

            // 2. 修复目标 PG 表结构（扩列至 VARCHAR(64)），在目标 ok 表篡改哨兵值以证明重启绝不重跑已 OVER 的正常表 ok！
            pair.targetJdbc().execute("ALTER TABLE \"" + bad + "\" ALTER COLUMN name TYPE VARCHAR(64)");
            pair.targetJdbc().executeUpdate("UPDATE \"" + ok + "\" SET name = ? WHERE id = ?", "KEEP_OVER_NO_RERUN", 1);
            harness.tm().setSkipErrorTableStatus(taskId, bad, SkipErrorTableStatusEnum.RECOVERING.name());

            // 3. 重启任务：initSkipErrorTable 拉取 RECOVERING 仅将 bad 重置为 RUNNING，重跑 bad 完成后上报 reportTableRecovered 并进 CDC
            harness.runtime().resubmitExistingTask(taskId);
            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), bad, 2L, Duration.ofSeconds(60));
            assertEquals("RECOVER_VAL_1", pair.targetJdbc().queryRowByPk(bad, "id", 1).get("name"));
            assertEquals("RECOVER_VAL_2", pair.targetJdbc().queryRowByPk(bad, "id", 2).get("name"));
            assertEquals("KEEP_OVER_NO_RERUN", pair.targetJdbc().queryRowByPk(ok, "id", 1).get("name"),
                    "已完成的正常表 ok 必须保持 OVER 绝不重跑全量覆写");

            // 验证 TM 收到 reportTableRecovered(bad)
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> harness.tm().getRecoveredTableRequests(taskId).stream().anyMatch(l -> l.contains(bad)),
                    "恢复表全量完结后必须调用 SkipErrorTableStorage#reportTableRecovered 上报 TM");
            assertTrue(harness.tm().getSkippedErrorTables(taskId).isEmpty(), "恢复后 TM 跳过表列表应已清空");

            // 确认任务已顺利进 CDC 并同步恢复表的新增实时变更
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad + "\" (id, name) VALUES (?, ?)", 3, "cdc_after_recover");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), bad, "id", 3,
                    Map.of("name", "cdc_after_recover"), Duration.ofSeconds(60));
        } finally {
            stopAndCleanupPg(taskId, pair, ok, bad);
        }
    }

    @Test
    @DisplayName("ENG-08.4-11 RECOVERING 表未修复重跑仍遇可跳过错时回退为 SKIPPED 且绝不误报恢复")
    void eng08_4_11_recoveringTableFailsAgainRevertsToSkippedNeverReportsRecovered() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st11_recov_fail");
        String ok = pair.table() + "_ok";
        String bad = pair.table() + "_bad";
        String taskId = harness.newObjectIdHex();

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + ok + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.targetJdbc().execute("CREATE TABLE \"" + bad + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok + "\" (id, name) VALUES (?, ?)", 1, "ok_1");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad + "\" (id, name) VALUES (?, ?)", 1, "STILL_TOO_LONG_FAIL");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng084-11-recover-fail",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(ok, bad));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(0L);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
            TaskDtoBuilder.configureSkipErrorEvent(
                    task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                    TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

            preparePgTaskIsolated(task, pair.sourceSpec(), pair.targetSpec(),
                    List.of(
                            TaskFixture.TableModelSpec.table(ok, simplePgFields()),
                            TaskFixture.TableModelSpec.table(bad, simplePgFields())),
                    "pg-src-" + pair.table());

            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);
            assertTrue(harness.tm().getSkippedErrorTables(taskId).containsKey(bad));

            // 不修复目标表结构直接将 bad 置为 RECOVERING 并重启
            harness.tm().setSkipErrorTableStatus(taskId, bad, SkipErrorTableStatusEnum.RECOVERING.name());
            harness.runtime().resubmitExistingTask(taskId);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);

            assertEquals("SKIPPED", harness.tm().getSkippedErrorTables(taskId).get(bad).get("status"),
                    "重跑再遇可跳错时必须移出 recoveringSet、重新加入 skippedSet 并上报 reportTableSkipped 将状态置回 SKIPPED");
            assertTrue(harness.tm().getRecoveredTableRequests(taskId).isEmpty(),
                    "未成功恢复时严禁调用 reportTableRecovered 误报恢复");
            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
            assertTrue(errors.stream().anyMatch(e -> TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE.equals(String.valueOf(e.get("code")))),
                    "回退为 SKIPPED 后全量完必须再次抛 15025");
        } finally {
            stopAndCleanupPg(taskId, pair, ok, bad);
        }
    }

    @Test
    @DisplayName("ENG-08.4-12 多错误表仅部分恢复（1 RECOVERING + 1 SKIPPED）：重跑恢复表但全量完仍抛 15025(param=1)")
    void eng08_4_12_partialRecoveryOneRecoveringOneSkippedStillThrows15025WithCount1() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("st12_partial");
        String bad1 = pair.table() + "_bad1";
        String bad2 = pair.table() + "_bad2";
        String ok = pair.table() + "_ok";
        String taskId = harness.newObjectIdHex();

        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + bad1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + bad2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + ok + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.targetJdbc().execute("CREATE TABLE \"" + bad1 + "\" (id INT PRIMARY KEY, name VARCHAR(5))");
            pair.targetJdbc().execute("CREATE TABLE \"" + bad2 + "\" (id INT PRIMARY KEY, name VARCHAR(5))");

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad1 + "\" (id, name) VALUES (?, ?)", 1, "RECOVER_BAD1_OK");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + bad2 + "\" (id, name) VALUES (?, ?)", 1, "STILL_SKIPPED_BAD2");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + ok + "\" (id, name) VALUES (?, ?)", 1, "ok_1");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng084-12-partial-recov",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(bad1, bad2, ok));
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(0L);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", null, null, null, 1, null);
            TaskDtoBuilder.configureSkipErrorEvent(
                    task, TaskDto.SkipErrorEvent.ErrorMode.SkipTableForMigrateSnapshot,
                    TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);

            preparePgTaskIsolated(task, pair.sourceSpec(), pair.targetSpec(),
                    List.of(
                            TaskFixture.TableModelSpec.table(bad1, simplePgFields()),
                            TaskFixture.TableModelSpec.table(bad2, simplePgFields()),
                            TaskFixture.TableModelSpec.table(ok, simplePgFields())),
                    "pg-src-" + pair.table());

            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);
            assertEquals(2, harness.tm().getSkippedErrorTables(taskId).size());

            // 仅修复 bad1 并置为 RECOVERING，bad2 保持 SKIPPED
            pair.targetJdbc().execute("ALTER TABLE \"" + bad1 + "\" ALTER COLUMN name TYPE VARCHAR(64)");
            harness.tm().setSkipErrorTableStatus(taskId, bad1, SkipErrorTableStatusEnum.RECOVERING.name());

            harness.runtime().resubmitExistingTask(taskId);
            harness.trackTask(taskId);
            harness.awaitTaskError(taskId, 90);

            // bad1 重跑成功并上报 reportTableRecovered，bad2 保持跳过，全量收尾抛 15025(param=1)
            assertEquals(1L, pair.targetJdbc().count(bad1), "bad1 恢复表必须重跑落库成功");
            assertEquals("RECOVER_BAD1_OK", pair.targetJdbc().queryRowByPk(bad1, "id", 1).get("name"));
            assertEquals(0L, pair.targetJdbc().count(bad2), "未恢复的 bad2 必须保持跳过");
            assertTrue(harness.tm().getRecoveredTableRequests(taskId).stream().anyMatch(l -> l.contains(bad1)),
                    "bad1 恢复后必须上报 reportTableRecovered");
            assertFalse(harness.tm().getRecoveredTableRequests(taskId).stream().anyMatch(l -> l.contains(bad2)),
                    "保持 SKIPPED 的 bad2 严禁上报恢复");
            assertEquals(1, harness.tm().getSkippedErrorTables(taskId).size(), "剩余跳过表数必须精确为 1");

            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
            assertTrue(errors.stream().anyMatch(e -> TaskTargetProcessorExCode_15.HAS_SKIP_ERROR_TABLE.equals(String.valueOf(e.get("code")))
                            && String.valueOf(e.get("message")).contains("1 error tables have been skipped")),
                    "部分恢复后全量收尾因 getSkipCounts()==1 仍须抛 HAS_SKIP_ERROR_TABLE(15025, 1)，实际=" + errors);
        } finally {
            stopAndCleanupPg(taskId, pair, bad1, bad2, ok);
        }
    }

    private static TaskDto buildSkipTableCandidate(
            String syncType, boolean isTest, boolean isPreview, TaskDto.SkipErrorEvent.ErrorMode errorMode) {
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setName("it-skip-candidate");
        dto.setSyncType(syncType);
        dto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        if (isTest) {
            dto.setSyncType(TaskDto.SYNC_TYPE_TEST_RUN);
        }
        dto.setPreview(isPreview);
        TaskDtoBuilder.configureSkipErrorEvent(dto, errorMode, TaskDto.SkipErrorEvent.LimitMode.Disable, 0L, 0);
        return dto;
    }

    private static SkipErrorTable newMockStorageSkipErrorTable(String taskId) throws Exception {
        Constructor<SkipErrorTable> ctor = SkipErrorTable.class.getDeclaredConstructor(
                String.class, ObsLogger.class, SkipErrorTableStorage.class);
        ctor.setAccessible(true);
        return ctor.newInstance(taskId, mock(ObsLogger.class), mock(SkipErrorTableStorage.class));
    }

    private static ISkipErrorTable registerRealSkipErrorTable(TaskDto taskDto) throws Exception {
        String taskId = taskDto.getId().toHexString();
        HttpClientMongoOperator httpOp = (HttpClientMongoOperator) harness.runtime().getBean(ClientMongoOperator.class);
        ObsLogger obsLogger = ObsLoggerFactory.getInstance().getObsLogger(taskDto);
        SkipErrorTableStorage storage = new SkipErrorTableStorage(httpOp);
        Constructor<SkipErrorTable> ctor = SkipErrorTable.class.getDeclaredConstructor(
                String.class, ObsLogger.class, SkipErrorTableStorage.class);
        ctor.setAccessible(true);
        SkipErrorTable instance = ctor.newInstance(taskId, obsLogger, storage);
        synchronized (ISkipErrorTable.INSTANCES) {
            ISkipErrorTable.INSTANCES.put(taskId, instance);
        }
        return instance;
    }

    private static void preparePgTaskIsolated(
            TaskDto taskDto,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            List<TaskFixture.TableModelSpec> tableSpecs,
            String sourceNodeId) {
        com.tapdata.tm.commons.dag.Node<?> srcNode = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        srcNode.setId(sourceNodeId);
        for (com.tapdata.tm.commons.dag.Edge edge : taskDto.getDag().getEdges()) {
            if (TaskDtoBuilder.SOURCE_NODE_ID.equals(edge.getSource())) {
                edge.setSource(sourceNodeId);
            }
        }
        taskDto.setDag(com.tapdata.tm.commons.dag.DAG.build(taskDto.getDag().toDag()));
        TaskFixture.prepareCustom(
                harness.runtime(), taskDto, List.of(sourceSpec, targetSpec), Map.of(sourceNodeId, tableSpecs));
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
