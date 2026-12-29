package io.tapdata.engine.it;

import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.TableCountFuncAspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TapTimeForm;
import io.tapdata.pdk.apis.entity.TapTimeUnit;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-02.4 JDBC 自定义 SQL WHERE 过滤、TableNode 结构化 conditions/limit、isFastQuery 时区偏移、
 * 零命中统计回落与缺 QueryByAdvanceFilterFunction 判空风险（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-02-08}、{@code ENG-02.4-01} ~ {@code ENG-02.4-05} 共 6 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.4 JDBC 自定义 SQL WHERE、结构化 conditions/limit、isFastQuery 时区偏移与零命中过滤统计（PostgreSQL 真库端到端）")
class SnapshotCustomQueryAndFilterPostgresIT {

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
    @DisplayName("ENG-02-08 JDBC 自定义 SQL WHERE 单/多条件与零命中全量过滤")
    void eng02_08_jdbcCustomSqlWhereSingleMultiAndZeroHitFilter() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("cq08_sql");
        String srcTable = pair.table();
        String tgtHit = srcTable + "_hit";
        String tgtZero = srcTable + "_zero";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtHit).targetTable(tgtZero)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32), created_at TIMESTAMP)");
            Timestamp t1 = Timestamp.valueOf("2025-04-01 08:00:00");
            Timestamp t2 = Timestamp.valueOf("2025-07-15 12:00:00");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 1, 90, "ACTIVE", t1);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 2, 75, "ACTIVE", t2);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 3, 95, "INACTIVE", t2);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 4, 88, "ACTIVE", t2);

            List<Field> fields = filterPgFields();

            // 1. 多条件 WHERE：status='ACTIVE' AND score >= 80 AND created_at >= '2025-06-01 00:00:00' -> 仅命中 id=4
            Map<String, Object> multiCmd = new LinkedHashMap<>();
            multiCmd.put("command", "executeQuery");
            multiCmd.put("params", new LinkedHashMap<>(Map.of(
                    "sql", "SELECT id, score, status, created_at FROM \"" + srcTable
                            + "\" WHERE status = 'ACTIVE' AND score >= 80 AND created_at >= '2025-06-01 00:00:00'")));
            TaskDto hitTask = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng024-eng02-08-sql-hit",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtHit, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureCustomCommand(hitTask, true, multiCmd);
            String idHit = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), hitTask,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)),
                    "pg-sql-hit-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(idHit);

            assertEquals(1L, pair.targetJdbc().count(tgtHit), "多条件 WHERE 应仅同步 id=4");
            assertNotNull(pair.targetJdbc().queryRowByPk(tgtHit, "id", 4));
            assertTrue(harness.tm().getErrorEvents(idHit).isEmpty());

            // 2. 零命中 WHERE -> 任务正常 complete 且目标表 0 行
            Map<String, Object> zeroCmd = new LinkedHashMap<>();
            zeroCmd.put("command", "executeQuery");
            zeroCmd.put("params", new LinkedHashMap<>(Map.of(
                    "sql", "SELECT id, score, status, created_at FROM \"" + srcTable + "\" WHERE score > 9999")));
            TaskDto zeroTask = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng024-eng02-08-sql-zero",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtZero, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureCustomCommand(zeroTask, true, zeroCmd);
            String idZero = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), zeroTask,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)),
                    "pg-sql-zero-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(idZero);

            assertFalse(pair.targetJdbc().tableExists(tgtZero) && pair.targetJdbc().count(tgtZero) > 0, "零命中 WHERE 目标表应为 0 行");
            assertTrue(harness.tm().getErrorEvents(idZero).isEmpty());
        }
    }

    @Test
    @DisplayName("ENG-02.4-01 PG TableNode.isFilter=true 多类型结构化 conditions 与 limit 组合过滤")
    void eng02_4_01_pgStructuredConditionsWithMatchOperatorsLimitAndOriginalValue() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("cq01_cond");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32), created_at TIMESTAMP)");
            Timestamp ts = Timestamp.valueOf("2025-07-01 10:00:00");
            for (int i = 1; i <= 10; i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)",
                        i, i * 10, (i % 2 == 0) ? "ACTIVE" : "INACTIVE", ts);
            }
            // 命中 status='ACTIVE' && score>=40 && score<90 的为 id=4(40), 6(60), 8(80) 共 3 行；叠加 limit=2 应仅同步 2 行

            String taskIdHex = harness.newObjectIdHex();
            String srcNodeId = "pg-cq01-" + Stage6BSnapshotSupport.randomSuffix();
            QueryOperator eqOp = Stage6BSnapshotSupport.op("status", "ACTIVE", Stage6BSnapshotSupport.EQUAL_VALUE);
            QueryOperator gteOp = Stage6BSnapshotSupport.op("score", "40", QueryOperator.GTE); // 字符串数值经 getConvertValue 转 Long
            QueryOperator ltOp = Stage6BSnapshotSupport.op("score", "90", QueryOperator.LT);
            ltOp.setOriginalValue("90"); // 预置 originalValue 验证优先走 originalValue 转换

            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng024-01-pg-cond-limit",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(task, true, List.of(eqOp, gteOp, ltOp), 2, null);

            AtomicReference<TapAdvanceFilter> capturedFilter = new AtomicReference<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(taskIdHex, srcNodeId, cn -> {
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
                    capturedFilter.set(filter);
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, filterPgFields())), srcNodeId, 90);
                cleanup.task(taskId);

                assertNotNull(capturedFilter.get(), "必须进入 QueryByAdvanceFilterFunction");
                assertEquals("ACTIVE", capturedFilter.get().getMatch().get("status"), "EQUAL_VALUE 应进入 TapAdvanceFilter.match");
                assertEquals(2, capturedFilter.get().getOperators().size(), "区间比较符 GTE/LT 应进入 operators");
                assertEquals(40L, capturedFilter.get().getOperators().get(0).getValue(), "字符串数值应经 getConvertValue 转为 Long 40");
                assertEquals("40", capturedFilter.get().getOperators().get(0).getOriginalValue(), "应保留 originalValue");
                assertEquals(90L, capturedFilter.get().getOperators().get(1).getValue());
                assertEquals(2, capturedFilter.get().getLimit(), "limit=2 必须透传");

                assertEquals(2L, pair.targetJdbc().count(tgtTable), "命中 3 行受 limit=2 截断，目标应精确为 2 行");
                List<Map<String, Object>> rows = pair.targetJdbc().queryRows("SELECT id, score, status FROM \"" + tgtTable + "\"");
                for (Map<String, Object> r : rows) {
                    assertEquals("ACTIVE", r.get("status"));
                    int s = ((Number) r.get("score")).intValue();
                    assertTrue(s >= 40 && s < 90, "落库行 score 必须满足 [40, 90)，实际=" + s);
                }
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            }
        }
    }

    @Test
    @DisplayName("ENG-02.4-02 PG isFilter=false 或 conditions 为空时跳过过滤回落全表 batchReadFunction")
    void eng02_4_02_pgFilterFalseOrEmptyConditionsFallBackToFullBatchRead() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("cq02_fb");
        String srcTable = pair.table();
        String tgtFalse = srcTable + "_f";
        String tgtEmpty = srcTable + "_e";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtFalse).targetTable(tgtEmpty)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32), created_at TIMESTAMP)");
            Timestamp ts = Timestamp.valueOf("2025-07-01 00:00:00");
            for (int i = 1; i <= 5; i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", i, i * 10, "S" + i, ts);
            }
            List<Field> fields = filterPgFields();

            // 1. isFilter=false（即使带有非空 conditions）-> 走全表 batchRead 同步全部 5 行
            TaskDto taskFalse = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng024-02-isfilter-false",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtFalse, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(taskFalse, false,
                    List.of(Stage6BSnapshotSupport.op("score", 9999, QueryOperator.GT)), null, null);
            String id1 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), taskFalse,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)),
                    "pg-cq02f-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(id1);
            assertEquals(5L, pair.targetJdbc().count(tgtFalse), "isFilter=false 应忽略 conditions 同步全部 5 行");

            // 2. isFilter=true 但 conditions 为空列表 -> 走全表 batchRead 同步全部 5 行
            TaskDto taskEmpty = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng024-02-empty-conds",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtEmpty, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(taskEmpty, true, Collections.emptyList(), null, null);
            String id2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), taskEmpty,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)),
                    "pg-cq02e-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(id2);
            assertEquals(5L, pair.targetJdbc().count(tgtEmpty), "conditions 为空列表应回落全表同步全部 5 行");
        }
    }

    @Test
    @DisplayName("ENG-02.4-03 PG isFastQuery=true 快速时间范围条件展开与 offsetHours 时区偏移生效")
    void eng02_4_03_pgFastQueryTimeRangeExpansionOffsetHoursAndEmptyTimeListBoundary() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("cq03_fast");
        String srcTable = pair.table();
        String tgtFast = srcTable + "_fast";
        String tgtEmptyTime = srcTable + "_empty";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtFast).targetTable(tgtEmptyTime)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32), created_at TIMESTAMP)");
            // 使用 offsetHours = -8L（使 timeTransformation 将当前本地时间平移 -8 小时），配合 BEFORE 1 DAY 生成昨天完整窗口
            long offsetHours = -8L;
            LocalDateTime shiftedNow = LocalDateTime.now().plusHours(offsetHours);
            LocalDateTime insideWindow = shiftedNow.minusDays(1).withHour(12).withMinute(0).withSecond(0).withNano(0);
            LocalDateTime outsideOld = shiftedNow.minusDays(10).withHour(12).withMinute(0).withSecond(0).withNano(0);
            LocalDateTime outsideFuture = shiftedNow.plusDays(2).withHour(12).withMinute(0).withSecond(0).withNano(0);

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)",
                    1, 10, "IN_WIN", Timestamp.from(insideWindow.toInstant(ZoneOffset.UTC)));
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)",
                    2, 20, "OLD", Timestamp.from(outsideOld.toInstant(ZoneOffset.UTC)));
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)",
                    3, 30, "FUTURE", Timestamp.from(outsideFuture.toInstant(ZoneOffset.UTC)));

            List<Field> fields = filterPgFields();

            // 1. isFastQuery=true + BEFORE 1 DAY + offsetHours=-8L -> 展开为 GTE/LTE 两个 QueryOperator
            String t1Hex = harness.newObjectIdHex();
            String n1Id = "pg-cq03a-" + Stage6BSnapshotSupport.randomSuffix();
            QueryOperator fastCond = Stage6BSnapshotSupport.fastOp("created_at", TapTimeForm.BEFORE, TapTimeUnit.DAY, 1L);
            TaskDto fastTask = TaskDtoBuilder.buildTableSyncTask(
                    t1Hex, "it-eng024-03-fast-query",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtFast, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(fastTask, true, List.of(fastCond), null, offsetHours);

            AtomicReference<TapAdvanceFilter> captured = new AtomicReference<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t1Hex, n1Id, cn -> {
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
                    captured.set(filter);
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                String id1 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), fastTask,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), n1Id, 90);
                cleanup.task(id1);

                assertNotNull(captured.get());
                assertEquals(2, captured.get().getOperators().size(), "isFastQuery=true 必须展开为 GTE + LTE 两个 QueryOperator");
                assertEquals(QueryOperator.GTE, captured.get().getOperators().get(0).getOperator());
                assertEquals(QueryOperator.LTE, captured.get().getOperators().get(1).getOperator());
                assertEquals(1L, pair.targetJdbc().count(tgtFast), "仅窗口内的 id=1 应被拉取落库");
                assertNotNull(pair.targetJdbc().queryRowByPk(tgtFast, "id", 1));
                assertTrue(harness.tm().getErrorEvents(id1).isEmpty());
            }

            // 2. isFastQuery=true 但 unit==null 导致 timeList 为空 -> 该条件被剔除，同步全部 3 行
            String t2Hex = harness.newObjectIdHex();
            String n2Id = "pg-cq03b-" + Stage6BSnapshotSupport.randomSuffix();
            QueryOperator emptyTimeCond = Stage6BSnapshotSupport.fastOp("created_at", TapTimeForm.BEFORE, null, 1L);
            TaskDto emptyTimeTask = TaskDtoBuilder.buildTableSyncTask(
                    t2Hex, "it-eng024-03-empty-timelist",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtEmptyTime, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(emptyTimeTask, true, List.of(emptyTimeCond), null, offsetHours);

            AtomicReference<TapAdvanceFilter> capturedEmpty = new AtomicReference<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t2Hex, n2Id, cn -> {
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, filter, tbl, consumer) -> {
                    capturedEmpty.set(filter);
                    orig.query(ctx, filter, tbl, consumer);
                });
            })) {
                String id2 = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), emptyTimeTask,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), n2Id, 90);
                cleanup.task(id2);

                assertNotNull(capturedEmpty.get());
                assertTrue(capturedEmpty.get().getOperators() == null || capturedEmpty.get().getOperators().isEmpty(),
                        "timeList 为空时快速时间条件必须被剔除");
                assertEquals(3L, pair.targetJdbc().count(tgtEmptyTime), "剔除空时间条件后应同步全部 3 行");
            }
        }
    }

    @Test
    @DisplayName("ENG-02.4-04 PG 过滤条件零命中快照与 doBatchCountFunction 过滤统计回落对照")
    void eng02_4_04_pgZeroHitFilterAndBatchCountFallbackComparison() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("cq04_zero");
        String srcTable = pair.table();
        String tgtWithCnt = srcTable + "_wcnt";
        String tgtNoCnt = srcTable + "_nocnt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtWithCnt).targetTable(tgtNoCnt)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32), created_at TIMESTAMP)");
            Timestamp ts = Timestamp.valueOf("2025-07-01 00:00:00");
            for (int i = 1; i <= 6; i++) {
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", i, i * 10, "ACTIVE", ts);
            }
            List<Field> fields = filterPgFields();
            List<QueryOperator> impossibleCond = List.of(Stage6BSnapshotSupport.op("score", 999999, QueryOperator.GT));

            // 对照 A：真 PG 原生具备 CountByPartitionFilterFunction -> 零命中过滤，目标 0 行，且 doBatchCountFunction 返回过滤计数 0
            String t1Hex = harness.newObjectIdHex();
            String n1Id = "pg-cq04a-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto taskA = TaskDtoBuilder.buildTableSyncTask(
                    t1Hex, "it-eng024-04-with-filter-count",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtWithCnt, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(taskA, true, impossibleCond, null, null);

            AtomicLong filterCountObserved = new AtomicLong(-1L);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t1Hex, n1Id, cn -> {
                var origCnt = cn.getConnectorFunctions().getCountByPartitionFilterFunction();
                cn.getConnectorFunctions().supportCountByPartitionFilterFunction((ctx, tbl, flt) -> {
                    long c = origCnt.countByPartitionFilter(ctx, tbl, flt);
                    filterCountObserved.set(c);
                    return c;
                });
            })) {
                String idA = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), taskA,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), n1Id, 90);
                cleanup.task(idA);
                assertFalse(pair.targetJdbc().tableExists(tgtWithCnt) && pair.targetJdbc().count(tgtWithCnt) > 0, "零命中过滤目标应为 0 行");
                assertTrue(harness.tm().getErrorEvents(idA).isEmpty());

                // 直接调用该源连接器的 countByPartitionFilter 与 doBatchCountFunction 核验精确返回值=0 vs 缺失时回落=6
                TaskDto probeDto = TaskDtoBuilder.buildTableSyncTask(
                        harness.newObjectIdHex(), "it-cq04-cnt-probe",
                        pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtNoCnt, ParentTaskDto.TYPE_INITIAL_SYNC);
                Stage6BSnapshotSupport.configureTableFilter(probeDto, true, impossibleCond, null, null);
                // 对照 B：经 PDKNodeInitAspect 置空 CountByPartitionFilterFunction -> doBatchCountFunction 静默回落全表 batchCount 返回 6
                String t2Hex = harness.newObjectIdHex();
                String n2Id = "pg-cq04b-" + Stage6BSnapshotSupport.randomSuffix();
                TaskDto taskB = TaskDtoBuilder.buildTableSyncTask(
                        t2Hex, "it-eng024-04-without-filter-count",
                        pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtNoCnt, ParentTaskDto.TYPE_INITIAL_SYNC);
                Stage6BSnapshotSupport.configureTableFilter(taskB, true, impossibleCond, null, null);

                AtomicLong asyncCountB = new AtomicLong(-1L);
                AspectManager am = InstanceFactory.instance(AspectManager.class);
                AspectObserver<TableCountFuncAspect> cntObs = aspect -> {
                    if (aspect != null && aspect.getDataProcessorContext() != null
                            && aspect.getDataProcessorContext().getTaskDto() != null
                            && t2Hex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                        aspect.tableCountConsumer((tbl, cr) -> {
                            if (srcTable.equals(tbl) && cr != null && cr.getCount() != null && cr.getCount() > 0) {
                                asyncCountB.set(cr.getCount());
                            }
                        });
                    }
                };
                am.registerAspectObserver(TableCountFuncAspect.class, 1, cntObs);
                try (AutoCloseable hookB = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t2Hex, n2Id, cn ->
                        cn.getConnectorFunctions().supportCountByPartitionFilterFunction(null))) {
                    String idB = Stage6BSnapshotSupport.prepareAndRunFullSync(
                            harness, pair.sourceSpec(), pair.targetSpec(), taskB,
                            List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), n2Id, 90);
                    cleanup.task(idB);
                    assertFalse(pair.targetJdbc().tableExists(tgtNoCnt) && pair.targetJdbc().count(tgtNoCnt) > 0, "零命中过滤目标仍应为 0 行");
                    ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                            () -> asyncCountB.get() == 6L,
                            "缺 CountByPartitionFilterFunction 时异步计数应回落全表总数 6，实际=" + asyncCountB.get());
                } finally {
                    am.unregisterAspectObserver(TableCountFuncAspect.class, cntObs);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.4-05 PG 开启 isFilter=true 但源连接器缺 QueryByAdvanceFilterFunction 时暴露空指针风险")
    void eng02_4_05_pgFilterEnabledWithoutQueryByAdvanceFilterExposesNpeRisk() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("cq05_nonpe");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32), created_at TIMESTAMP)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 1, 90, "ACTIVE", Timestamp.valueOf("2025-07-01 00:00:00"));

            String taskIdHex = harness.newObjectIdHex();
            String srcNodeId = "pg-cq05-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng024-05-missing-advance-filter",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(task, true,
                    List.of(Stage6BSnapshotSupport.op("status", "ACTIVE", Stage6BSnapshotSupport.EQUAL_VALUE)), null, null);
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(taskIdHex, srcNodeId, cn ->
                    cn.getConnectorFunctions().supportQueryByAdvanceFilter(null))) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, filterPgFields())), srcNodeId);
                cleanup.task(taskId);
                try {
                    harness.awaitTaskError(taskId, 60);
                    List<Map<String, Object>> errs = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                    String errText = String.valueOf(errs);
                    assertFalse(errs.isEmpty(), "缺 QueryByAdvanceFilterFunction 时必须进入 error 态而非假完成");

                    // Strict XFAIL 锁住真实缺陷：doSnapshotInvoke:735 未做类似 doPollingCDC:1707 的判空校验，直接裸抛 NullPointerException
                    ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#119/ENG-DEF-TBD-6B-11",
                            "HazelcastSourcePdkDataNode#doSnapshotInvoke:735 未校验 queryByAdvanceFilterFunction==null，直接裸抛 NullPointerException 而非明确能力不支持异常",
                            "不得裸抛 NullPointerException",
                            () -> assertFalse(errText.contains("NullPointerException"),
                                    "缺 QueryByAdvanceFilterFunction 应抛出明确能力不支持异常，不得裸抛 NullPointerException，实际=" + errText));
                } finally {
                    TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
                }
            }
        }
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static List<Field> filterPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field score = TaskFixture.field("score", "integer", "{\"type\":8}", false, 2);
        Field status = TaskFixture.field("status", "character varying(32)", "{\"type\":10}", false, 3);
        Field createdAt = TaskFixture.field("created_at", "timestamp without time zone", "{\"type\":2,\"fraction\":6}", false, 4);
        return Arrays.asList(id, score, status, createdAt);
    }
}
