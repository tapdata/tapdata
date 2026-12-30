package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.JSONUtil;
import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataHeartbeatEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapDouble;
import io.tapdata.entity.schema.type.TapFloat;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.entity.SortOn;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TapTimeForm;
import io.tapdata.pdk.apis.entity.TapTimeUnit;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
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

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-02.5 PG 最小权限只读视图与字段轮询增量（{@code SyncProgress.Type.POLLING_CDC}，PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-02-10}、{@code ENG-02-11}、{@code ENG-02.5-01} ~ {@code ENG-02.5-12} 共 14 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.5 PG 最小权限只读视图字段轮询、水印推进更新、类型转换、硬下界钳制与异常边界（PostgreSQL 真库端到端）")
class SnapshotViewPollingPostgresIT {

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
    @DisplayName("ENG-02-10 PG 只读视图字段轮询（polling）：仅授视图 SELECT 权限、新插拉取与基表 UPDATE 推进 wm 更新目标不重行（红线 #7）")
    void eng02_10_pgLeastPrivilegeReadOnlyViewPollingInsertAndUpdateWithWmAdvance() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp10_ro");
        String baseTable = pair.table() + "_base";
        String viewName = pair.table() + "_view";
        String tgtTable = pair.table() + "_tgt";
        String roRole = "it_vpro_" + Stage6BSnapshotSupport.randomSuffix();
        String roPwd = "RoPass_" + Stage6BSnapshotSupport.randomSuffix();

        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(baseTable).sourceView(viewName).targetTable(tgtTable).role(roRole)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + baseTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 1, "init_1", 10L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 2, "init_2", 20L);
            pair.sourceJdbc().createView(viewName, "SELECT id, name, wm FROM \"" + baseTable + "\"");
            // 仅授视图 SELECT 权限（无基表权限、无复制槽权限）
            pair.sourceJdbc().createReadOnlyUserForObject(roRole, roPwd, viewName);

            TaskFixture.ConnSpec roSourceSpec = clonePgSpecWithCredentials(pair.sourceSpec(), roRole, roPwd, "pg-ro-" + viewName);
            String tHex = harness.newObjectIdHex();
            cleanup.task(tHex);
            TaskDto task = TaskDtoBuilder.buildViewPollingTask(
                    tHex, "it-eng025-eng02-10-ro-view",
                    roSourceSpec.id, viewName, pair.targetSpec().id, tgtTable,
                    "wm", "0", 500);
            String srcNodeId = "pg-vp10-" + Stage6BSnapshotSupport.randomSuffix();
            String taskId = harness.prepareAndStartCdc(
                    roSourceSpec, pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.view(viewName, pollingPgFields())), srcNodeId);

            // 1. 全量阶段 2 行到达目标 PG
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTable, 2L, Duration.ofSeconds(60));
            assertEquals("init_1", pair.targetJdbc().queryRowByPk(tgtTable, "id", 1).get("name"));

            // 2. 基表新插行 wm=30 -> 轮询拉取落目标
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 3, "new_3", 30L);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 3, Map.of("name", "new_3", "wm", 30L), Duration.ofSeconds(60));

            // 3. 红线 #7 核心断言：基表 UPDATE 已有行 id=1 并推进 wm=40 -> 目标原地更新而非重复插行！
            pair.sourceJdbc().executeUpdate("UPDATE \"" + baseTable + "\" SET name = ?, wm = ? WHERE id = ?", "updated_1", 40L, 1);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 1, Map.of("name", "updated_1", "wm", 40L), Duration.ofSeconds(60));
            assertEquals(3L, pair.targetJdbc().count(tgtTable),
                    "红线 #7：基表 UPDATE 已有行并推进 wm 后，目标表必须原地更新保持精确 3 行，严禁重复插行");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-02-11 字段轮询严格 > 边界、appendWrite 对照、空视图起步、1050 行跨批与停机重启位点续跑")
    void eng02_11_strictGtBoundaryAppendWriteComparisonEmptyStartOver1000BatchAndRestartResume() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp11_full");
        String baseTable = pair.table() + "_base";
        String viewName = pair.table() + "_view";
        String tgtUpsert = pair.table() + "_ups";
        String tgtAppend = pair.table() + "_app";

        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(baseTable).sourceView(viewName).targetTable(tgtUpsert).targetTable(tgtAppend)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + baseTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");
            pair.sourceJdbc().createView(viewName, "SELECT id, name, wm FROM \"" + baseTable + "\"");

            // 1. 空视图起步 + 1050 行跨批（>1000）+ 严格 > 边界 + 停机无重置重启延续 pollingOffset
            String uHex = harness.newObjectIdHex();
            cleanup.task(uHex);
            String nUpsert = "pg-vp11-u-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto upsertTask = TaskDtoBuilder.buildViewPollingTask(
                    uHex, "it-eng025-eng02-11-upsert",
                    pair.sourceSpec().id, viewName, pair.targetSpec().id, tgtUpsert,
                    "wm", null, 500);
            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), upsertTask,
                    List.of(TaskFixture.TableModelSpec.view(viewName, pollingPgFields())), nUpsert);

            // 空视图起步后一次性写入 1050 行（wm=1..1050），验证跨批（1000+50）拉齐
            try (Connection conn = pair.sourceJdbc().openConnection();
                 PreparedStatement ps = conn.prepareStatement("INSERT INTO \"" + baseTable + "\" (id, name, wm) VALUES (?, ?, ?)")) {
                for (int i = 1; i <= 1050; i++) {
                    ps.setInt(1, i);
                    ps.setString(2, "row_" + i);
                    ps.setLong(3, i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtUpsert, 1050L, Duration.ofSeconds(90));

            // 严格 > 边界对照：写入同 wm=1050 的行 id=2000，再写入 wm=1051 的哨兵行 id=2001 -> id=2001 必到达而 id=2000 绝不被拉取
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 2000, "same_wm_1050", 1050L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 2001, "gt_wm_1051", 1051L);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtUpsert, "id", 2001, Map.of("name", "gt_wm_1051"), Duration.ofSeconds(60));
            assertNull(pair.targetJdbc().queryRowByPk(tgtUpsert, "id", 2000),
                    "严格 > 边界：与当前水位相等（wm=1050）的行 id=2000 不得被拉取");

            // 等 syncProgress 持久化后停机，向目标表修改哨兵行 id=1 值以检测是否从头重拉，无重置重启仅拉 wm=1052
            ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId) != null,
                    "轮询位点应持久化至 MockTM syncProgress");
            harness.stopCleanly(taskId);

            pair.targetJdbc().executeUpdate("UPDATE \"" + tgtUpsert + "\" SET name = ? WHERE id = ?", "sentinel_no_replay", 1);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 2002, "after_restart", 1052L);

            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtUpsert, "id", 2002, Map.of("name", "after_restart"), Duration.ofSeconds(60));
            assertEquals("sentinel_no_replay", pair.targetJdbc().queryRowByPk(tgtUpsert, "id", 1).get("name"),
                    "停机重启必须延续 pollingOffset，严禁从头重拉覆写已有哨兵行 id=1");
            assertEquals(1052L, pair.targetJdbc().count(tgtUpsert));
            harness.stopCleanly(taskId);

            // 2. appendWrite 对照：基表 UPDATE 推进 wm 后，因轮询发出 TapInsertRecordEvent 且目标为 appendWrite，产生重复行（与 updateOrInsert 对照）
            pair.sourceJdbc().execute("TRUNCATE TABLE \"" + baseTable + "\"");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + baseTable + "\" VALUES (?, ?, ?)", 1, "app_v1", 10L);
            // 目标表不建主键以验证 appendWrite 真正追加重复行
            pair.targetJdbc().execute("CREATE TABLE \"" + tgtAppend + "\" (id INT, name VARCHAR(64), wm BIGINT)");

            String aHex = harness.newObjectIdHex();
            cleanup.task(aHex);
            String nAppend = "pg-vp11-a-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto appendTask = TaskDtoBuilder.buildViewPollingTask(
                    aHex, "it-eng025-eng02-11-appendwrite",
                    pair.sourceSpec().id, viewName, pair.targetSpec().id, tgtAppend,
                    "wm", "0", 500);
            TaskDtoBuilder.configureTargetWrite(appendTask, "keepData", "appendWrite", null, null, null, null);
            String appTaskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), appendTask,
                    List.of(TaskFixture.TableModelSpec.view(viewName, noPkPollingPgFields())), nAppend);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtAppend, 1L, Duration.ofSeconds(60));
            pair.sourceJdbc().executeUpdate("UPDATE \"" + baseTable + "\" SET name = ?, wm = ? WHERE id = ?", "app_v2", 20L, 1);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtAppend, 2L, Duration.ofSeconds(60));
            List<Map<String, Object>> appRows = pair.targetJdbc().queryRows("SELECT id, name, wm FROM \"" + tgtAppend + "\" ORDER BY wm");
            assertEquals(2, appRows.size(), "appendWrite 对照组下推进 wm 应追加产生 2 行");
            assertEquals("app_v1", appRows.get(0).get("name"));
            assertEquals("app_v2", appRows.get(1).get("name"));
            harness.stopCleanly(appTaskId);
        }
    }

    @Test
    @DisplayName("ENG-02.5-01 纯增量（CDC）轮询未配置 defaultValue（空串/null）快速抛出 IllegalArgumentException")
    void eng02_5_01_pureCdcPollingMissingDefaultValueThrowsIllegalArgument() {
        for (String missingDefault : Arrays.asList("", null)) {
            DataProcessorContext ctx = mockPollingContext(ParentTaskDto.TYPE_CDC, "t_v", "wm", missingDefault,
                    new TapNumber().minValue(BigDecimal.ZERO).maxValue(BigDecimal.valueOf(Long.MAX_VALUE)));
            HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx);
            TableNode tn = (TableNode) ctx.getNode();
            TapTable tt = ctx.getTapTableMap().get("t_v");

            IllegalStateException wrapped = assertThrows(IllegalStateException.class,
                    () -> Stage6BSnapshotSupport.invokePrivate(node, "getTablePollingCDCOffset",
                            new Class<?>[]{TableNode.class, String.class, TapTable.class, Map.class},
                            tn, "t_v", tt, new HashMap<>()));
            Throwable cause = wrapped.getCause() != null ? wrapped.getCause().getCause() : wrapped;
            assertInstanceOf(IllegalArgumentException.class, cause);
            assertTrue(cause.getMessage().contains("must set a start default value"),
                    "纯增量轮询缺 defaultValue 必须抛出含 'must set a start default value' 的 IllegalArgumentException，实际=" + cause.getMessage());
        }
    }

    @Test
    @DisplayName("ENG-02.5-02 纯增量轮询 defaultValue 多类型合法转换（数值、浮点、日期与 GMT 时间）")
    void eng02_5_02_pureCdcPollingDefaultValueMultiTypeConversionsAndRealPgFilter() throws Exception {
        // 1. 精确覆盖 getConvertValue 全部 5 支类型转换契约
        HazelcastSourcePdkDataNode convNode = new HazelcastSourcePdkDataNode(
                mockPollingContext(ParentTaskDto.TYPE_CDC, "t_conv", "wm", "1", new TapNumber()));
        assertEquals(12345L, invokeConvert(convNode, new TapNumber(), "12345"), "TYPE_NUMBER 整数应转 Long");
        assertEquals(12.75d, invokeConvert(convNode, new TapNumber(), "12.75"), "TYPE_NUMBER 含小数点应转 Double");
        assertEquals(3.5d, invokeConvert(convNode, new TapFloat(), "3.5"), "TapFloat 应转 Double");
        assertEquals(9.25d, invokeConvert(convNode, new TapDouble(), "9.25"), "TapDouble 应转 Double");

        Object dateVal = invokeConvert(convNode, new TapDate(), "2025-07-01");
        assertInstanceOf(DateTime.class, dateVal);
        assertEquals(Instant.parse("2025-07-01T00:00:00Z").toEpochMilli(), ((DateTime) dateVal).toInstant().toEpochMilli());

        Object dtVal = invokeConvert(convNode, new TapDateTime().fraction(3), "2025-07-01 12:30:45");
        assertInstanceOf(DateTime.class, dtVal);
        assertEquals(Instant.parse("2025-07-01T12:30:45Z").toEpochMilli(), ((DateTime) dtVal).toInstant().toEpochMilli());

        // 2. 真 PG 端到端纯增量轮询：覆盖 TIMESTAMP、BIGINT 整型、DOUBLE PRECISION 浮点与 DATE 四类真实首轮过滤
        EngineFeatureHarness.DbPair pair = newPgPair("vp02_mt");
        String srcTable = pair.table();
        String tgtTs = srcTable + "_ts";
        String tgtInt = srcTable + "_int";
        String tgtDbl = srcTable + "_dbl";
        String tgtDate = srcTable + "_date";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTs).targetTable(tgtInt).targetTable(tgtDbl).targetTable(tgtDate)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" ("
                    + "id INT PRIMARY KEY, name VARCHAR(64), wm_ts TIMESTAMP NOT NULL, "
                    + "wm_int BIGINT NOT NULL, wm_dbl DOUBLE PRECISION NOT NULL, wm_date DATE NOT NULL)");
            pair.sourceJdbc().execute("INSERT INTO \"" + srcTable + "\" VALUES "
                    + "(1, 'before_default', TIMESTAMP '2025-07-01 09:00:00', 50, 5.25, DATE '2025-06-30')");
            pair.sourceJdbc().execute("INSERT INTO \"" + srcTable + "\" VALUES "
                    + "(2, 'equal_default', TIMESTAMP '2025-07-01 10:00:00', 100, 10.5, DATE '2025-07-01')");
            pair.sourceJdbc().execute("INSERT INTO \"" + srcTable + "\" VALUES "
                    + "(3, 'after_default', TIMESTAMP '2025-07-01 12:00:00', 150, 12.75, DATE '2025-07-02')");

            List<Field> multiFields = multiTypePollingPgFields();

            // 2a. TIMESTAMP GMT defaultValue='2025-07-01 10:00:00' -> DateTime 过滤仅拉 id=3
            verifyRealPgPollingFirstRoundFilter(cleanup, pair, srcTable, tgtTs, multiFields,
                    "wm_ts", "2025-07-01 10:00:00", DateTime.class);
            // 2b. BIGINT defaultValue='100' -> Long 过滤仅拉 id=3
            verifyRealPgPollingFirstRoundFilter(cleanup, pair, srcTable, tgtInt, multiFields,
                    "wm_int", "100", Long.class);
            // 2c. DOUBLE PRECISION defaultValue='10.5' -> Double 过滤仅拉 id=3
            verifyRealPgPollingFirstRoundFilter(cleanup, pair, srcTable, tgtDbl, multiFields,
                    "wm_dbl", "10.5", Double.class);
            // 2d. DATE defaultValue='2025-07-01' -> DateTime 过滤仅拉 id=3
            verifyRealPgPollingFirstRoundFilter(cleanup, pair, srcTable, tgtDate, multiFields,
                    "wm_date", "2025-07-01", DateTime.class);
        }
    }

    private void verifyRealPgPollingFirstRoundFilter(
            Stage6BSnapshotSupport.PgCleanupScope cleanup,
            EngineFeatureHarness.DbPair pair,
            String srcTable,
            String tgtTable,
            List<Field> fields,
            String wmField,
            String defaultVal,
            Class<?> expectedConvertedType) throws Exception {
        String tHex = harness.newObjectIdHex();
        cleanup.task(tHex);
        String nId = "pg-vp02-" + wmField + "-" + Stage6BSnapshotSupport.randomSuffix();
        TaskDto cdcTask = TaskDtoBuilder.buildTableSyncTask(
                tHex, "it-eng025-02-pg-" + wmField,
                pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_CDC);
        Stage6BSnapshotSupport.configurePolling(cdcTask,
                List.of(Stage6BSnapshotSupport.pollingField(wmField, defaultVal)), 500, 1000);

        AtomicReference<TapAdvanceFilter> firstFilter = new AtomicReference<>();
        try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
            QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
            cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, flt, tbl, consumer) -> {
                firstFilter.compareAndSet(null, flt);
                orig.query(ctx, flt, tbl, consumer);
            });
        })) {
            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), cdcTask,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), nId);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 3,
                    Map.of("name", "after_default"), Duration.ofSeconds(60));
            assertNotNull(firstFilter.get(), wmField + " 应下发首轮过滤条件");
            assertEquals(1, firstFilter.get().getOperators().size());
            assertEquals(wmField, firstFilter.get().getOperators().get(0).getKey());
            assertEquals(QueryOperator.GT, firstFilter.get().getOperators().get(0).getOperator());
            assertInstanceOf(expectedConvertedType, firstFilter.get().getOperators().get(0).getValue(),
                    wmField + " 默认值转换类型应为 " + expectedConvertedType.getSimpleName());
            assertEquals(1L, pair.targetJdbc().count(tgtTable), wmField + " 严格大于默认水位的行应仅有 id=3");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-02.5-03 轮询 defaultValue 格式非法抛出 DATA_COVERT_FAILED (11030)")
    void eng02_5_03_invalidDefaultValueThrowsDataConvertFailed11030() {
        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(
                mockPollingContext(ParentTaskDto.TYPE_CDC, "t_bad", "wm", "x", new TapNumber()));

        assertConvertThrows11030(node, new TapNumber(), "not_an_int");
        assertConvertThrows11030(node, new TapNumber(), "bad.float");
        assertConvertThrows11030(node, new TapDouble(), "nan_text");
        assertConvertThrows11030(node, new TapDate(), "2026/01/01");
        assertConvertThrows11030(node, new TapDateTime().fraction(3), "2026/01/01 12:00:00");
    }

    @Test
    @DisplayName("ENG-02.5-04 仅全量任务（INITIAL_SYNC）即使设置 cdcMode=\"polling\" 也不启用轮询增量")
    void eng02_5_04_initialSyncOnlyDoesNotEnablePollingCdc() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp04_init");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)", 1, "init_only", 10L);

            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng025-04-initial-only-polling-flag",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configurePolling(task,
                    List.of(Stage6BSnapshotSupport.pollingField("wm", "0")), 500, 1000);

            String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, pollingPgFields())),
                    "pg-vp04-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(taskId);

            assertEquals(1L, pair.targetJdbc().count(tgtTable));
            assertEquals(TaskDto.STATUS_COMPLETE, harness.runtime().getTaskStatus(taskId),
                    "INITIAL_SYNC 即使配置 cdcMode=polling 也不应进入 doPollingCDC，必须自然 complete");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        }
    }

    @Test
    @DisplayName("ENG-02.5-05 cdcPollingInterval 与 cdcPollingBatchSize 硬下界钳制（500ms / 1000 行）")
    void eng02_5_05_pollingInterval500msAndBatchSize1000HardFloorClamping() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp05_clamp");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");

            String tHex = harness.newObjectIdHex();
            cleanup.task(tHex);
            String nId = "pg-vp05-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildViewPollingTask(
                    tHex, "it-eng025-05-hard-floor",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable,
                    "wm", null, 10); // 故意配低于 500ms
            Stage6BSnapshotSupport.configurePolling(task,
                    List.of(Stage6BSnapshotSupport.pollingField("wm", null)), 10, 50); // 故意配 10ms / 50 行

            List<Integer> observedLimits = new CopyOnWriteArrayList<>();
            List<Long> pollTimestampsMs = new CopyOnWriteArrayList<>();
            List<Integer> nonEmptyBatchSizes = new CopyOnWriteArrayList<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, flt, tbl, consumer) -> {
                    boolean isPollingQuery = flt != null && flt.getSortOnList() != null && !flt.getSortOnList().isEmpty();
                    if (isPollingQuery) {
                        if (flt.getLimit() != null) {
                            observedLimits.add(flt.getLimit());
                        }
                        pollTimestampsMs.add(System.currentTimeMillis());
                    }
                    AtomicInteger batchCount = new AtomicInteger(0);
                    orig.query(ctx, flt, tbl, rs -> {
                        if (rs != null && rs.getResults() != null) {
                            batchCount.addAndGet(rs.getResults().size());
                        }
                        consumer.accept(rs);
                    });
                    if (isPollingQuery && batchCount.get() > 0) {
                        nonEmptyBatchSizes.add(batchCount.get());
                    }
                });
            })) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, pollingPgFields())), nId);
                cleanup.task(taskId);

                // 等待至少 5 次纯 doPollingCDC 空轮询（排除初始快照切入的首跳），收紧后 3 个相邻间隔断言（每次 >= 490ms 且均值 >= 498ms）与 limit==1000
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> pollTimestampsMs.size() >= 5 && !observedLimits.isEmpty(),
                        "等待至少 5 次纯轮询以测量硬下界间隔");
                assertTrue(observedLimits.stream().allMatch(l -> l == 1000),
                        "cdcPollingBatchSize=50 必须被钳制至硬下界 1000，实际=" + observedLimits);
                int n = pollTimestampsMs.size();
                long totalDelta = 0L;
                for (int i = n - 3; i < n; i++) {
                    long delta = pollTimestampsMs.get(i) - pollTimestampsMs.get(i - 1);
                    assertTrue(delta >= 490L, "cdcPollingInterval=10ms 必须被钳制至 500ms 硬下界，实测间隔=" + delta + "ms");
                    totalDelta += delta;
                }
                assertTrue(totalDelta / 3.0d >= 498.0d, "相邻轮询平均间隔应不低于 500ms，实测均值=" + (totalDelta / 3.0d) + "ms");

                // 一次性写入 1050 行，精确断言分两批 [1000, 50] 拉齐（杜绝 [1000, 25, 25] 也能过）
                try (Connection conn = pair.sourceJdbc().openConnection();
                     PreparedStatement ps = conn.prepareStatement("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)")) {
                    for (int i = 1; i <= 1050; i++) {
                        ps.setInt(1, i);
                        ps.setString(2, "b_" + i);
                        ps.setLong(3, i);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTable, 1050L, Duration.ofSeconds(90));
                assertEquals(List.of(1000, 50), nonEmptyBatchSizes,
                        "1050 行按 1000 行硬下界必须精确分两批 [1000, 50] 拉齐，实际=" + nonEmptyBatchSizes);
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.5-06 空视图首轮无数据及空闲周期发射 TapdataHeartbeatEvent(POLLING_CDC)")
    void eng02_5_06_emptyViewEmitsPollingCdcHeartbeatOnFirstLoopAndIdleInterval() throws Exception {
        // 1A. 按实际查询轮数核验 500ms 间隔（heartbeatTime = 60000/500 = 120）在连续 3 轮中仅第 1 轮发射心跳（第 2、3 轮不发）
        List<Long> heartbeatLoops500 = runEmptyPollingHeartbeatProbe(500, 3);
        assertEquals(List.of(1L), heartbeatLoops500,
                "500ms 间隔（heartbeatTime=120）前 3 轮应仅在第 1 轮发射 POLLING_CDC 心跳，第 2、3 轮静默，实际=" + heartbeatLoops500);

        // 1B. 按实际查询轮数核验空闲周期轮心跳：设 20_000ms（heartbeatTime = Math.max(60000/20000, 2) = 3），
        //     实跑 3 轮验证第 1 轮发射、第 2 轮静默、第 3 轮（loopTime % heartbeatTime == 0）再次发射 POLLING_CDC 心跳
        List<Long> heartbeatLoopsPeriodic = runEmptyPollingHeartbeatProbe(20_000, 3);
        assertEquals(List.of(1L, 3L), heartbeatLoopsPeriodic,
                "20000ms 间隔（heartbeatTime=3）跑 3 轮必须精确在第 1 轮与第 3 轮各发 1 次 POLLING_CDC 心跳、第 2 轮静默，实际=" + heartbeatLoopsPeriodic);

        // 2. 真 PG 空视图端到端运行：结构化解析 MockTM syncProgress，精准绑定对应心跳轮次的进度记录校验 streamOffset 与 type
        EngineFeatureHarness.DbPair pair = newPgPair("vp06_hb");
        String baseTable = pair.table() + "_base";
        String viewName = pair.table() + "_view";
        String tgtTable = pair.table() + "_tgt";
        String tHex = harness.newObjectIdHex();
        String nId = "pg-vp06-" + Stage6BSnapshotSupport.randomSuffix();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(baseTable).sourceView(viewName).targetTable(tgtTable).task(tHex)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + baseTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");
            pair.sourceJdbc().createView(viewName, "SELECT id, name, wm FROM \"" + baseTable + "\"");

            TaskDto task = TaskDtoBuilder.buildViewPollingTask(
                    tHex, "it-eng025-06-pg-empty-hb",
                    pair.sourceSpec().id, viewName, pair.targetSpec().id, tgtTable,
                    "wm", null, 500);
            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.view(viewName, pollingPgFields())), nId);

            // 等待出现 syncStage==CDC 且 streamOffset 解码为含 viewName 键的 Map 的真实轮询心跳进度记录（去掉硬编码序号 5 与全历史字符串搜索）
            ObjectMapper om = new ObjectMapper();
            AtomicReference<JsonNode> heartbeatProgressNode = new AtomicReference<>();
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                JsonNode matched = findPollingHeartbeatProgressNode(harness.tm().getSyncProgressHistory(taskId), viewName, om);
                if (matched != null) {
                    heartbeatProgressNode.set(matched);
                    return true;
                }
                return false;
            }, "空视图首轮心跳应持久化 syncStage=CDC 且含合法视图 streamOffset 的 syncProgress 记录");

            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            JsonNode hbNode = heartbeatProgressNode.get();
            assertEquals("CDC", hbNode.path("syncStage").asText(), "绑定心跳进度记录的 syncStage 应为 CDC");
            Object decodedOff = EngineFeatureHarness.decodeJdkStreamOffset(hbNode.path("streamOffset").asText());
            assertInstanceOf(Map.class, decodedOff, "心跳进度记录解码后的 streamOffset 应为合法 Map");
            assertTrue(((Map<?, ?>) decodedOff).containsKey(viewName),
                    "心跳进度记录的 streamOffset 必须包含视图 " + viewName + "，实际=" + decodedOff);

            // Strict XFAIL 锁住真实缺陷：HazelcastTargetPdkBaseNode#flushSyncProgressMap:2220-2232 处理 TapdataHeartbeatEvent
            // 时遗漏 syncProgress.setType(tapdataEvent.getType())，导致该条绑定心跳进度的 type 仍为 NORMAL 而非 POLLING_CDC
            String actualProgressType = hbNode.path("type").asText();
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#120/ENG-DEF-TBD-6B-13",
                    "HazelcastTargetPdkBaseNode#flushSyncProgressMap:2220-2232 处理 TapdataHeartbeatEvent 时遗漏 syncProgress.setType(tapdataEvent.getType())，导致空视图轮询心跳上报的 syncProgress.type 停留在 NORMAL 而非 POLLING_CDC",
                    "绑定空视图心跳进度记录的 type 应为 POLLING_CDC",
                    () -> assertEquals(SyncProgress.Type.POLLING_CDC.name(), actualProgressType,
                            "绑定空视图心跳进度记录的 type 应为 POLLING_CDC，实际=" + actualProgressType + ", node=" + hbNode));
            harness.stopCleanly(taskId);
        }
    }

    private List<Long> runEmptyPollingHeartbeatProbe(int intervalMs, int targetQueries) {
        List<Long> emittedAtLoops = new CopyOnWriteArrayList<>();
        AtomicInteger queryCount = new AtomicInteger(0);
        DataProcessorContext ctx = mockPollingContext(ParentTaskDto.TYPE_INITIAL_SYNC_CDC, "empty_v", "wm", null, new TapNumber());
        TableNode tn = (TableNode) ctx.getNode();
        tn.setCdcPollingInterval(intervalMs);
        tn.setCdcPollingBatchSize(1000);

        ConnectorFunctions fns = new ConnectorFunctions();
        Thread runner = Thread.currentThread();
        fns.supportQueryByAdvanceFilter((c, f, t, consumer) -> {
            int cur = queryCount.incrementAndGet();
            consumer.accept(new FilterResults());
            if (cur >= targetQueries) {
                // 让本轮发射完心跳进入 sleep 时立即中断收尾，不白等尾段 intervalMs
                java.util.concurrent.CompletableFuture.runAsync(() -> {
                    ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(10),
                            () -> runner.getState() == Thread.State.TIMED_WAITING,
                            "等待探针结束尾轮心跳进入 sleep");
                    runner.interrupt();
                });
            }
        });
        ConnectorNode mockCn = mock(ConnectorNode.class);
        when(mockCn.getConnectorFunctions()).thenReturn(fns);
        when(mockCn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockCn).applyClassLoaderContext(any(Runnable.class));

        HazelcastSourcePdkDataNode probe = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public boolean isRunning() {
                return queryCount.get() < targetQueries;
            }

            @Override
            public ConnectorNode getConnectorNode() {
                return mockCn;
            }

            @Override
            public PDKMethodInvoker createPdkMethodInvoker() {
                return PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }

            @Override
            public void enqueue(TapdataEvent ev) {
                if (ev instanceof TapdataHeartbeatEvent hbe) {
                    assertEquals(SyncProgress.Type.POLLING_CDC, hbe.getType(), "心跳事件类型必须为 POLLING_CDC");
                    assertNotNull(hbe.getStreamOffset(), "心跳事件 streamOffset 必须非空合法");
                    emittedAtLoops.add((long) queryCount.get());
                }
            }
        };
        ReflectionTestUtils.setField(probe, "obsLogger", mock(ObsLogger.class));
        SyncProgress sp = new SyncProgress();
        sp.setStreamOffsetObj(new HashMap<>());
        ReflectionTestUtils.setField(probe, "syncProgress", sp);
        try {
            Stage6BSnapshotSupport.invokePrivate(probe, "doPollingCDC");
        } finally {
            Thread.interrupted();
        }
        assertEquals(targetQueries, queryCount.get(), "探针应实际执行 " + targetQueries + " 轮空查询");
        return emittedAtLoops;
    }

    private static JsonNode findPollingHeartbeatProgressNode(
            List<Map<String, Object>> history, String viewName, ObjectMapper om) {
        for (int i = history.size() - 1; i >= 0; i--) {
            Map<String, Object> snap = history.get(i);
            for (Object val : snap.values()) {
                if (!(val instanceof String jsonStr) || !jsonStr.startsWith("{")) {
                    continue;
                }
                try {
                    JsonNode node = om.readTree(jsonStr);
                    if (!"CDC".equals(node.path("syncStage").asText())) {
                        continue;
                    }
                    String streamOff = node.path("streamOffset").asText("");
                    if (streamOff.isEmpty()) {
                        continue;
                    }
                    Object decoded = EngineFeatureHarness.decodeJdkStreamOffset(streamOff);
                    if (decoded instanceof Map<?, ?> m && m.containsKey(viewName)) {
                        return node;
                    }
                } catch (Exception ignored) {
                    // 非目标 JSON 条目跳过
                }
            }
        }
        return null;
    }

    @Test
    @DisplayName("ENG-02.5-07 双水印字段轮询的逐字段 gt AND 语义与 flushPollingCDCOffset 同步推进")
    void eng02_5_07_dualWatermarkPollingAndSemanticsAndOffsetFlush() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp07_dual");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm1 BIGINT NOT NULL, wm2 BIGINT NOT NULL)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 1, "init", 10L, 100L);

            String tHex = harness.newObjectIdHex();
            cleanup.task(tHex);
            String nId = "pg-vp07-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    tHex, "it-eng025-07-dual-wm",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            Stage6BSnapshotSupport.configurePolling(task, List.of(
                    Stage6BSnapshotSupport.pollingField("wm1", null),
                    Stage6BSnapshotSupport.pollingField("wm2", null)), 500, 1000);

            List<TapAdvanceFilter> cdcFilters = new CopyOnWriteArrayList<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, flt, tbl, consumer) -> {
                    if (flt != null && flt.getOperators() != null && flt.getOperators().size() == 2) {
                        cdcFilters.add(flt);
                    }
                    orig.query(ctx, flt, tbl, consumer);
                });
            })) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, dualWmPgFields())), nId);
                cleanup.task(taskId);

                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTable, 1L, Duration.ofSeconds(60));

                // 插入仅推进单个字段的行 id=2 (wm1=20, wm2=100 未大于 100)，以及双字段均递增的行 id=3 (wm1=30, wm2=200)
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 2, "only_wm1_adv", 20L, 100L);
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 3, "both_adv", 30L, 200L);

                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 3,
                        Map.of("name", "both_adv", "wm1", 30L, "wm2", 200L), Duration.ofSeconds(60));

                assertNull(pair.targetJdbc().queryRowByPk(tgtTable, "id", 2),
                        "双水印字段为逐字段 gt AND 语义，仅推进 wm1 而 wm2 未推进的行 id=2 不会被拉取");
                assertFalse(cdcFilters.isEmpty(), "应捕获到包含双字段 gt 运算符的 TapAdvanceFilter");
                // 核验初始双水位实际 GT 值 (wm1>10, wm2>100) 与推进后的双水位实际 GT 值 (wm1>30, wm2>200)
                boolean sawInitialGt = cdcFilters.stream().anyMatch(f ->
                        hasGtOp(f, "wm1", 10L) && hasGtOp(f, "wm2", 100L));
                assertTrue(sawInitialGt, "应观测到初始双水位精确 GT 过滤条件 (wm1>10 AND wm2>100)，实际=" + cdcFilters);
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> cdcFilters.stream().anyMatch(f -> hasGtOp(f, "wm1", 30L) && hasGtOp(f, "wm2", 200L)),
                        "id=3 落库后应观测到推进后的双水位精确 GT 过滤条件 (wm1>30 AND wm2>200)");

                TapAdvanceFilter latest = cdcFilters.get(cdcFilters.size() - 1);
                assertEquals(2, latest.getSortOnList().size(), "两个水印字段均应添加升序排序");
                assertTrue(latest.getSortOnList().stream().allMatch(s -> s.getSort() == SortOn.ASCENDING));

                // 核验双水位持久化至 MockTM syncProgress.streamOffset（wm1=30, wm2=200）
                ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                    String encoded = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                    Object decoded = EngineFeatureHarness.decodeJdkStreamOffset(encoded);
                    if (!(decoded instanceof Map<?, ?> outer)) {
                        return false;
                    }
                    Object tblOff = outer.get(srcTable);
                    if (!(tblOff instanceof Map<?, ?> m)) {
                        return false;
                    }
                    return m.get("wm1") instanceof Number n1 && n1.longValue() == 30L
                            && m.get("wm2") instanceof Number n2 && n2.longValue() == 200L;
                }, "双水位推进后 MockTM 持久化 streamOffset 必须包含 wm1=30 与 wm2=200");

                assertEquals(2L, pair.targetJdbc().count(tgtTable));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.5-08 轮询字段偏移值为 null 时跳过 QueryOperator.gt 仅保留升序排序")
    void eng02_5_08_nullPollingOffsetSkipsGtOperatorAndKeepsAscendingSort() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp08_nulloff");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");

            String tHex = harness.newObjectIdHex();
            String nId = "pg-vp08-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildViewPollingTask(
                    tHex, "it-eng025-08-null-offset",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable,
                    "wm", null, 500);

            AtomicReference<TapAdvanceFilter> nullOffsetFilter = new AtomicReference<>();
            AtomicReference<TapAdvanceFilter> afterNonNullFilter = new AtomicReference<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn -> {
                QueryByAdvanceFilterFunction orig = cn.getConnectorFunctions().getQueryByAdvanceFilterFunction();
                cn.getConnectorFunctions().supportQueryByAdvanceFilter((ctx, flt, tbl, consumer) -> {
                    if (flt != null && flt.getLimit() != null && flt.getLimit() >= 1000) {
                        if (flt.getOperators() == null || flt.getOperators().isEmpty()) {
                            nullOffsetFilter.compareAndSet(null, flt);
                        } else {
                            afterNonNullFilter.set(flt);
                        }
                    }
                    orig.query(ctx, flt, tbl, consumer);
                });
            })) {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, pollingPgFields())), nId);
                cleanup.task(taskId);

                // 空表进入轮询时初始水位为 null -> 无 gt 运算符但保留 wm 升序排序
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(100),
                        () -> nullOffsetFilter.get() != null,
                        "偏移值为 null 时应下发无 gt 运算符但带 SortOn.ascending(wm) 的过滤条件");
                assertTrue(nullOffsetFilter.get().getOperators() == null || nullOffsetFilter.get().getOperators().isEmpty());
                assertEquals(1, nullOffsetFilter.get().getSortOnList().size());
                assertEquals("wm", nullOffsetFilter.get().getSortOnList().get(0).getKey());
                assertEquals(SortOn.ASCENDING, nullOffsetFilter.get().getSortOnList().get(0).getSort());

                // 写入首条非空水位 wm=100 后水位推进，随后下发 gt(wm, 100)
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)", 1, "first_wm", 100L);
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 1, Map.of("wm", 100L), Duration.ofSeconds(60));
                ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(100),
                        () -> afterNonNullFilter.get() != null,
                        "首条非空水位落库后，后续轮询应下发 QueryOperator.gt(wm, 100)");
                assertEquals(QueryOperator.GT, afterNonNullFilter.get().getOperators().get(0).getOperator());
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.5-09 轮询 CDC 叠加 TableNode.conditions 静态过滤（核对未调 timeTransformation 差异）")
    void eng02_5_09_pollingCdcWithStaticConditionsAndMissingTimeTransformationDefect() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("vp09_cond");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, status VARCHAR(32), score INT, wm BIGINT NOT NULL)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 1, "ACTIVE", 80, 10L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 2, "INACTIVE", 90, 11L);

            String nId = "pg-vp09-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildViewPollingTask(
                    harness.newObjectIdHex(), "it-eng025-09-polling-cond",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable,
                    "wm", null, 500);
            Stage6BSnapshotSupport.configureTableFilter(task, true, List.of(
                    Stage6BSnapshotSupport.op("status", "ACTIVE", Stage6BSnapshotSupport.EQUAL_VALUE),
                    Stage6BSnapshotSupport.op("score", 60, QueryOperator.GTE)), null, null);

            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, pollingCondPgFields())), nId);
            cleanup.task(taskId);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTable, 1L, Duration.ofSeconds(60));
            // 轮询增量插入 1 条未命中行 + 1 条命中行
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 3, "ACTIVE", 40, 20L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?, ?)", 4, "ACTIVE", 85, 21L);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 4, Map.of("score", 85), Duration.ofSeconds(60));
            assertNull(pair.targetJdbc().queryRowByPk(tgtTable, "id", 2), "全量未命中行 id=2 不应落库");
            assertNull(pair.targetJdbc().queryRowByPk(tgtTable, "id", 3), "轮询增量未命中行 id=3(score=40) 不应落库");
            assertEquals(2L, pair.targetJdbc().count(tgtTable));
            harness.stopCleanly(taskId);
        }

        // 2. 核对 isFastQuery=true 在 doPollingCDC:1724-1737 未调 timeTransformation/getConvertValue 的真实缺陷（对照全量 batchFilterRead:1965）
        DataProcessorContext ctx = mockPollingContext(ParentTaskDto.TYPE_INITIAL_SYNC_CDC, "t_fast", "wm", null, new TapNumber());
        TableNode tn = (TableNode) ctx.getNode();
        tn.setIsFilter(true);
        tn.setConditions(List.of(Stage6BSnapshotSupport.fastOp("created_at", TapTimeForm.BEFORE, TapTimeUnit.DAY, 1L)));
        tn.setCdcPollingInterval(500);
        tn.setCdcPollingBatchSize(1000);
        ctx.getTapTableMap().get("t_fast").add(new TapField("created_at", "timestamp").tapType(new TapDateTime().fraction(3)));

        AtomicReference<TapAdvanceFilter> pollingFilter = new AtomicReference<>();
        AtomicInteger calls = new AtomicInteger(0);
        ConnectorFunctions fns = new ConnectorFunctions();
        fns.supportQueryByAdvanceFilter((c, flt, tbl, consumer) -> {
            pollingFilter.set(flt);
            calls.incrementAndGet();
            consumer.accept(new FilterResults());
        });
        ConnectorNode mockCn = mock(ConnectorNode.class);
        when(mockCn.getConnectorFunctions()).thenReturn(fns);
        when(mockCn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockCn).applyClassLoaderContext(any(Runnable.class));

        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public boolean isRunning() {
                return calls.get() < 1;
            }

            @Override
            public ConnectorNode getConnectorNode() {
                return mockCn;
            }

            @Override
            public PDKMethodInvoker createPdkMethodInvoker() {
                return PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }

            @Override
            public void enqueue(TapdataEvent ev) {
            }
        };
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        SyncProgress sp = new SyncProgress();
        sp.setStreamOffsetObj(new HashMap<>());
        ReflectionTestUtils.setField(node, "syncProgress", sp);

        // 先验证全量 batchFilterRead 会正确展开为 GTE + LTE 且值为非空 DateTime，并作为同一条件逐项比对基准
        TapAdvanceFilter snapshotFilter = (TapAdvanceFilter) Stage6BSnapshotSupport.invokePrivate(node, "batchFilterRead");
        assertEquals(2, snapshotFilter.getOperators().size(), "全量 batchFilterRead 会展开 isFastQuery 为 GTE+LTE");
        QueryOperator expectedGteOp = snapshotFilter.getOperators().stream()
                .filter(o -> "created_at".equals(o.getKey()) && o.getOperator() == QueryOperator.GTE)
                .findFirst().orElse(null);
        QueryOperator expectedLteOp = snapshotFilter.getOperators().stream()
                .filter(o -> "created_at".equals(o.getKey()) && o.getOperator() == QueryOperator.LTE)
                .findFirst().orElse(null);
        assertNotNull(expectedGteOp, "全量展开基准必须包含 created_at GTE");
        assertNotNull(expectedLteOp, "全量展开基准必须包含 created_at LTE");
        DateTime expectedGteDt = assertInstanceOf(DateTime.class, expectedGteOp.getValue(), "全量基准 GTE 必须为 DateTime");
        DateTime expectedLteDt = assertInstanceOf(DateTime.class, expectedLteOp.getValue(), "全量基准 LTE 必须为 DateTime");

        Stage6BSnapshotSupport.invokePrivate(node, "doPollingCDC");
        assertNotNull(pollingFilter.get());
        // Strict XFAIL 锁住真实缺陷：doPollingCDC:1724-1737 原样透传 isFastQuery=true 的 QueryOperator（value==null），
        // 正向与同一条件的全量 batchFilterRead 展开结果逐项精确比较 GTE/LTE 时间值（替代宽窗口）
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#120/ENG-DEF-TBD-6B-05",
                "HazelcastSourcePdkDataNode#doPollingCDC:1724-1737 未调用 timeTransformation/getConvertValue，导致 isFastQuery=true 静态条件在轮询增量阶段未展开且 value 为 null",
                "created_at 的 isFastQuery 必须展开为 GTE 与 LTE 两个有效时间边界",
                () -> {
                    List<QueryOperator> createdOps = pollingFilter.get().getOperators().stream()
                            .filter(o -> "created_at".equals(o.getKey()))
                            .toList();
                    assertEquals(2, createdOps.size(),
                            "created_at 的 isFastQuery 必须展开为 GTE 与 LTE 两个有效时间边界，实际 ops=" + createdOps);
                    QueryOperator gteOp = createdOps.stream().filter(o -> o.getOperator() == QueryOperator.GTE).findFirst().orElse(null);
                    QueryOperator lteOp = createdOps.stream().filter(o -> o.getOperator() == QueryOperator.LTE).findFirst().orElse(null);
                    assertNotNull(gteOp, "必须包含 created_at GTE 操作符");
                    assertNotNull(lteOp, "必须包含 created_at LTE 操作符");
                    DateTime gteDt = assertInstanceOf(DateTime.class, gteOp.getValue(), "GTE 边界必须转换为 DateTime");
                    DateTime lteDt = assertInstanceOf(DateTime.class, lteOp.getValue(), "LTE 边界必须转换为 DateTime");
                    assertEquals(expectedGteDt.toInstant(), gteDt.toInstant(),
                            "轮询展开的 BEFORE 1 DAY GTE 边界必须与全量 batchFilterRead 展开基准逐项精确一致");
                    assertEquals(expectedLteDt.toInstant(), lteDt.toInstant(),
                            "轮询展开的 BEFORE 1 DAY LTE 边界必须与全量 batchFilterRead 展开基准逐项精确一致");
                });
    }

    @Test
    @DisplayName("ENG-02.5-10 轮询批处理中故障注入 wrapTapdataEvent 返回 null 提前 return 退出本批与下轮补拉控制流验证")
    void eng02_5_10_wrapTapdataEventReturnsNullPrematurelyReturnsAndDropsRestOfBatchDefect() {
        // 说明：生产路径上正常 TapInsertRecordEvent 经 wrapTapdataEvent 不会返回 null（故不列为生产缺陷 XFAIL），
        // 本用例独立验证故障注入下 doPollingCDC:1777-1781 的控制流行为：第 1 轮首行返回 null 后本批提前 return（仅推进水位至 10L、本批 0 入队），
        // 第 2 轮轮询以 wm > 10L 继续查询后，id=2(wm=11L) 与 id=3(wm=12L) 正常入队并将水位推进至 12L。
        DataProcessorContext ctx = mockPollingContext(ParentTaskDto.TYPE_INITIAL_SYNC_CDC, "t_drop", "wm", null, new TapNumber());
        TableNode tn = (TableNode) ctx.getNode();
        tn.setCdcPollingInterval(500);
        tn.setCdcPollingBatchSize(1000);

        AtomicInteger loops = new AtomicInteger(0);
        List<Long> observedRound2GtValues = new CopyOnWriteArrayList<>();
        ConnectorFunctions fns = new ConnectorFunctions();
        fns.supportQueryByAdvanceFilter((c, flt, tbl, consumer) -> {
            int round = loops.incrementAndGet();
            FilterResults fr = new FilterResults();
            if (round == 1) {
                fr.add(new LinkedHashMap<>(Map.of("id", 1, "wm", 10L)));
                fr.add(new LinkedHashMap<>(Map.of("id", 2, "wm", 11L)));
                fr.add(new LinkedHashMap<>(Map.of("id", 3, "wm", 12L)));
            } else if (round == 2) {
                if (flt.getOperators() != null) {
                    for (QueryOperator op : flt.getOperators()) {
                        if ("wm".equals(op.getKey()) && op.getOperator() == QueryOperator.GT && op.getValue() instanceof Number n) {
                            observedRound2GtValues.add(n.longValue());
                        }
                    }
                }
                fr.add(new LinkedHashMap<>(Map.of("id", 2, "wm", 11L)));
                fr.add(new LinkedHashMap<>(Map.of("id", 3, "wm", 12L)));
            }
            consumer.accept(fr);
        });
        ConnectorNode mockCn = mock(ConnectorNode.class);
        when(mockCn.getConnectorFunctions()).thenReturn(fns);
        when(mockCn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        when(mockCn.getCodecsFilterManager()).thenReturn(TapCodecsFilterManager.create(io.tapdata.entity.codec.TapCodecsRegistry.create()));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(mockCn).applyClassLoaderContext(any(Runnable.class));

        List<TapdataEvent> enqueued = new CopyOnWriteArrayList<>();
        AtomicInteger enqueuedAfterRound1 = new AtomicInteger(-1);
        AtomicReference<Object> wmAfterRound1 = new AtomicReference<>();
        AtomicInteger wrapCalls = new AtomicInteger(0);
        SyncProgress sp = new SyncProgress();
        sp.setStreamOffsetObj(new HashMap<>());

        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public boolean isRunning() {
                if (loops.get() == 1 && enqueuedAfterRound1.get() < 0) {
                    enqueuedAfterRound1.set(enqueued.size());
                    @SuppressWarnings("unchecked")
                    Map<String, Object> tblOff = (Map<String, Object>) ((Map<?, ?>) sp.getStreamOffsetObj()).get("t_drop");
                    wmAfterRound1.set(tblOff == null ? null : tblOff.get("wm"));
                }
                return loops.get() < 2;
            }

            @Override
            public ConnectorNode getConnectorNode() {
                return mockCn;
            }

            @Override
            public PDKMethodInvoker createPdkMethodInvoker() {
                return PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L);
            }

            @Override
            protected java.util.Set<String> toTapValue(Map<String, Object> data, String tableName, TapCodecsFilterManager manager) {
                return Collections.emptySet();
            }

            @Override
            protected void fromTapValue(Map<String, Object> data, TapCodecsFilterManager manager, String targetTableName) {
            }

            @Override
            protected TapdataEvent wrapTapdataEvent(TapEvent tapEvent, SyncStage syncStage, Object offsetObj, boolean isLast) {
                if (wrapCalls.incrementAndGet() == 1) {
                    return null; // 故障注入：仅第 1 轮首行返回 null
                }
                TapdataEvent te = new TapdataEvent();
                te.setTapEvent(tapEvent);
                return te;
            }

            @Override
            public void enqueue(TapdataEvent ev) {
                enqueued.add(ev);
            }
        };
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "conditionFields", List.of("wm"));
        ReflectionTestUtils.setField(node, "syncProgress", sp);

        Stage6BSnapshotSupport.invokePrivate(node, "doPollingCDC");

        // 1. 第 1 轮控制流：首行故障返回 null 触发提前 return，本批 0 入队且内存水位仅前移至 10L
        assertEquals(0, enqueuedAfterRound1.get(), "第 1 轮首行返回 null 后本批提前 return 退出，入队数为 0");
        assertEquals(10L, wmAfterRound1.get(), "第 1 轮首行已将水位推进至 10L");

        // 2. 第 2 轮控制流：以 wm > 10L 续拉，id=2(11L) 与 id=3(12L) 正常入队且水位收敛至 12L
        assertEquals(List.of(10L), observedRound2GtValues, "第 2 轮轮询必须携带 wm > 10L 条件续拉");
        assertEquals(2, enqueued.size(), "第 2 轮必须将剩余 id=2, 3 两行全部正常入队");
        List<Object> enqueuedIds = enqueued.stream()
                .map(e -> ((io.tapdata.entity.event.dml.TapInsertRecordEvent) e.getTapEvent()).getAfter().get("id"))
                .toList();
        assertEquals(List.of(2, 3), enqueuedIds, "入队行必须精确为 id=2 与 id=3");
        @SuppressWarnings("unchecked")
        Map<String, Object> finalTblOff = (Map<String, Object>) ((Map<?, ?>) sp.getStreamOffsetObj()).get("t_drop");
        assertEquals(12L, finalTblOff.get("wm"), "第 2 轮完成后内存水位必须准确推进至 12L");
    }

    @Test
    @DisplayName("ENG-02.5-11 轮询源缺 QueryByAdvanceFilterFunction 时启动即抛显式异常")
    void eng02_5_11_pollingMissingQueryByAdvanceFilterThrowsExplicitException() throws Exception {
        // 1. 直接验证 doPollingCDC:1706-1709 精准异常文案
        DataProcessorContext ctx = mockPollingContext(ParentTaskDto.TYPE_CDC, "t_nofilt", "wm", "0", new TapNumber());
        TableNode tn = (TableNode) ctx.getNode();
        tn.setCdcPollingInterval(500);
        tn.setCdcPollingBatchSize(1000);
        ConnectorNode mockCn = mock(ConnectorNode.class);
        when(mockCn.getConnectorFunctions()).thenReturn(new ConnectorFunctions());
        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            public ConnectorNode getConnectorNode() {
                return mockCn;
            }
        };
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        SyncProgress sp = new SyncProgress();
        sp.setStreamOffsetObj(new HashMap<>());
        ReflectionTestUtils.setField(node, "syncProgress", sp);

        IllegalStateException wrapped = assertThrows(IllegalStateException.class,
                () -> Stage6BSnapshotSupport.invokePrivate(node, "doPollingCDC"));
        Throwable cause = wrapped.getCause() != null ? wrapped.getCause().getCause() : wrapped;
        assertInstanceOf(RuntimeException.class, cause);
        assertTrue(cause.getMessage().contains("not support query by advance filter, cannot do polling cdc"),
                "缺 QueryByAdvanceFilterFunction 必须抛出明确异常，实际=" + cause.getMessage());

        // 2. 端到端真 PG 纯增量轮询任务置空 QueryByAdvanceFilterFunction -> 立即失败收口 error
        EngineFeatureHarness.DbPair pair = newPgPair("vp11_noqf");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        String tHex = harness.newObjectIdHex();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable).task(tHex).taskRetry(tHex)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");
            String nId = "pg-vp11-noqf-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    tHex, "it-eng025-11-no-qaf",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_CDC);
            Stage6BSnapshotSupport.configurePolling(task, List.of(Stage6BSnapshotSupport.pollingField("wm", "0")), 500, 1000);
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(tHex, nId, cn ->
                    cn.getConnectorFunctions().supportQueryByAdvanceFilter(null))) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, pollingPgFields())), nId);
                harness.awaitTaskError(taskId, 60);
                String errText = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
                assertTrue(errText.contains("not support query by advance filter, cannot do polling cdc"),
                        "任务报错必须含明确异常消息，实际=" + errText);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.5-12 轮询位点类型非法抛 IllegalArgumentException 与压缩位点反序列化续跑")
    void eng02_5_12_invalidPollingOffsetTypeThrowsAndCompressedOffsetResumesAccurately() throws Exception {
        // 1. 非 Map 类型 streamOffsetObj -> doPollingCDC:1688-1691 抛 IllegalArgumentException
        DataProcessorContext ctx = mockPollingContext(ParentTaskDto.TYPE_CDC, "t_off", "wm", "0", new TapNumber());
        HazelcastSourcePdkDataNode node = new HazelcastSourcePdkDataNode(ctx) {
            @Override
            public boolean isRunning() {
                return true;
            }
        };
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        SyncProgress badSp = new SyncProgress();
        badSp.setStreamOffsetObj("not-a-map-offset");
        ReflectionTestUtils.setField(node, "syncProgress", badSp);

        IllegalStateException wrapped = assertThrows(IllegalStateException.class,
                () -> Stage6BSnapshotSupport.invokePrivate(node, "doPollingCDC"));
        Throwable cause = wrapped.getCause() != null ? wrapped.getCause().getCause() : wrapped;
        assertInstanceOf(IllegalArgumentException.class, cause);
        assertTrue(cause.getMessage().contains("Unrecognized polling cdc offset type"),
                "非 Map 位点应抛 IllegalArgumentException，实际=" + cause.getMessage());

        // 2. 空串 streamOffset -> readPollingCDCStreamOffset 初始化空 HashMap
        SyncProgress emptySp = new SyncProgress();
        ReflectionTestUtils.setField(node, "syncProgress", emptySp);
        Stage6BSnapshotSupport.invokePrivate(node, "readPollingCDCStreamOffset",
                new Class<?>[]{String.class}, "");
        assertInstanceOf(HashMap.class, emptySp.getStreamOffsetObj());
        assertTrue(((Map<?, ?>) emptySp.getStreamOffsetObj()).isEmpty());

        // 3. 真 PG 端到端：预置带 _v2_tap_zip_ 压缩前缀的 pollingOffset (wm=50L) 进 MockTM syncProgress，重启精准从 >50 续拉
        EngineFeatureHarness.DbPair pair = newPgPair("vp12_zip");
        String srcTable = pair.table();
        String tgtTable = srcTable + "_tgt";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable).targetTable(tgtTable)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)", 1, "old_40", 40L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)", 2, "at_50", 50L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)", 3, "new_60", 60L);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" VALUES (?, ?, ?)", 4, "new_70", 70L);
            // 纯增量（TYPE_CDC）从压缩位点恢复不执行全量建表，须在目标 PG 预建表
            pair.targetJdbc().execute("CREATE TABLE \"" + tgtTable + "\" (id INT PRIMARY KEY, name VARCHAR(64), wm BIGINT NOT NULL)");

            String t12Hex = harness.newObjectIdHex();
            cleanup.task(t12Hex);
            String nId = "pg-vp12-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    t12Hex, "it-eng025-12-compressed-offset",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtTable, ParentTaskDto.TYPE_CDC);
            Stage6BSnapshotSupport.configurePolling(task, List.of(Stage6BSnapshotSupport.pollingField("wm", "0")), 500, 1000);
            Stage6BSnapshotSupport.renameSourceNode(task, nId);

            Map<String, Object> offsetPayload = new HashMap<>();
            offsetPayload.put(srcTable, new HashMap<>(Map.of("wm", 50L)));
            String compressedOffset = Stage6BSnapshotSupport.encodeCompressedOffset(offsetPayload);
            assertTrue(compressedOffset.startsWith(Stage6BSnapshotSupport.COMPRESS_V2_PREFIX));

            SyncProgress spZip = new SyncProgress();
            spZip.setSyncStage(SyncStage.CDC.name());
            spZip.setType(SyncProgress.Type.POLLING_CDC);
            spZip.setStreamOffset(compressedOffset);
            String progressKey = "[\"" + nId + "\",\"" + TaskDtoBuilder.TARGET_NODE_ID + "\"]";
            task.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", Map.of(progressKey, JSONUtil.obj2Json(spZip)))));

            TaskFixture.prepareCustom(harness.runtime(), task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(nId, List.of(TaskFixture.TableModelSpec.table(srcTable, pollingPgFields()))));
            String taskId = harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            cleanup.task(taskId);

            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTable, "id", 4, Map.of("name", "new_70"), Duration.ofSeconds(60));
            assertEquals(2L, pair.targetJdbc().count(tgtTable), "解压恢复 wm=50 后必须仅同步 wm>50 的 id=3,4 共 2 行");
            assertNull(pair.targetJdbc().queryRowByPk(tgtTable, "id", 1));
            assertNull(pair.targetJdbc().queryRowByPk(tgtTable, "id", 2));
            assertNotNull(pair.targetJdbc().queryRowByPk(tgtTable, "id", 3));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            harness.stopCleanly(taskId);
        }
    }

    private static Object invokeConvert(HazelcastSourcePdkDataNode node, TapType tapType, String value) {
        return Stage6BSnapshotSupport.invokePrivate(node, "getConvertValue",
                new Class<?>[]{TapType.class, String.class}, tapType, value);
    }

    private static void assertConvertThrows11030(HazelcastSourcePdkDataNode node, TapType tapType, String badValue) {
        IllegalStateException wrapped = assertThrows(IllegalStateException.class,
                () -> invokeConvert(node, tapType, badValue));
        Throwable cause = wrapped.getCause() != null ? wrapped.getCause().getCause() : wrapped;
        assertInstanceOf(TapCodeException.class, cause);
        assertEquals(TaskProcessorExCode_11.DATA_COVERT_FAILED, ((TapCodeException) cause).getCode(),
                "非法值 '" + badValue + "' 必须抛 11030 (DATA_COVERT_FAILED)");
        assertEquals("11030", ((TapCodeException) cause).getCode());
    }

    private static DataProcessorContext mockPollingContext(
            String taskType, String tableName, String fieldName, String defaultValue, TapType tapType) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto tDto = new TaskDto();
        tDto.setId(new ObjectId());
        tDto.setName("it-poll-probe");
        tDto.setType(taskType);

        TableNode tn = new TableNode();
        tn.setId("src-poll-probe");
        tn.setName("src-poll-probe");
        tn.setTableName(tableName);
        tn.setCdcMode("polling");
        tn.setCdcPollingFields(List.of(Stage6BSnapshotSupport.pollingField(fieldName, defaultValue)));

        TapTable tt = new TapTable(tableName);
        tt.add(new TapField(fieldName, "bigint").tapType(tapType));
        TapTableMap<String, TapTable> tm = TapTableMap.create(tn.getId());
        tm.putNew(tableName, tt, tableName);

        when(ctx.getTaskDto()).thenReturn(tDto);
        doReturn(tn).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tm);
        return ctx;
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static TaskFixture.ConnSpec clonePgSpecWithCredentials(
            TaskFixture.ConnSpec base, String user, String password, String name) {
        Map<String, Object> cfg = new LinkedHashMap<>(base.config);
        cfg.put("user", user);
        cfg.put("password", password);
        return new TaskFixture.ConnSpec()
                .id(harness.newObjectIdHex())
                .name(name)
                .databaseType(base.databaseType)
                .pdkHash(base.pdkHash)
                .pdkType(base.pdkType)
                .config(cfg);
    }

    private static List<Field> pollingPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        Field wm = TaskFixture.field("wm", "bigint", "{\"type\":8}", false, 3);
        return Arrays.asList(id, name, wm);
    }

    private static List<Field> noPkPollingPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", false, 1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        Field wm = TaskFixture.field("wm", "bigint", "{\"type\":8}", false, 3);
        return Arrays.asList(id, name, wm);
    }

    private static List<Field> multiTypePollingPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        Field wmTs = TaskFixture.field("wm_ts", "timestamp without time zone", "{\"type\":2,\"fraction\":6}", false, 3);
        Field wmInt = TaskFixture.field("wm_int", "bigint", "{\"type\":8}", false, 4);
        Field wmDbl = TaskFixture.field("wm_dbl", "double precision", "{\"type\":8}", false, 5);
        Field wmDate = TaskFixture.field("wm_date", "date", "{\"type\":5}", false, 6);
        return Arrays.asList(id, name, wmTs, wmInt, wmDbl, wmDate);
    }

    private static boolean hasGtOp(TapAdvanceFilter filter, String key, long expectedVal) {
        if (filter == null || filter.getOperators() == null) {
            return false;
        }
        return filter.getOperators().stream().anyMatch(op ->
                key.equals(op.getKey())
                        && op.getOperator() == QueryOperator.GT
                        && op.getValue() instanceof Number n
                        && n.longValue() == expectedVal);
    }

    private static List<Field> tsPollingPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        Field wmTs = TaskFixture.field("wm_ts", "timestamp without time zone", "{\"type\":2,\"fraction\":6}", false, 3);
        return Arrays.asList(id, name, wmTs);
    }

    private static List<Field> dualWmPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10}", false, 2);
        Field wm1 = TaskFixture.field("wm1", "bigint", "{\"type\":8}", false, 3);
        Field wm2 = TaskFixture.field("wm2", "bigint", "{\"type\":8}", false, 4);
        return Arrays.asList(id, name, wm1, wm2);
    }

    private static List<Field> pollingCondPgFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field status = TaskFixture.field("status", "character varying(32)", "{\"type\":10}", false, 2);
        Field score = TaskFixture.field("score", "integer", "{\"type\":8}", false, 3);
        Field wm = TaskFixture.field("wm", "bigint", "{\"type\":8}", false, 4);
        return Arrays.asList(id, status, score, wm);
    }
}
