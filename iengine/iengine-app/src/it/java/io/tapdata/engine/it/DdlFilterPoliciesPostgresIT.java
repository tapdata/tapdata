package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-06.3 DDL 策略、{@code disabledEvents=null} 红线对照、逐类单项禁用、正则忽略与未知 DDL（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-06-04}、{@code ENG-06-05}、{@code ENG-06.3-10}、{@code ENG-06.3-11}、
 * {@code ENG-06.3-12}、{@code ENG-06.3-13} 共 6 条真实 PostgreSQL 集成用例。
 * 单类复用 DBForge PG 租约，每条测试独占唯一表名并在 {@code finally} 中逐项清理表、DDL 事件触发器及非活跃复制槽。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.3 DDL 3 策略、disabledEvents 红线对照、单项禁用、正则忽略与未知 DDL（PostgreSQL 真库端到端）")
class DdlFilterPoliciesPostgresIT {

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
    @DisplayName("ENG-06-04 PG disabledEvents=null 静默丢列 DDL 红线对照（对比 []）与单项禁用 new_field_event")
    void eng06_04_pgDisabledEventsNullVsEmptyAndSingleDisableAddColumn() throws Exception {
        // 1. 正例对照：SYNCHRONIZATION + disabledEvents=[] 正常传播 ADD COLUMN
        EngineFeatureHarness.DbPair allowPair = newPgDdlPair("ddl04_ok");
        String allowTable = allowPair.table();
        allowPair.sourceJdbc().execute("CREATE TABLE \"" + allowTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        allowPair.sourceJdbc().executeUpdate("INSERT INTO \"" + allowTable + "\" (id, name) VALUES (?, ?)", 1, "alice");

        TaskDto allowTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-04-pg-allow-" + allowTable,
                allowPair.sourceSpec().id, allowPair.targetSpec().id, List.of(allowTable)).build();
        TaskDtoBuilder.configureSourceDdl(allowTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String allowTaskId = harness.prepareAndStartCdc(
                allowPair, allowTask, TaskFixture.defaultTableFields("postgres"), "pg-src-" + allowTable);
        try {
            EngineFeatureHarness.awaitRowCount(allowPair.targetJdbc(), allowTable, 1, Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(allowPair.targetJdbc(), allowTable, List.of("id", "name"));

            allowPair.sourceJdbc().execute("ALTER TABLE \"" + allowTable + "\" ADD COLUMN extra_col VARCHAR(32) DEFAULT 'init_def'");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    allowPair.targetJdbc(), allowTable, "extra_col", "character varying", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(allowPair.targetJdbc(), allowTable, List.of("id", "name", "extra_col"));

            allowPair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + allowTable + "\" (id, name, extra_col) VALUES (?, ?, ?)", 2, "bob", "cdc_val");
            EngineFeatureHarness.awaitRowEquals(
                    allowPair.targetJdbc(), allowTable, "id", 2,
                    Map.of("name", "bob", "extra_col", "cdc_val"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(allowTaskId).isEmpty(),
                    "disabledEvents=[] 正常传播加列不应产生 errorEvents: " + harness.tm().getErrorEvents(allowTaskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(allowTaskId, allowPair, allowTable);
        }

        // 2. 红线 #1 负例对照：SYNCHRONIZATION + disabledEvents=null 静默丢弃 ADD COLUMN
        EngineFeatureHarness.DbPair nullPair = newPgDdlPair("ddl04_null");
        String nullTable = nullPair.table();
        nullPair.sourceJdbc().execute("CREATE TABLE \"" + nullTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        nullPair.sourceJdbc().executeUpdate("INSERT INTO \"" + nullTable + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto nullTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-04-pg-null-" + nullTable,
                nullPair.sourceSpec().id, nullPair.targetSpec().id, List.of(nullTable)).build();
        TaskDtoBuilder.configureSourceDdl(nullTask, DDLConfiguration.SYNCHRONIZATION, null);

        String nullTaskId = harness.prepareAndStartCdc(
                nullPair, nullTask, TaskFixture.defaultTableFields("postgres"), "pg-src-" + nullTable);
        try {
            EngineFeatureHarness.awaitRowCount(nullPair.targetJdbc(), nullTable, 1, Duration.ofSeconds(60));

            nullPair.sourceJdbc().execute("ALTER TABLE \"" + nullTable + "\" ADD COLUMN dropped_col VARCHAR(32) DEFAULT 'ignored'");
            nullPair.sourceJdbc().executeUpdate("INSERT INTO \"" + nullTable + "\" (id, name) VALUES (?, ?)", 2, "sentinel_null");

            EngineFeatureHarness.awaitRowEquals(
                    nullPair.targetJdbc(), nullTable, "id", 2, Map.of("name", "sentinel_null"), Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(nullPair.targetJdbc(), nullTable, "dropped_col");
            EngineRedLineAssertions.assertPhysicalColumnOrder(nullPair.targetJdbc(), nullTable, List.of("id", "name"));
        } finally {
            stopCleanlyAndCleanupPgDdl(nullTaskId, nullPair, nullTable);
        }

        // 3. 单项禁用 new_field_event：仅拦截 ADD COLUMN，放行同阶段 DROP COLUMN
        EngineFeatureHarness.DbPair singlePair = newPgDdlPair("ddl04_single");
        String singleTable = singlePair.table();
        singlePair.sourceJdbc().execute(
                "CREATE TABLE \"" + singleTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, drop_me VARCHAR(32))");
        singlePair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + singleTable + "\" (id, name, drop_me) VALUES (?, ?, ?)", 1, "init", "bye");

        List<Field> threeCols = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 64, 2),
                varcharField("drop_me", 32, 3));
        TaskDto singleTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-04-pg-single-" + singleTable,
                singlePair.sourceSpec().id, singlePair.targetSpec().id, List.of(singleTable)).build();
        TaskDtoBuilder.configureSourceDdl(singleTask, DDLConfiguration.SYNCHRONIZATION, List.of("new_field_event"));

        String singleTaskId = harness.prepareAndStartCdc(singlePair, singleTask, threeCols, "pg-src-" + singleTable);
        try {
            EngineFeatureHarness.awaitRowCount(singlePair.targetJdbc(), singleTable, 1, Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(singlePair.targetJdbc(), singleTable, List.of("id", "name", "drop_me"));

            singlePair.sourceJdbc().execute("ALTER TABLE \"" + singleTable + "\" ADD COLUMN blocked_col VARCHAR(32)");
            singlePair.sourceJdbc().execute("ALTER TABLE \"" + singleTable + "\" DROP COLUMN drop_me");
            singlePair.sourceJdbc().executeUpdate("INSERT INTO \"" + singleTable + "\" (id, name) VALUES (?, ?)", 2, "sentinel_single");

            EngineFeatureHarness.awaitRowEquals(
                    singlePair.targetJdbc(), singleTable, "id", 2, Map.of("name", "sentinel_single"), Duration.ofSeconds(60));
            awaitColumnAbsent(singlePair.targetJdbc(), singleTable, "drop_me", Duration.ofSeconds(45));
            EngineRedLineAssertions.assertColumnAbsent(singlePair.targetJdbc(), singleTable, "blocked_col");
            EngineRedLineAssertions.assertPhysicalColumnOrder(singlePair.targetJdbc(), singleTable, List.of("id", "name"));
            assertTrue(harness.tm().getErrorEvents(singleTaskId).isEmpty(),
                    "单项禁用 new_field_event 不应产生 errorEvents: " + harness.tm().getErrorEvents(singleTaskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(singleTaskId, singlePair, singleTable);
        }
    }

    @Test
    @DisplayName("ENG-06-05 PG DDLConfiguration=FILTER（忽略维持旧列同步）与 ERROR（立即转 error 报 11021）双向对照")
    void eng06_05_pgDdlConfigurationFilterVsErrorBidirectionalContrast() throws Exception {
        // 1. FILTER 策略：忽略 ADD COLUMN，维持旧列继续同步
        EngineFeatureHarness.DbPair filterPair = newPgDdlPair("ddl05_flt");
        String filterTable = filterPair.table();
        filterPair.sourceJdbc().execute("CREATE TABLE \"" + filterTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        filterPair.sourceJdbc().executeUpdate("INSERT INTO \"" + filterTable + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto filterTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-05-pg-filter-" + filterTable,
                filterPair.sourceSpec().id, filterPair.targetSpec().id, List.of(filterTable)).build();
        TaskDtoBuilder.configureSourceDdl(filterTask, DDLConfiguration.FILTER, Collections.emptyList());

        String filterTaskId = harness.prepareAndStartCdc(
                filterPair, filterTask, TaskFixture.defaultTableFields("postgres"), "pg-src-" + filterTable);
        try {
            EngineFeatureHarness.awaitRowCount(filterPair.targetJdbc(), filterTable, 1, Duration.ofSeconds(60));

            filterPair.sourceJdbc().execute("ALTER TABLE \"" + filterTable + "\" ADD COLUMN filtered_col VARCHAR(32)");
            filterPair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + filterTable + "\" (id, name) VALUES (?, ?)", 2, "after_filter_ddl");

            EngineFeatureHarness.awaitRowEquals(
                    filterPair.targetJdbc(), filterTable, "id", 2, Map.of("name", "after_filter_ddl"), Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(filterPair.targetJdbc(), filterTable, "filtered_col");
            EngineRedLineAssertions.assertPhysicalColumnOrder(filterPair.targetJdbc(), filterTable, List.of("id", "name"));
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(filterTaskId));
            assertTrue(harness.tm().getErrorEvents(filterTaskId).isEmpty(),
                    "FILTER 策略忽略 DDL 不应产生 errorEvents: " + harness.tm().getErrorEvents(filterTaskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(filterTaskId, filterPair, filterTable);
        }

        // 2. ERROR 策略：遇 ADD COLUMN 立即转 error 并上报 11021
        EngineFeatureHarness.DbPair errorPair = newPgDdlPair("ddl05_err");
        String errorTable = errorPair.table();
        errorPair.sourceJdbc().execute("CREATE TABLE \"" + errorTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        errorPair.sourceJdbc().executeUpdate("INSERT INTO \"" + errorTable + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto errorTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-05-pg-error-" + errorTable,
                errorPair.sourceSpec().id, errorPair.targetSpec().id, List.of(errorTable)).build();
        TaskDtoBuilder.configureSourceDdl(errorTask, DDLConfiguration.ERROR, Collections.emptyList());

        String errorTaskId = harness.prepareAndStartCdc(
                errorPair, errorTask, TaskFixture.defaultTableFields("postgres"), "pg-src-" + errorTable);
        try {
            EngineFeatureHarness.awaitRowCount(errorPair.targetJdbc(), errorTable, 1, Duration.ofSeconds(60));

            errorPair.sourceJdbc().execute("ALTER TABLE \"" + errorTable + "\" ADD COLUMN fatal_col VARCHAR(32)");
            harness.awaitTaskError(errorTaskId, 60);

            String errorText = String.valueOf(harness.awaitErrorEvents(errorTaskId, Duration.ofSeconds(15)));
            assertTrue(errorText.contains(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR),
                    "ERROR 策略遇 PG DDL 必须上报错误码 11021，实际 errorEvents=" + errorText);
            assertTrue(errorText.contains("DDLFilter.test"),
                    "ERROR 策略 11021 必须源自 DDLFilter.test，实际 errorEvents=" + errorText);
            EngineRedLineAssertions.assertColumnAbsent(errorPair.targetJdbc(), errorTable, "fatal_col");
        } finally {
            stopIfRunningAndCleanupPgDdl(errorTaskId, errorPair, errorTable);
        }
    }

    @Test
    @DisplayName("ENG-06.3-10 PG disabledEvents 逐类单项禁用矩阵（alter_field_name / alter_field_attributes / drop_field）")
    void eng06_3_10_pgSingleDisabledEventMatrixForRenameAlterDrop() throws Exception {
        // Case A: 仅禁 alter_field_name_event -> 改名未生效，改类型与删列生效
        runThreeColumnSingleDisableMatrix("alter_field_name_event");
        // Case B: 仅禁 alter_field_attributes_event -> 改类型未生效，改名与删列生效
        runThreeColumnSingleDisableMatrix("alter_field_attributes_event");
        // Case C: 仅禁 drop_field_event -> 删列未生效，改名与改类型生效
        runThreeColumnSingleDisableMatrix("drop_field_event");
    }

    private void runThreeColumnSingleDisableMatrix(String disabledEventKey) throws Exception {
        String tag = disabledEventKey.replace("_event", "").replace("alter_field_", "af_").replace("drop_field", "df");
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl10_" + tag);
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "col_rename VARCHAR(64), "
                + "col_attr VARCHAR(32), "
                + "col_drop VARCHAR(32))");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, col_rename, col_attr, col_drop) VALUES (?, ?, ?, ?)",
                1, "r1", "a1", "d1");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("col_rename", 64, 2),
                varcharField("col_attr", 32, 3),
                varcharField("col_drop", 32, 4));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng063-10-" + tag + "-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, List.of(disabledEventKey));

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            // 连续执行 3 类列级 DDL + 仅依赖主键列的哨兵 DML 作为因果屏障
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" RENAME COLUMN col_rename TO col_renamed");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ALTER COLUMN col_attr TYPE VARCHAR(128)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" DROP COLUMN col_drop");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id) VALUES (?)", 2);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2, Duration.ofSeconds(60));
            assertNotNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "哨兵行 id=2 必须落库作为因果屏障");

            boolean disableRename = "alter_field_name_event".equals(disabledEventKey);
            boolean disableAttr = "alter_field_attributes_event".equals(disabledEventKey);
            boolean disableDrop = "drop_field_event".equals(disabledEventKey);

            if (!disableRename) {
                EngineRedLineAssertions.assertDdlColumnApplied(
                        pair.targetJdbc(), table, "col_renamed", "character varying", Duration.ofSeconds(45));
                awaitColumnAbsent(pair.targetJdbc(), table, "col_rename", Duration.ofSeconds(30));
            }
            if (!disableAttr) {
                EngineRedLineAssertions.assertDdlColumnApplied(
                        pair.targetJdbc(), table, "col_attr", "character varying(128)", Duration.ofSeconds(45));
            }
            if (!disableDrop) {
                awaitColumnAbsent(pair.targetJdbc(), table, "col_drop", Duration.ofSeconds(45));
            }

            // 校验被禁用项确未在目标 PG INFORMATION_SCHEMA.COLUMNS 生效
            Map<String, String> targetTypes = pair.targetJdbc().columnTypes(table);
            if (disableRename) {
                assertTrue(targetTypes.containsKey("col_rename"),
                        "禁用 alter_field_name_event 后原列 col_rename 应保留，实际=" + targetTypes);
                assertFalse(targetTypes.containsKey("col_renamed"),
                        "禁用 alter_field_name_event 后 col_renamed 严禁出现，实际=" + targetTypes);
            }
            if (disableAttr) {
                String attrType = targetTypes.get("col_attr");
                assertNotNull(attrType, "col_attr 应存在");
                assertTrue(attrType.toLowerCase(Locale.ROOT).contains("32"),
                        "禁用 alter_field_attributes_event 后 col_attr 应维持 varchar(32)，实际=" + attrType);
            }
            if (disableDrop) {
                assertTrue(targetTypes.containsKey("col_drop"),
                        "禁用 drop_field_event 后 col_drop 必须保留未删，实际=" + targetTypes);
            }

            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "单项禁用 " + disabledEventKey + " 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.3-11 PG disabledEvents 单项禁用 create_index_event / clear_table_event / create_table_event（非动态表）")
    void eng06_3_11_pgSingleDisabledEventMatrixForCreateIndexClearTableCreateTable() throws Exception {
        // 1. create_index_event 双向实证（对照组放行真 PG 建索引 vs 单项禁用未建索引）
        runCreateIndexControlAndDisable(false);
        runCreateIndexControlAndDisable(true);

        // 2. clear_table_event 双向实证（对照组放行真 PG TRUNCATE 清空 vs 单项禁用种子行存活）
        runClearTableControlAndDisable(false);
        runClearTableControlAndDisable(true);

        // 3. create_table_event（非动态表）双向实证：放行对照（disabledEvents=[] 真实建表）vs 单项禁用（锁 ENG-DEF-62）
        runCreateTableNonDynamicControlAndDisable(false);
        runCreateTableNonDynamicControlAndDisable(true);
    }

    private void runCreateIndexControlAndDisable(boolean disableIndex) throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair(disableIndex ? "ddl11_idx_off" : "ddl11_idx_on");
        String table = pair.table();
        String indexName = "idx_" + table + "_name";
        pair.source().seedBatchRow(table, row(1, "seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-11-idx-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION,
                disableIndex ? List.of("create_index_event") : Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            TapCreateIndexEvent idxEv = new TapCreateIndexEvent();
            idxEv.setTableId(table);
            TapIndex tapIndex = new TapIndex().name(indexName).unique(false).primary(false)
                    .indexField(new TapIndexField().name("name").fieldAsc(true));
            idxEv.setIndexList(new ArrayList<>(List.of(tapIndex)));
            long now = System.currentTimeMillis();
            idxEv.setReferenceTime(now);
            idxEv.setTime(now);

            pair.source().emitEvent(idxEv).emitInsert(table, row(2, "sentinel_idx"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "sentinel_idx"), Duration.ofSeconds(60));

            if (disableIndex) {
                List<String> indexes = pair.targetJdbc().indexNames(table);
                assertFalse(containsIgnoreCase(indexes, indexName),
                        "禁用 create_index_event 后目标 PG pg_indexes 不应存在索引 " + indexName + "，实际=" + indexes);
            } else {
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                    try {
                        return containsIgnoreCase(pair.targetJdbc().indexNames(table), indexName);
                    } catch (SQLException e) {
                        return false;
                    }
                }, "放行对照（disabledEvents=[]）下目标 PG pg_indexes 必须真实创建索引 " + indexName);
            }
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "create_index_event 测试不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    private void runClearTableControlAndDisable(boolean disableClear) throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair(disableClear ? "ddl11_clr_off" : "ddl11_clr_on");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "before_truncate"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-11-clr-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION,
                disableClear ? List.of("clear_table_event") : Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            pair.source().emitClearTable(table).emitInsert(table, row(2, "after_truncate_sentinel"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "after_truncate_sentinel"), Duration.ofSeconds(60));

            if (disableClear) {
                EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), table, "id", 1);
                assertEquals(2L, pair.targetJdbc().count(table),
                        "禁用 clear_table_event 后原有行 id=1 必须保留，总行数应为 2");
            } else {
                assertNull(pair.targetJdbc().queryRowByPk(table, "id", 1),
                        "放行对照（disabledEvents=[]）下原有行 id=1 必须已被物理 TRUNCATE 清除");
                assertEquals(1L, pair.targetJdbc().count(table),
                        "放行对照下 TRUNCATE 后应仅剩哨兵行 id=2");
            }
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "clear_table_event 测试不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    private void runCreateTableNonDynamicControlAndDisable(boolean disableCreateTable) throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair(disableCreateTable ? "ddl11_crt_off" : "ddl11_crt_on");
        String table = pair.table();
        String newTable = harness.uniqueTable(disableCreateTable ? "ddl11_newtbl_off" : "ddl11_newtbl_on");
        harness.onClose(() -> pair.targetJdbc().dropTableIfExists(newTable));
        pair.source().seedBatchRow(table, row(1, "seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-11-crt-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        // 明确非动态表模式：放行对照 disabledEvents=[] vs 单项禁用 create_table_event
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION,
                disableCreateTable ? List.of("create_table_event") : Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            TapTable extraTapTable = new TapTable(newTable);
            TapField id = new TapField("id", "INT")
                    .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                            .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                    .primaryKeyPos(1).nullable(false);
            id.setPrimaryKey(true);
            TapField name = new TapField("name", "STRING").tapType(new TapString().bytes(64L)).nullable(true);
            extraTapTable.add(id);
            extraTapTable.add(name);

            pair.source().emitCreateTable(extraTapTable).emitInsert(table, row(2, "sentinel_create_tbl"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "sentinel_create_tbl"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "create_table_event 测试链路不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));

            if (!disableCreateTable) {
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                    try {
                        return pair.targetJdbc().tableExists(newTable);
                    } catch (SQLException e) {
                        return false;
                    }
                }, "放行对照（disabledEvents=[]）下目标 PG 必须真实创建物理表 " + newTable);
            } else {
                boolean leakedNewTable = pair.targetJdbc().tableExists(newTable);
                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#139/ENG-DEF-62",
                        "HazelcastSourcePdkBaseNode:684-687 checkDDLFilterPredicate 非动态表恒返 true 致 DDLFilter:76-79 绕过 disabledEvents=[create_table_event] 在目标 PG 物理建表",
                        "create_table_event",
                        () -> assertFalse(leakedNewTable,
                                "非动态表且禁用 create_table_event 时目标 PG 严禁创建物理表 " + newTable));
            }
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table, newTable);
        }
    }

    @Test
    @DisplayName("ENG-06.3-12 PG DDLConfiguration=ERROR + ignoreDDLRules 端到端命中忽略与未命中转 error 报 11021")
    void eng06_3_12_pgDdlErrorWithIgnoreDdlRulesMatchIgnoreAndMismatchStop() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl12_regex");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng063-12-pg-regex-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.ERROR, Collections.emptyList(), "ADD COLUMN .*_tmp");

        String taskId = harness.prepareAndStartCdc(
                pair, task, TaskFixture.defaultTableFields("postgres"), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            // 1. 命中 ignoreDDLRules：加 _tmp 列被忽略，任务维持 running 且哨兵 DML 落库
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN note_tmp VARCHAR(32)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "after_ignored_tmp");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "after_ignored_tmp"), Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), table, "note_tmp");
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "命中 ignoreDDLRules 忽略的临时列 DDL 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));

            // 2. 未命中 ignoreDDLRules：加业务列立即转 error 并上报 11021
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN biz_col VARCHAR(32)");
            harness.awaitTaskError(taskId, 60);

            String errorText = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
            assertTrue(errorText.contains(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR),
                    "未命中 ignoreDDLRules 时必须上报精确错误码 11021，实际 errorEvents=" + errorText);
            assertTrue(errorText.contains("DDLFilter.test"),
                    "未命中 ignoreDDLRules 的 11021 必须源自 DDLFilter.test，实际 errorEvents=" + errorText);
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), table, "biz_col");
        } finally {
            stopIfRunningAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.3-13 PG SYNCHRONIZATION vs FILTER 遇真实 TapDDLUnknownEvent 端到端对照（11022 含原 SQL vs 过滤继续）")
    void eng06_3_13_pgUnknownDdlEventSynchronization11022VsFilterContinue() throws Exception {
        // 1. SYNCHRONIZATION：PG 合法 GENERATED ALWAYS AS (...) STORED 语句触发 JSQLParser 异常 -> 真实 TapDDLUnknownEvent -> 报 11022 含原 SQL
        EngineFeatureHarness.DbPair syncPair = newPgDdlPair("ddl13_sync");
        String syncTable = syncPair.table();
        syncPair.sourceJdbc().execute("CREATE TABLE \"" + syncTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        syncPair.sourceJdbc().executeUpdate("INSERT INTO \"" + syncTable + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto syncTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng063-13-pg-unk-sync-" + syncTable,
                syncPair.sourceSpec().id, syncPair.targetSpec().id, List.of(syncTable)).build();
        TaskDtoBuilder.configureSourceDdl(syncTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String syncTaskId = harness.prepareAndStartCdc(
                syncPair, syncTask, TaskFixture.defaultTableFields("postgres"), "pg-src-" + syncTable);
        try {
            EngineFeatureHarness.awaitRowCount(syncPair.targetJdbc(), syncTable, 1, Duration.ofSeconds(60));

            String unknownDdlSql = "ALTER TABLE \"" + syncTable + "\" ADD COLUMN gen_col INT GENERATED ALWAYS AS (id * 2) STORED";
            syncPair.sourceJdbc().execute(unknownDdlSql);

            harness.awaitTaskError(syncTaskId, 60);
            String errorText = String.valueOf(harness.awaitErrorEvents(syncTaskId, Duration.ofSeconds(15)));
            assertTrue(errorText.contains(TaskProcessorExCode_11.UNABLE_TO_SYNCHRONIZE_DDL_EVENT),
                    "SYNCHRONIZATION 遇真实 TapDDLUnknownEvent 必须上报错误码 11022，实际 errorEvents=" + errorText);
            assertTrue(errorText.contains("GENERATED ALWAYS AS"),
                    "11022 异常消息必须包含原 DDL SQL 关键字 GENERATED ALWAYS AS，实际 errorEvents=" + errorText);
            assertTrue(errorText.contains("gen_col"),
                    "11022 异常消息必须包含原 DDL 列名 gen_col，实际 errorEvents=" + errorText);
        } finally {
            stopIfRunningAndCleanupPgDdl(syncTaskId, syncPair, syncTable);
        }

        // 2. FILTER：同条真实 PG TapDDLUnknownEvent 被过滤忽略，后续哨兵 DML 持续落库
        EngineFeatureHarness.DbPair filterPair = newPgDdlPair("ddl13_flt");
        String filterTable = filterPair.table();
        filterPair.sourceJdbc().execute("CREATE TABLE \"" + filterTable + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        filterPair.sourceJdbc().executeUpdate("INSERT INTO \"" + filterTable + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto filterTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng063-13-pg-unk-flt-" + filterTable,
                filterPair.sourceSpec().id, filterPair.targetSpec().id, List.of(filterTable)).build();
        TaskDtoBuilder.configureSourceDdl(filterTask, DDLConfiguration.FILTER, Collections.emptyList());

        String filterTaskId = harness.prepareAndStartCdc(
                filterPair, filterTask, TaskFixture.defaultTableFields("postgres"), "pg-src-" + filterTable);
        try {
            EngineFeatureHarness.awaitRowCount(filterPair.targetJdbc(), filterTable, 1, Duration.ofSeconds(60));

            filterPair.sourceJdbc().execute(
                    "ALTER TABLE \"" + filterTable + "\" ADD COLUMN gen_col INT GENERATED ALWAYS AS (id * 2) STORED");
            filterPair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + filterTable + "\" (id, name) VALUES (?, ?)", 2, "after_unknown_ddl");

            EngineFeatureHarness.awaitRowEquals(
                    filterPair.targetJdbc(), filterTable, "id", 2, Map.of("name", "after_unknown_ddl"), Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(filterPair.targetJdbc(), filterTable, "gen_col");
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(filterTaskId));
            assertTrue(harness.tm().getErrorEvents(filterTaskId).isEmpty(),
                    "FILTER 策略过滤 TapDDLUnknownEvent 不应产生 errorEvents: " + harness.tm().getErrorEvents(filterTaskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(filterTaskId, filterPair, filterTable);
        }
    }

    private static void stopCleanlyAndCleanupPgDdl(
            String taskId, EngineFeatureHarness.DbPair pair, String table) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            cleanupPgDdlPair(taskId, pair, table);
        }
    }

    private static void stopIfRunningAndCleanupPgDdl(
            String taskId, EngineFeatureHarness.DbPair pair, String table) {
        try {
            stopIfStillRunning(taskId);
        } finally {
            cleanupPgDdlPair(taskId, pair, table);
        }
    }

    private static void stopCleanlyAndDropTargetTables(
            String taskId, DirectDbVerifiers.DirectJdbcVerifier targetJdbc, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            for (String t : tables) {
                targetJdbc.dropTableIfExists(t);
            }
        }
    }

    private static void stopIfStillRunning(String taskId) {
        String status = harness.runtime().getTaskStatus(taskId);
        if (!TaskDto.STATUS_ERROR.equals(status)
                && !"runError".equals(status)
                && !TaskDto.STATUS_STOP.equals(status)
                && !"stopped".equals(status)
                && !TaskDto.STATUS_COMPLETE.equals(status)) {
            harness.runtime().requestStopTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 30, TaskDto.STATUS_STOP, "stopped", TaskDto.STATUS_ERROR, "runError");
        }
    }

    private static EngineFeatureHarness.DbPair newPgDdlPair(String tablePrefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(tablePrefix);
        // 清理上轮可能残留的触发器后再由本任务建表与 CDC 启动幂等重建，避免建表本身写入脏审计行
        pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        pair.sourceSpec().config.put("ddlTriggerEnable", true);
        pair.sourceSpec().config.put("ddlTriggerSchema", "public");
        return pair;
    }

    private static FakePdkToPgPair newFakePdkToPgPair(String tablePrefix) {
        RealConnectorGate.require("postgresql");
        String table = harness.uniqueTable(tablePrefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + tablePrefix).withDefaultTable(table);
        harness.onClose(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), srcEp.hubKey())
                .name("fake-src-" + table);

        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String schema = (tgt.schema() != null && !tgt.schema().isBlank()) ? tgt.schema() : "public";
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                harness.newObjectIdHex(), tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database(), schema)
                .name("pg-tgt-" + table);
        String jdbcUrl = "jdbc:postgresql://" + tgt.host() + ":" + tgt.port() + "/" + tgt.database();
        DirectDbVerifiers.DirectJdbcVerifier tgtJdbc = DirectDbVerifiers.jdbc(jdbcUrl, tgt.username(), tgt.password());
        harness.onClose(() -> tgtJdbc.dropTableIfExists(table));
        return new FakePdkToPgPair(table, srcSpec, tgtSpec, srcEp, tgtJdbc);
    }

    private static void cleanupPgDdlPair(String taskId, EngineFeatureHarness.DbPair pair, String table) {
        pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
        pair.sourceJdbc().dropTableIfExists(table);
        pair.targetJdbc().dropTableIfExists(table);
        EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
    }

    private static void awaitColumnAbsent(
            DirectDbVerifiers.DirectJdbcVerifier verifier, String table, String columnName, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
            try {
                for (String col : verifier.columnTypes(table).keySet()) {
                    if (col != null && col.equalsIgnoreCase(columnName)) {
                        return false;
                    }
                }
                return true;
            } catch (SQLException e) {
                return false;
            }
        }, "等待目标 PG 表 " + table + " 列 " + columnName + " 物理删除");
    }

    private static boolean containsIgnoreCase(List<String> values, String expected) {
        for (String v : values) {
            if (v != null && v.equalsIgnoreCase(expected)) {
                return true;
            }
        }
        return false;
    }

    private static Field pkIntField(String name, int pos) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8}", true, pos);
        f.setPrimaryKeyPosition(1);
        return f;
    }

    private static Field varcharField(String name, int len, int pos) {
        return TaskFixture.field(name, "character varying(" + len + ")", "{\"type\":10}", false, pos);
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private record FakePdkToPgPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
    }
}
