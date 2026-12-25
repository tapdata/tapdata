package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.error.TapEventException;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.flow.engine.V2.ddl.DDLSchemaHandler;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-06.1 列级 DDL 全事件传播、属性演进、联动配置、重试幂等与混合栅栏（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-06-01}、{@code ENG-06-02}、{@code ENG-06-03}、{@code ENG-06.1-03}～{@code ENG-06.1-13}
 * 共 14 条 PostgreSQL 原子用例。每条 PG 源任务使用独立 {@code sourceNodeId} 并在 {@code finally} 内层
 * 精确清理事件触发器、物理表与复制槽。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.1 列级 DDL 全事件传播、属性演进、联动配置与混合栅栏（PostgreSQL 真库端到端）")
class DdlColumnEvolutionPostgresIT {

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
    @DisplayName("ENG-06-01 PG 源端 ADD COLUMN（含默认值）传播、目标物理列序稳定与后续 CDC 连续")
    void eng06_01_pgAddColumnWithDefaultPreservesPhysicalOrderAndStreamsCdc() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col01_add");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "alice");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "bob");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-01-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair, task, TaskFixture.defaultTableFields("postgres"), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2, Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(pair.targetJdbc(), table, List.of("id", "name"));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN extra_col VARCHAR(32) DEFAULT 'init_def'");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "extra_col", "character varying(32)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(pair.targetJdbc(), table, List.of("id", "name", "extra_col"));

            Map<String, Object> meta = pair.targetJdbc().pgColumnMeta(table, "extra_col");
            assertNotNull(meta, "目标 PG INFORMATION_SCHEMA 应查到 extra_col");
            assertTrue(String.valueOf(meta.get("column_default")).contains("init_def"),
                    "新增列默认值 init_def 应同步到目标 PG，实际=" + meta.get("column_default"));

            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, extra_col) VALUES (?, ?, ?)", 3, "charlie", "cdc_val");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 3,
                    Map.of("name", "charlie", "extra_col", "cdc_val"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "ADD COLUMN 传播与后续 CDC 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06-02 PG 源端 DROP COLUMN（含 NOT NULL 无默认值列）传播与后续 CDC 正常")
    void eng06_02_pgDropNotNullColumnWithoutDefaultAndContinueCdc() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col02_drop");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "name VARCHAR(64) NOT NULL, "
                + "strict_col VARCHAR(32) NOT NULL)");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, name, strict_col) VALUES (?, ?, ?)", 1, "alice", "must_have");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 64, 2, false),
                varcharField("strict_col", 32, 3, false));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-02-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));
            Map<String, Object> beforeMeta = pair.targetJdbc().pgColumnMeta(table, "strict_col");
            assertNotNull(beforeMeta, "初始化后目标应存在 strict_col");
            assertEquals("NO", String.valueOf(beforeMeta.get("is_nullable")));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" DROP COLUMN strict_col");
            awaitColumnAbsent(pair.targetJdbc(), table, "strict_col", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(pair.targetJdbc(), table, List.of("id", "name"));

            // 删列后插入不再提供 strict_col，目标绝不应因旧 NOT NULL 约束报错
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "bob_after_drop");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "bob_after_drop"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "DROP NOT NULL COLUMN 后继续 CDC 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06-03 PG 源端 ALTER COLUMN（扩长/改类型）与 RENAME COLUMN 传播、存量无损与后续 CDC")
    void eng06_03_pgAlterColumnTypeLengthAndRenameColumn() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col03_altr");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "name VARCHAR(32) NOT NULL, "
                + "amount INT, "
                + "old_tag VARCHAR(32))");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, name, amount, old_tag) VALUES (?, ?, ?, ?)",
                1, "alice", 100, "t1");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 32, 2, false),
                intField("amount", 3, true),
                varcharField("old_tag", 32, 4, true));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-03-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ALTER COLUMN name TYPE VARCHAR(128)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ALTER COLUMN amount TYPE BIGINT");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" RENAME COLUMN old_tag TO new_tag");

            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "name", "character varying(128)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "amount", "bigint", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "new_tag", "character varying(32)", Duration.ofSeconds(60));
            awaitColumnAbsent(pair.targetJdbc(), table, "old_tag", Duration.ofSeconds(45));

            // 存量数据无损
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1,
                    Map.of("name", "alice", "amount", 100L, "new_tag", "t1"), Duration.ofSeconds(30));

            // 后续超旧长度/超 INT 范围的 CDC 正常落库
            String longName = "name_" + "x".repeat(80);
            long bigAmount = 3_000_000_000L;
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, amount, new_tag) VALUES (?, ?, ?, ?)",
                    2, longName, bigAmount, "t2_new");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", longName, "amount", bigAmount, "new_tag", "t2_new"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "ALTER/RENAME COLUMN 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.1-03 PG ADD COLUMN 组合约束（NOT NULL + 默认值 + 列注释）传播与存量行填充")
    void eng06_1_03_pgAddColumnWithNotNullDefaultAndComment() throws Exception {
        // 1. 真 PG -> PG：ADD COLUMN NOT NULL DEFAULT，验证 is_nullable=NO、column_default 生效且存量行自动补默认值
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col103_combo");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "existing_row");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng061-03-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair, task, TaskFixture.defaultTableFields("postgres"), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            pair.sourceJdbc().execute(
                    "ALTER TABLE \"" + table + "\" ADD COLUMN status_code VARCHAR(16) NOT NULL DEFAULT 'ACTIVE'");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "status_code", "character varying(16)", Duration.ofSeconds(60));

            Map<String, Object> meta = pair.targetJdbc().pgColumnMeta(table, "status_code");
            assertNotNull(meta);
            assertEquals("NO", String.valueOf(meta.get("is_nullable")), "目标列必须为 NOT NULL (is_nullable=NO)");
            assertTrue(String.valueOf(meta.get("column_default")).contains("ACTIVE"),
                    "目标列必须带默认值 ACTIVE，实际=" + meta.get("column_default"));
            // 存量行自动填充默认值
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1,
                    Map.of("name", "existing_row", "status_code", "ACTIVE"), Duration.ofSeconds(30));

            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, status_code) VALUES (?, ?, ?)", 2, "new_row", "CLOSED");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "new_row", "status_code", "CLOSED"), Duration.ofSeconds(60));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }

        // 2. Fake-PDK 源 -> 真 PG 目标：单条 TapNewFieldEvent 同时携带 NOT NULL + 默认值 + 列注释（PG 原生 SQL 不支持 ADD COLUMN 内联 COMMENT，用结构化事件直测引擎+PG目标全链路）
        FakePdkToPgPair commentPair = newFakePdkToPgPair("col103_cmt");
        String cTable = commentPair.table();
        commentPair.source().seedBatchRow(cTable, mapOf("id", 1, "name", "seed"));

        TaskDto cTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng061-03-cmt-" + cTable,
                commentPair.sourceSpec().id, commentPair.targetSpec().id, List.of(cTable));
        TaskDtoBuilder.configureSourceDdl(cTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String cTaskId = harness.prepareAndStartCdc(
                commentPair.sourceSpec(), commentPair.targetSpec(), cTask,
                List.of(TaskFixture.TableModelSpec.table(cTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(commentPair.targetJdbc(), cTable, 1, Duration.ofSeconds(60));

            TapField comboField = new TapField("biz_note", "STRING")
                    .tapType(new TapString().bytes(32L))
                    .nullable(false)
                    .defaultValue("DEFAULT_NOTE")
                    .comment("business remark");
            commentPair.source()
                    .emitNewField(cTable, comboField)
                    .emitInsert(cTable, mapOf("id", 2, "name", "bob", "biz_note", "custom_note"));

            EngineFeatureHarness.awaitRowEquals(
                    commentPair.targetJdbc(), cTable, "id", 2,
                    Map.of("name", "bob", "biz_note", "custom_note"), Duration.ofSeconds(60));

            Map<String, Object> cMeta = commentPair.targetJdbc().pgColumnMeta(cTable, "biz_note");
            assertNotNull(cMeta);
            assertEquals("NO", String.valueOf(cMeta.get("is_nullable")), "组合约束 NOT NULL 应生效");
            assertTrue(String.valueOf(cMeta.get("column_default")).contains("DEFAULT_NOTE"),
                    "组合约束默认值应生效，实际=" + cMeta.get("column_default"));
            assertEquals("business remark", commentPair.targetJdbc().pgColumnComment(cTable, "biz_note"),
                    "组合约束列注释应通过 pg_description 旁路校验生效");
            EngineFeatureHarness.awaitRowEquals(
                    commentPair.targetJdbc(), cTable, "id", 1,
                    Map.of("biz_note", "DEFAULT_NOTE"), Duration.ofSeconds(30));
            assertTrue(harness.tm().getErrorEvents(cTaskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(cTaskId, commentPair.targetJdbc(), cTable);
        }
    }

    @Test
    @DisplayName("ENG-06.1-04 PG 单条 TapNewFieldEvent 批量新增多列及逐列探测缓存失效与后续 CDC")
    void eng06_1_04_pgBatchAddMultipleColumnsInSingleEventAndInvalidateDiscoveryCache() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col104_multi");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng061-04-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair, task, TaskFixture.defaultTableFields("postgres"), "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            // 单条 ALTER TABLE 批量新增 3 列不同类型
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" "
                    + "ADD COLUMN col_str VARCHAR(48), "
                    + "ADD COLUMN col_num INT, "
                    + "ADD COLUMN col_flag BOOLEAN");

            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "col_str", "character varying(48)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "col_num", "integer", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "col_flag", "boolean", Duration.ofSeconds(60));

            // 紧随 CDC 插入与更新全部 3 个新列（验证逐列缓存失效，无新列被 removeNotSupportFields 误剔除）
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, col_str, col_num, col_flag) VALUES (?, ?, ?, ?, ?)",
                    2, "bob", "multi_v1", 42, true);
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "bob", "col_str", "multi_v1", "col_num", 42, "col_flag", true),
                    Duration.ofSeconds(60));

            pair.sourceJdbc().executeUpdate(
                    "UPDATE \"" + table + "\" SET col_str = ?, col_num = ?, col_flag = ? WHERE id = ?",
                    "multi_v2", 99, false, 2);
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("col_str", "multi_v2", "col_num", 99, "col_flag", false),
                    Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.1-05 PG RENAME COLUMN 联动更新非主键 updateConditionFieldsMap 与后续 UPDATE/DELETE CDC")
    void eng06_1_05_pgRenameColumnUpdatesNonPkUpdateConditionFieldsMapForSubsequentUpdateDelete() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col105_updcond");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "biz_key VARCHAR(64) NOT NULL, "
                + "val VARCHAR(64))");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, biz_key, val) VALUES (?, ?, ?)", 1, "BK-001", "v1");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, biz_key, val) VALUES (?, ?, ?)", 2, "BK-002", "v2");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("biz_key", 64, 2, false),
                varcharField("val", 64, 3, true));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng061-05-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        // 目标配置非主键更新条件列 biz_key
        DatabaseNode tgtNode = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        Map<String, List<String>> condMap = new LinkedHashMap<>();
        condMap.put(table, new ArrayList<>(List.of("biz_key")));
        tgtNode.setUpdateConditionFieldMap(condMap);

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2, Duration.ofSeconds(60));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" RENAME COLUMN biz_key TO biz_code");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "biz_code", "character varying(64)", Duration.ofSeconds(60));
            awaitColumnAbsent(pair.targetJdbc(), table, "biz_key", Duration.ofSeconds(45));

            // 按新列名（存量行 id=1）执行 UPDATE 与（存量行 id=2）执行 DELETE，验证精确命中且无重复行
            pair.sourceJdbc().executeUpdate(
                    "UPDATE \"" + table + "\" SET val = ? WHERE biz_code = ?", "v1_updated", "BK-001");
            pair.sourceJdbc().executeUpdate(
                    "DELETE FROM \"" + table + "\" WHERE biz_code = ?", "BK-002");

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1,
                    Map.of("biz_code", "BK-001", "val", "v1_updated"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 2), "DELETE 必须经更新后的 biz_code 精确删除 id=2");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.1-06 PG RENAME COLUMN 联动更新 concurrentWritePartitionMap 与 LinkedHashMap 列序漂移核验")
    void eng06_1_06_pgRenameColumnUpdatesConcurrentWritePartitionMapAndChecksColumnOrder() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col106_part");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "shard_key VARCHAR(32) NOT NULL, "
                + "payload VARCHAR(64))");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, shard_key, payload) VALUES (?, ?, ?)", 1, "S1", "init");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("shard_key", 32, 2, false),
                varcharField("payload", 64, 3, true));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng061-06-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        TaskDtoBuilder.configureTargetWrite(task, null, null, null, null, 2, null);
        DatabaseNode tgtNode = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        Map<String, List<String>> partMap = new LinkedHashMap<>();
        partMap.put(table, new ArrayList<>(List.of("shard_key")));
        tgtNode.setConcurrentWritePartitionMap(partMap);

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));
            EngineRedLineAssertions.assertPhysicalColumnOrder(pair.targetJdbc(), table, List.of("id", "shard_key", "payload"));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" RENAME COLUMN shard_key TO bucket_key");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "bucket_key", "character varying(32)", Duration.ofSeconds(60));
            awaitColumnAbsent(pair.targetJdbc(), table, "shard_key", Duration.ofSeconds(45));

            // 并发 CDC 写入多行并更新同桶键，验证 concurrentWritePartitionMap 联动替换后分桶不报 15023 且数据完全一致
            for (int i = 2; i <= 7; i++) {
                pair.sourceJdbc().executeUpdate(
                        "INSERT INTO \"" + table + "\" (id, bucket_key, payload) VALUES (?, ?, ?)",
                        i, "S" + (i % 3), "p" + i);
            }
            pair.sourceJdbc().executeUpdate(
                    "UPDATE \"" + table + "\" SET payload = ? WHERE id = ?", "p2_final", 2);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 7, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("bucket_key", "S2", "payload", "p2_final"), Duration.ofSeconds(60));

            // 物理列序 vs 内存 LinkedHashMap 列序核验：PG 物理列保持原位 [id, bucket_key, payload]，而 DDLSchemaHandler remove+put 将改名列移至 LinkedHashMap 末尾
            EngineRedLineAssertions.assertPhysicalColumnOrder(pair.targetJdbc(), table, List.of("id", "bucket_key", "payload"));
            TapTable memTable = new TapTable(table);
            memTable.add(new TapField("id", "INT").primaryKeyPos(1));
            memTable.add(new TapField("shard_key", "STRING"));
            memTable.add(new TapField("payload", "STRING"));
            TapAlterFieldNameEvent renameEv = new TapAlterFieldNameEvent();
            renameEv.setTableId(table);
            renameEv.setNameChange(new ValueChange<>("shard_key", "bucket_key"));
            new DDLSchemaHandler().updateSchemaByDDLEvent(renameEv, memTable);
            assertEquals(List.of("id", "payload", "bucket_key"),
                    new ArrayList<>(memTable.getNameFieldMap().keySet()),
                    "DDLSchemaHandler:89-100 remove+put 将改名列移至内存 LinkedHashMap 末尾（PG 物理列序则保持原位）");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.1-07 PG ALTER COLUMN 非空变更 nullable / defaultValue / comment 三属性传播核验")
    void eng06_1_07_pgAlterColumnNullableDefaultValueAndCommentPropagation() throws Exception {
        // Fake-PDK 源 -> 真 PG 目标：发送携带非空 nullable（先 SET NOT NULL 再 DROP NOT NULL）+ defaultValue + comment 的 TapAlterFieldAttributesEvent
        // （注：实测外部 postgres-connector-2.12.0 源端 PostgresAlterColumnAttrsDDLWrapper 解析 PG 原生 ALTER COLUMN ... SET NOT NULL 时误将 SET 识别为 dataType="SET" 报 type "set" does not exist，
        //  属外部连接器仓缺陷；本用例直测引擎本仓 + 真 PG 目标完整传播链路与 DDLSchemaHandler 三属性演进，且注明 PostgresDDLSqlGenerator#alterColumnAttr 未下发 defaultChange）
        FakePdkToPgPair attrPair = newFakePdkToPgPair("col107_f2p");
        String aTable = attrPair.table();
        attrPair.source().seedBatchRow(aTable, mapOf("id", 1, "name", "alice"));

        TaskDto aTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng061-07-f2p-" + aTable,
                attrPair.sourceSpec().id, attrPair.targetSpec().id, List.of(aTable));
        TaskDtoBuilder.configureSourceDdl(aTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String aTaskId = harness.prepareAndStartCdc(
                attrPair.sourceSpec(), attrPair.targetSpec(), aTask,
                List.of(TaskFixture.TableModelSpec.table(aTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(attrPair.targetJdbc(), aTable, 1, Duration.ofSeconds(60));

            // 1. SET NOT NULL + 非空 defaultValue + 非空 comment
            TapAlterFieldAttributesEvent setNotNullAndComment = new TapAlterFieldAttributesEvent();
            setNotNullAndComment.setTableId(aTable);
            setNotNullAndComment.setFieldName("name");
            setNotNullAndComment.setNullableChange(new ValueChange<>(true, false));
            setNotNullAndComment.setDefaultChange(new ValueChange<>(null, "DEF_V2"));
            setNotNullAndComment.setCommentChange(new ValueChange<>(null, "updated_comment_v2"));
            setNotNullAndComment.setReferenceTime(System.currentTimeMillis());
            setNotNullAndComment.setTime(System.currentTimeMillis());

            attrPair.source()
                    .emitEvent(setNotNullAndComment)
                    .emitInsert(aTable, mapOf("id", 2, "name", "not_null_sentinel"));
            EngineFeatureHarness.awaitRowEquals(
                    attrPair.targetJdbc(), aTable, "id", 2, Map.of("name", "not_null_sentinel"), Duration.ofSeconds(60));

            Map<String, Object> tgtMeta = attrPair.targetJdbc().pgColumnMeta(aTable, "name");
            assertNotNull(tgtMeta);
            assertEquals("NO", String.valueOf(tgtMeta.get("is_nullable")), "目标 PG SET NOT NULL (is_nullable=NO) 必须生效");
            assertEquals("updated_comment_v2", attrPair.targetJdbc().pgColumnComment(aTable, "name"),
                    "目标 PG pg_description 列注释必须更新为 updated_comment_v2");

            // 2. DROP NOT NULL + 修改 comment 为新非空值，并写入 NULL 值行验证约束解除且存量行无损
            TapAlterFieldAttributesEvent dropNotNullAndComment = new TapAlterFieldAttributesEvent();
            dropNotNullAndComment.setTableId(aTable);
            dropNotNullAndComment.setFieldName("name");
            dropNotNullAndComment.setNullableChange(new ValueChange<>(false, true));
            dropNotNullAndComment.setCommentChange(new ValueChange<>("updated_comment_v2", "updated_comment_v3"));
            dropNotNullAndComment.setReferenceTime(System.currentTimeMillis());
            dropNotNullAndComment.setTime(System.currentTimeMillis());

            attrPair.source()
                    .emitEvent(dropNotNullAndComment)
                    .emitInsert(aTable, mapOf("id", 3, "name", null));
            EngineFeatureHarness.awaitRowEquals(
                    attrPair.targetJdbc(), aTable, "id", 3, Collections.singletonMap("name", null), Duration.ofSeconds(60));

            Map<String, Object> afterDropMeta = attrPair.targetJdbc().pgColumnMeta(aTable, "name");
            assertNotNull(afterDropMeta);
            assertEquals("YES", String.valueOf(afterDropMeta.get("is_nullable")), "目标 PG DROP NOT NULL (is_nullable=YES) 必须生效");
            assertEquals("updated_comment_v3", attrPair.targetJdbc().pgColumnComment(aTable, "name"),
                    "目标 PG pg_description 列注释必须更新为 updated_comment_v3");
            EngineFeatureHarness.awaitRowEquals(
                    attrPair.targetJdbc(), aTable, "id", 1, Map.of("name", "alice"), Duration.ofSeconds(30));

            // 3. 同步核验 DDLSchemaHandler 对三类非空属性（nullable / defaultValue / comment）的内存模型更新
            TapTable mem = new TapTable(aTable);
            mem.add(new TapField("name", "STRING").nullable(true));
            new DDLSchemaHandler().updateSchemaByDDLEvent(setNotNullAndComment, mem);
            TapField updated = mem.getNameFieldMap().get("name");
            assertEquals(Boolean.FALSE, updated.getNullable());
            assertEquals("DEF_V2", updated.getDefaultValue());
            assertEquals("updated_comment_v2", updated.getComment());
            assertTrue(harness.tm().getErrorEvents(aTaskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(aTaskId, attrPair.targetJdbc(), aTable);
        }
    }

    @Test
    @DisplayName("ENG-06.1-08 ALTER COLUMN 清空注释（after=\"\"）与移除默认值（after=null）边界钉死（锁定 ENG-DEF-66）")
    void eng06_1_08_clearCommentAndDropDefaultExposesDdlSchemaHandlerBug() throws Exception {
        // 1. 前置正常对照组（防假 XFAIL）：非空 comment 与 defaultValue 变更正常生效
        DDLSchemaHandler handler = new DDLSchemaHandler();
        TapTable table = new TapTable("t_clear_attr");
        table.add(new TapField("remark", "STRING").comment("init_cmt").defaultValue("init_def"));

        TapAlterFieldAttributesEvent setNonBlank = new TapAlterFieldAttributesEvent();
        setNonBlank.setTableId("t_clear_attr");
        setNonBlank.setFieldName("remark");
        setNonBlank.setCommentChange(new ValueChange<>("init_cmt", "v2_cmt"));
        setNonBlank.setDefaultChange(new ValueChange<>("init_def", "v2_def"));
        handler.updateSchemaByDDLEvent(setNonBlank, table);
        assertEquals("v2_cmt", table.getNameFieldMap().get("remark").getComment(), "对照组：非空注释更新必须生效");
        assertEquals("v2_def", table.getNameFieldMap().get("remark").getDefaultValue(), "对照组：非空默认值更新必须生效");

        // 2. 端到端真任务验证：在 TaskFixture 模型中预置 name 字段初始 comment="old_comment" 与 defaultValue="old_default"，
        //    下发清空注释(after="")与移除默认值(after=null)事件后，直接校验真任务经 HazelcastSourcePdkBaseNode#handleSchemaChange
        //    回写到 MockTM 的 MetadataInstances 更新载荷（而非脱离真任务的本地局部变量）
        FakePdkToPgPair pair = newFakePdkToPgPair("col108_clr");
        String tbl = pair.table();
        pair.source().seedBatchRow(tbl, mapOf("id", 1, "name", "seed"));

        List<Field> initFields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
        Field nameField = initFields.stream()
                .filter(f -> "name".equals(f.getFieldName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("默认模型缺少 name 字段"));
        nameField.setComment("old_comment");
        nameField.setDefaultValue("old_default");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng061-08-" + tbl,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tbl));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        List<JsonNode> capturedResults = new CopyOnWriteArrayList<>();
        harness.tm().registerCustomEndpoint("POST", "Task/transformer/resultWithHistoryV2", (m, r, q, body) -> {
            capturedResults.add(decodeResultWithHistoryV2(body));
            return "{\"code\":\"ok\",\"data\":{}}".getBytes(StandardCharsets.UTF_8);
        });
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(tbl, initFields)));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 1, Duration.ofSeconds(60));
            // 在目标 PG 上先写入既有注释与默认值
            pair.targetJdbc().execute("COMMENT ON COLUMN \"" + tbl + "\".\"name\" IS 'old_comment'");
            pair.targetJdbc().execute("ALTER TABLE \"" + tbl + "\" ALTER COLUMN \"name\" SET DEFAULT 'old_default'");
            assertEquals("old_comment", pair.targetJdbc().pgColumnComment(tbl, "name"));

            TapAlterFieldAttributesEvent clearEv = new TapAlterFieldAttributesEvent();
            clearEv.setTableId(tbl);
            clearEv.setFieldName("name");
            clearEv.setCommentChange(new ValueChange<>("old_comment", ""));
            clearEv.setDefaultChange(new ValueChange<>("old_default", null));
            clearEv.setReferenceTime(System.currentTimeMillis());
            clearEv.setTime(System.currentTimeMillis());

            pair.source().emitEvent(clearEv).emitInsert(tbl, mapOf("id", 2, "name", "after_clear"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tbl, "id", 2, Map.of("name", "after_clear"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "下发清空注释与移除默认值 DDL 后任务不应产生 errorEvents");

            // 等待真任务目标节点在 snapshot 周期回写 batchMetadataUpdateMap 至 MockTM
            ItAwait.awaitUntil(
                    Duration.ofSeconds(30), Duration.ofMillis(250),
                    () -> findUpdatedMetadataField(capturedResults, taskId, pair.sourceSpec().id, tbl, "name") != null,
                    "等待真任务经 handleSchemaChange 向 MockTM 回写 MetadataInstances 字段更新");
            JsonNode updatedNameField = findUpdatedMetadataField(
                    capturedResults, taskId, pair.sourceSpec().id, tbl, "name");
            assertNotNull(updatedNameField, "MockTM 回写的源表 MetadataInstances 必须包含 name 字段");

            String actualComment = updatedNameField.path("comment").isNull() ? null : updatedNameField.path("comment").asText(null);
            JsonNode defaultNode = updatedNameField.has("default_value")
                    ? updatedNameField.get("default_value")
                    : updatedNameField.get("defaultValue");
            String actualDefaultValue = (defaultNode == null || defaultNode.isNull()) ? null : defaultNode.asText();

            // 锁定本仓缺陷 ENG-DEF-66（DDLSchemaHandler:155-175 忽略 after="" 与 after=null 致真任务回写至 TM 的 MetadataInstances 残留旧值）
            // 双子项谓词同时钉死“清空注释”与“移除默认值”，防止仅修一半被吞；
            // 注：目标 PG 物理层 pg_description / column_default 残留系外部 postgres-connector 的 PostgresDDLSqlGenerator#alterColumnAttr 限制
            ItAssertions.expectKnownDefect(
                    "tapdata/tapdata-baseit#137/ENG-DEF-66",
                    "DDLSchemaHandler:155-175 changeFieldComment 判 StringUtils.isNotBlank(after)、changeFieldDefaultValue 判 null!=after，清空注释/移除默认值被忽略导致真任务回写至 TM 的 MetadataInstances 中字段残留旧值",
                    AssertionError.class,
                    err -> err.getMessage() != null
                            && err.getMessage().contains("清空注释")
                            && err.getMessage().contains("移除默认值"),
                    () -> assertAll(
                            () -> assertTrue(actualComment == null || actualComment.isEmpty(),
                                    "清空注释（after=\"\"）后回写至 TM MetadataInstances 的 name.comment 不应残留旧值，实际=" + actualComment),
                            () -> assertNull(actualDefaultValue,
                                    "移除默认值（after=null）后回写至 TM MetadataInstances 的 name.defaultValue 应为 null，实际=" + actualDefaultValue)
                    ));
        } finally {
            try {
                stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), tbl);
            } finally {
                harness.tm().clearCustomEndpoints();
            }
        }
    }

    @Test
    @DisplayName("ENG-06.1-09 ALTER COLUMN 主键位置与检查/普通约束属性变更路径（isPrimary/isConstraint/isCheck）")
    void eng06_1_09_alterColumnPrimaryConstraintAndCheckChangePath() throws Exception {
        // 1. 验证 DDLSchemaHandler:116-118, 122-153 对 primaryChange / constraintChange / checkChange 的内存更新
        DDLSchemaHandler handler = new DDLSchemaHandler();
        TapTable mem = new TapTable("t_constraint_attr");
        mem.add(new TapField("code", "STRING").primaryKeyPos(0));

        TapAlterFieldAttributesEvent ev = new TapAlterFieldAttributesEvent();
        ev.setTableId("t_constraint_attr");
        ev.setFieldName("code");
        ev.setPrimaryChange(new ValueChange<>(0, 2));
        ev.setConstraintChange(new ValueChange<>(null, "UNIQUE"));
        ev.setCheckChange(new ValueChange<>(null, "length(code) > 0"));
        handler.updateSchemaByDDLEvent(ev, mem);

        TapField updated = mem.getNameFieldMap().get("code");
        assertEquals(Integer.valueOf(2), updated.getPrimaryKeyPos(), "primaryChange 应更新 primaryKeyPos");
        assertEquals("UNIQUE", updated.getConstraint(), "constraintChange 应更新 constraint");
        assertEquals("length(code) > 0", updated.getCheck(), "checkChange 应更新 check");

        // 2. 端到端 Fake-PDK -> 真 PG 目标：验证 executeAlterFieldAttrFunction:958-962 仅覆写 dataTypeChange.after 且目标 PG 保持稳定
        FakePdkToPgPair pair = newFakePdkToPgPair("col109_pkchk");
        String table = pair.table();
        pair.source().seedBatchRow(table, mapOf("id", 1, "name", "seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng061-09-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            TapAlterFieldAttributesEvent e2eEv = new TapAlterFieldAttributesEvent();
            e2eEv.setTableId(table);
            e2eEv.setFieldName("name");
            e2eEv.setPrimaryChange(new ValueChange<>(0, 2));
            e2eEv.setConstraintChange(new ValueChange<>(null, "UNIQUE"));
            e2eEv.setCheckChange(new ValueChange<>(null, "length(name) > 0"));
            e2eEv.setReferenceTime(System.currentTimeMillis());
            e2eEv.setTime(System.currentTimeMillis());

            pair.source().emitEvent(e2eEv).emitInsert(table, mapOf("id", 2, "name", "ok_after_attr"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "ok_after_attr"), Duration.ofSeconds(60));

            // dataTypeChange 未传，目标列类型保持原样且无异常中断
            assertNull(e2eEv.getDataTypeChange(), "无 dataTypeChange 时 executeAlterFieldAttrFunction 不应伪造 dataTypeChange");
            assertEquals("character varying(65535)", pair.targetJdbc().columnTypes(table).get("name").toLowerCase(Locale.ROOT));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-06.1-10 PG 先 DROP COLUMN 后同表重建同名异类型列（INT -> VARCHAR(64)）")
    void eng06_1_10_pgDropThenReAddSameColumnNameWithDifferentType() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col110_readd");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64), flex_col INT)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name, flex_col) VALUES (?, ?, ?)", 1, "alice", 123);

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 64, 2, true),
                intField("flex_col", 3, true));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng061-10-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1, Map.of("flex_col", 123), Duration.ofSeconds(60));

            // 1. 先删 INT 列 flex_col
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" DROP COLUMN flex_col");
            awaitColumnAbsent(pair.targetJdbc(), table, "flex_col", Duration.ofSeconds(60));

            // 2. 再重建同名 VARCHAR(64) 列 flex_col
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN flex_col VARCHAR(64)");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "flex_col", "character varying(64)", Duration.ofSeconds(60));

            // 3. 写入字符串值验证缓存彻底失效、无旧 INT 类型转换报错
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, flex_col) VALUES (?, ?, ?)", 2, "bob", "str_value_ok");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "bob", "flex_col", "str_value_ok"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.1-11 PG ADD COLUMN 断点回退重放幂等性边界（重复加列显式上报 15011 ADD_NEW_FIELD_EXECUTE_FAILED）")
    void eng06_1_11_pgReplayAddColumnAfterCheckpointRewindReports15011() throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair("col111_replay");
        String table = pair.table();
        pair.source().seedBatchRow(table, mapOf("id", 1, "name", "seed"));

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng061-11-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));
            // 在目标 PG 上模拟已物理新增 dup_col，再通过 CDC 重放同一 TapNewFieldEvent（等价断点回退重放）
            pair.targetJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN dup_col VARCHAR(64)");
            assertNotNull(pair.targetJdbc().pgColumnMeta(table, "dup_col"));

            TapField dupField = new TapField("dup_col", "STRING").tapType(new TapString().bytes(64L)).nullable(true);
            pair.source().emitNewField(table, dupField);

            // 既定产品契约（TaskTargetProcessorExCode_15:127）：重复执行 ADD COLUMN 必须显式报 15011 而非静默吞错
            harness.awaitTaskError(taskId, 60);
            String errorText = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
            assertTrue(errorText.contains(TaskTargetProcessorExCode_15.ADD_NEW_FIELD_EXECUTE_FAILED),
                    "重复 ADD COLUMN 必须上报精确错误码 15011 (ADD_NEW_FIELD_EXECUTE_FAILED)，实际 errorEvents=" + errorText);
        } finally {
            try {
                harness.stopIfRunning(taskId);
            } finally {
                pair.targetJdbc().dropTableIfExists(table);
            }
        }
    }

    @Test
    @DisplayName("ENG-06.1-12 列级 DDL 目标缺表模型/缺字段错误码矩阵（15009/15010/15013）与 executeAlterFieldAttrFunction:960 未判空缺陷（ENG-DEF-67）")
    void eng06_1_12_columnDdlMissingTableOrFieldErrorCodeMatrixAndNpeGuard() {
        String existingTable = "orders_err_matrix";
        TapTable tapTable = new TapTable(existingTable);
        tapTable.add(new TapField("id", "INT").primaryKeyPos(1).nullable(false));
        tapTable.add(new TapField("name", "VARCHAR(64)").nullable(true));

        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("tgt-err-node");
        tapTableMap.putNew(existingTable, tapTable, "qn_" + existingTable);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto errTask = new TaskDto();
        errTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(errTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-err-node");
        nodeDto.setName("tgt-err-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        ConnectorNode connectorNode = mock(ConnectorNode.class);
        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        TapNodeSpecification spec = new TapNodeSpecification();
        spec.setId("postgres");
        when(connectorContext.getSpecification()).thenReturn(spec);
        when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        when(connectorNode.getConnectorFunctions()).thenReturn(new ConnectorFunctions());

        TargetNodeAccess targetNode = new TargetNodeAccess(ctx, connectorNode, mock(ObsLogger.class));

        // 1. executeNewFieldFunction 缺表模型 -> 15009
        TapNewFieldEvent missingTableAdd = new TapNewFieldEvent();
        missingTableAdd.setTableId("no_such_table");
        missingTableAdd.setNewFields(List.of(new TapField("c1", "VARCHAR(32)")));
        TapEventException ex15009 = assertThrows(TapEventException.class, () -> targetNode.callNewField(missingTableAdd));
        assertEquals(TaskTargetProcessorExCode_15.ADD_NEW_FIELD_GET_TAP_TABLE_FAILED, ex15009.getCode());

        // 2. executeNewFieldFunction 缺字段定义 -> 15010
        TapNewFieldEvent missingFieldAdd = new TapNewFieldEvent();
        missingFieldAdd.setTableId(existingTable);
        missingFieldAdd.setNewFields(List.of(new TapField("missing_col", "VARCHAR(32)")));
        TapEventException ex15010 = assertThrows(TapEventException.class, () -> targetNode.callNewField(missingFieldAdd));
        assertEquals(TaskTargetProcessorExCode_15.ADD_NEW_FIELD_IS_NULL, ex15010.getCode());

        // 3. executeAlterFieldAttrFunction 缺表模型 -> 15013
        TapAlterFieldAttributesEvent missingTableAttr = new TapAlterFieldAttributesEvent();
        missingTableAttr.setTableId("no_such_table");
        missingTableAttr.setFieldName("name");
        TapEventException ex15013 = assertThrows(TapEventException.class, () -> targetNode.callAlterFieldAttr(missingTableAttr));
        assertEquals(TaskTargetProcessorExCode_15.ALTER_FIELD_ATTR_CANNOT_GET_TAP_TABLE, ex15013.getCode());

        // 4. DDLSchemaHandler:108-110 缺字段抛 RuntimeException
        TapAlterFieldAttributesEvent missingHandlerField = new TapAlterFieldAttributesEvent();
        missingHandlerField.setTableId(existingTable);
        missingHandlerField.setFieldName("ghost_col");
        RuntimeException handlerEx = assertThrows(RuntimeException.class,
                () -> new DDLSchemaHandler().updateSchemaByDDLEvent(missingHandlerField, tapTable));
        assertTrue(handlerEx.getMessage().contains("Cannot found field: ghost_col"),
                "DDLSchemaHandler 缺字段应报明确 RuntimeException，实际=" + handlerEx.getMessage());

        // 5. 前置正常对照组（防假 XFAIL）：目标表含字段 name 时 executeAlterFieldAttrFunction 正常覆写 dataTypeChange.after 且不抛 NPE
        TapAlterFieldAttributesEvent existingFieldAttr = new TapAlterFieldAttributesEvent();
        existingFieldAttr.setTableId(existingTable);
        existingFieldAttr.setFieldName("name");
        existingFieldAttr.setDataTypeChange(new ValueChange<>("VARCHAR(32)", "VARCHAR(128)"));
        targetNode.callAlterFieldAttr(existingFieldAttr);
        assertEquals("VARCHAR(64)", existingFieldAttr.getDataTypeChange().getAfter(),
                "对照组：目标模型含该字段时应正常回填目标模型 dataType");

        // 6. 锁定本仓缺陷 ENG-DEF-67：当上游（如 JS 脚本）删除该列后，目标表模型不含 deleted_by_js 字段，
        //    源端对该列发带 dataTypeChange 的 TapAlterFieldAttributesEvent 时，line 960 裸调 nameFieldMap.get(fieldName).getDataType() 抛 NPE
        TapAlterFieldAttributesEvent missingTargetFieldAttr = new TapAlterFieldAttributesEvent();
        missingTargetFieldAttr.setTableId(existingTable);
        missingTargetFieldAttr.setFieldName("deleted_by_js");
        missingTargetFieldAttr.setDataTypeChange(new ValueChange<>("VARCHAR(32)", "VARCHAR(128)"));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#137/ENG-DEF-67",
                "HazelcastTargetPdkDataNode:956-963 executeAlterFieldAttrFunction 对 nameFieldMap.get(fieldName) 未判空直接 .getDataType() 抛出裸 NullPointerException（对比 executeNewFieldFunction:859-867 已判空抛 15010）",
                "严禁抛出裸 NullPointerException",
                () -> {
                    Throwable thrown = null;
                    try {
                        targetNode.callAlterFieldAttr(missingTargetFieldAttr);
                    } catch (Throwable t) {
                        thrown = t;
                    }
                    assertTrue(thrown == null || thrown instanceof TapEventException,
                            "目标模型缺字段时应安全跳过或抛结构化 TapEventException，严禁抛出裸 NullPointerException，实际=" + thrown);
                });
    }

    @Test
    @DisplayName("ENG-06.1-13 PG 同批混合 DML + DDL 事件切分与 TapdataCountDownLatchEvent 栅栏顺序保障")
    void eng06_1_13_pgMixedDmlAndDdlBarrierPreservesExactOrder() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("col113_mix");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "name VARCHAR(32) NOT NULL, "
                + "legacy_col VARCHAR(32))");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, name, legacy_col) VALUES (?, ?, ?)", 1, "seed", "leg_1");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 32, 2, false),
                varcharField("legacy_col", 32, 3, true));
        TaskDto task = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng061-13-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            // 源端在极短时间内连续交叉产生：旧结构多行 DML -> ADD -> ALTER -> DROP -> 新结构多行 DML
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, legacy_col) VALUES (?, ?, ?)", 2, "pre_ddl_2", "leg_2");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, legacy_col) VALUES (?, ?, ?)", 3, "pre_ddl_3", "leg_3");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN extra_v2 VARCHAR(64)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ALTER COLUMN name TYPE VARCHAR(128)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" DROP COLUMN legacy_col");
            String longName = "post_ddl_" + "z".repeat(60);
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, extra_v2) VALUES (?, ?, ?)", 4, longName, "after_v2_4");
            pair.sourceJdbc().executeUpdate(
                    "UPDATE \"" + table + "\" SET extra_v2 = ? WHERE id = ?", "backfill_2", 2);

            // 校验最终表结构 + 全量/增量逐行逐列完全收敛无错位
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 4, Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "extra_v2", "character varying(64)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "name", "character varying(128)", Duration.ofSeconds(60));
            awaitColumnAbsent(pair.targetJdbc(), table, "legacy_col", Duration.ofSeconds(45));

            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1, Map.of("name", "seed"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "pre_ddl_2", "extra_v2", "backfill_2"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 3, Map.of("name", "pre_ddl_3"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 4,
                    Map.of("name", longName, "extra_v2", "after_v2_4"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "混合 DML+DDL 栅栏顺序执行不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    private static EngineFeatureHarness.DbPair newPgDdlPair(String tablePrefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(tablePrefix);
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

    private static void stopCleanlyAndCleanupPgDdl(String taskId, EngineFeatureHarness.DbPair pair, String table) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceJdbc().dropTableIfExists(table);
            pair.targetJdbc().dropTableIfExists(table);
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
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

    private static Field pkIntField(String name, int pos) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8}", true, pos);
        f.setPrimaryKeyPosition(1);
        f.setIsNullable(false);
        return f;
    }

    private static Field intField(String name, int pos, boolean nullable) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8}", false, pos);
        f.setIsNullable(nullable);
        return f;
    }

    private static Field varcharField(String name, int len, int pos, boolean nullable) {
        Field f = TaskFixture.field(name, "character varying(" + len + ")", "{\"type\":10}", false, pos);
        f.setIsNullable(nullable);
        return f;
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private record FakePdkToPgPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
    }

    private static final class TargetNodeAccess extends HazelcastTargetPdkDataNode {
        private final ConnectorNode connectorNode;

        TargetNodeAccess(DataProcessorContext ctx, ConnectorNode connectorNode, ObsLogger obsLogger) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.obsLogger = obsLogger;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        boolean callNewField(TapNewFieldEvent ev) {
            return executeNewFieldFunction(ev);
        }

        boolean callAlterFieldAttr(TapAlterFieldAttributesEvent ev) {
            return executeAlterFieldAttrFunction(ev);
        }
    }

    private static JsonNode decodeResultWithHistoryV2(byte[] body) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        String raw = new String(body, StandardCharsets.UTF_8).trim();
        String b64 = (raw.startsWith("\"") && raw.endsWith("\"")) ? mapper.readValue(raw, String.class) : raw;
        byte[] gz = Base64.getDecoder().decode(b64);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(gz))) {
            byte[] buf = new byte[4096];
            int n;
            while ((n = gis.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
        }
        return mapper.readTree(out.toByteArray());
    }

    private static JsonNode findUpdatedMetadataField(
            List<JsonNode> results, String taskId, String sourceConnId, String tableName, String fieldName) {
        for (int i = results.size() - 1; i >= 0; i--) {
            JsonNode root = results.get(i);
            if (!taskId.equals(root.path("taskId").asText())) {
                continue;
            }
            JsonNode updateMap = root.path("batchMetadataUpdateMap");
            if (!updateMap.isObject()) {
                continue;
            }
            for (JsonNode meta : updateMap) {
                String qn = meta.path("qualified_name").isTextual()
                        ? meta.path("qualified_name").asText()
                        : meta.path("qualifiedName").asText("");
                if (!tableName.equals(meta.path("name").asText())
                        && !tableName.equals(meta.path("original_name").asText())
                        && !tableName.equals(meta.path("originalName").asText())) {
                    continue;
                }
                if (sourceConnId != null && !qn.contains(sourceConnId)) {
                    continue;
                }
                for (JsonNode f : meta.path("fields")) {
                    String fn = f.has("field_name") ? f.path("field_name").asText() : f.path("fieldName").asText();
                    if (fieldName.equals(fn)) {
                        return f;
                    }
                }
            }
        }
        return null;
    }
}
