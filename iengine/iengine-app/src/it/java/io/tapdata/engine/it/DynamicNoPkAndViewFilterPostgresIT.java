package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeyTableSelectType;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.3 PostgreSQL 动态新增表 5 种主键过滤策略与视图过滤")
class DynamicNoPkAndViewFilterPostgresIT {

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
    @DisplayName("ENG-04.3-01 NoPrimaryKeyTableSelectType.All 动态新增 4 类键结构表全部放行同步")
    void eng04_3_01_allStrategyAllowsAllFourKeyShapes() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_all");
        String prefix = "pkall_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String tPk = prefix + "_pk";
        String tUk = prefix + "_uk";
        String tPkUk = prefix + "_pk_uk";
        String tNone = prefix + "_none";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04301-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, tPk, tUk, tPkUk, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, tPk, tUk, tPkUk, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            // 先建空表并扫表建好目标表进 CDC；有主键表预置 1 行验证全量同步，无唯一约束新表在建表后插行避免旧 LSN WAL 重放双写
            createFourKeyShapeTables(pair.sourceJdbc(), tPk, tUk, tPkUk, tNone, false);
            pair.sourceJdbc().execute("INSERT INTO \"" + tPk + "\" VALUES (1, 'pk')");
            pair.sourceJdbc().execute("INSERT INTO \"" + tPkUk + "\" VALUES (3, 'pkuk')");
            try (io.tapdata.testsupport.LogCapture logs = io.tapdata.testsupport.LogCapture.start(
                    io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode.class)) {
                Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
                for (String tbl : List.of(tPk, tUk, tPkUk, tNone)) {
                    ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                            () -> {
                                try { return pair.targetJdbc().tableExists(tbl); } catch (Exception e) { return false; }
                            }, "All 策略下目标表必须建表: " + tbl);
                }
                assertFalse(logs.contains("Ignore DDL no primary key table"),
                        "All 策略下不得记录 Ignore DDL no primary key table 日志");
            }
            pair.sourceJdbc().execute("INSERT INTO \"" + tUk + "\" VALUES (2, 'uk')");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNone + "\" VALUES (4, 'none')");

            for (String tbl : List.of(tPk, tUk, tPkUk, tNone)) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 1L, Duration.ofSeconds(60));
            }
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-02 NoPrimaryKeyTableSelectType.HasKeys 保留有主键/唯一索引表并拦截无键及仅普通索引表")
    void eng04_3_02_hasKeysKeepsPkAndUkOnly() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_has");
        String prefix = "pkhas_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String tPk = prefix + "_pk";
        String tUk = prefix + "_uk";
        String tIdx = prefix + "_idx";
        String tNone = prefix + "_none";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04302-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, tPk, tUk, tIdx, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, tPk, tUk, tIdx, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.HasKeys);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + tPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tPk + "\" VALUES (1, 'pk')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tIdx + "\" (id INT, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE INDEX \"idx_" + tIdx + "_name\" ON \"" + tIdx + "\" (name)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNone + "\" (id INT, name VARCHAR(64))");

            try (io.tapdata.testsupport.LogCapture logs = io.tapdata.testsupport.LogCapture.start(
                    io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode.class)) {
                Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
                for (String tbl : List.of(tPk, tUk)) {
                    ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                            () -> {
                                try { return pair.targetJdbc().tableExists(tbl); } catch (Exception e) { return false; }
                            }, "HasKeys 策略下目标表必须建表: " + tbl);
                }
                assertTrue(logs.contains("Ignore DDL no primary key table '" + tIdx + "'"),
                        "HasKeys 必须记录拦截普通索引表日志: " + tIdx);
                assertTrue(logs.contains("Ignore DDL no primary key table '" + tNone + "'"),
                        "HasKeys 必须记录拦截无键堆表日志: " + tNone);
                assertFalse(logs.contains("Ignore DDL no primary key table '" + tPk + "'"),
                        "HasKeys 不得拦截主键表: " + tPk);
                assertFalse(logs.contains("Ignore DDL no primary key table '" + tUk + "'"),
                        "HasKeys 不得拦截唯一索引表: " + tUk);
            }
            pair.sourceJdbc().execute("INSERT INTO \"" + tUk + "\" VALUES (2, 'uk')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tPk, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tUk, 1L, Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(tIdx), "HasKeys 必须拦截仅普通索引表");
            assertFalse(pair.targetJdbc().tableExists(tNone), "HasKeys 必须拦截无键堆表");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-03 NoPrimaryKeyTableSelectType.NoKeys 仅保留无主键无唯一索引表并拦截有键表")
    void eng04_3_03_noKeysKeepsHeapAndPlainIndexOnly() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_nok");
        String prefix = "pknok_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String tPk = prefix + "_pk";
        String tUk = prefix + "_uk";
        String tIdx = prefix + "_idx";
        String tNone = prefix + "_none";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04303-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, tPk, tUk, tIdx, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, tPk, tUk, tIdx, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.NoKeys);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + tPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tIdx + "\" (id INT, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE INDEX \"idx_" + tIdx + "_name\" ON \"" + tIdx + "\" (name)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNone + "\" (id INT, name VARCHAR(64))");

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            for (String tbl : List.of(tNone, tIdx)) {
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                        () -> {
                            try { return pair.targetJdbc().tableExists(tbl); } catch (Exception e) { return false; }
                        }, "NoKeys 策略下目标表必须建表: " + tbl);
            }
            pair.sourceJdbc().execute("INSERT INTO \"" + tIdx + "\" VALUES (1, 'idx')");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNone + "\" VALUES (2, 'none')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tNone, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tIdx, 1L, Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(tPk), "NoKeys 必须拦截有主键表");
            assertFalse(pair.targetJdbc().tableExists(tUk), "NoKeys 必须拦截有唯一索引表");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-04 NoPrimaryKeyTableSelectType.OnlyPrimaryKey 严格过滤无主键及含唯一索引表对照验证")
    void eng04_3_04_onlyPrimaryKeyFilteringOnRealPg() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_opk");
        String prefix = "pkopk_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String tOnlyPk = prefix + "_only_pk";
        String tOnlyUk = prefix + "_only_uk";
        String tNone = prefix + "_none";
        String tPkUk = prefix + "_pk_uk";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04304-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, tOnlyPk, tOnlyUk, tNone, tPkUk));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, tOnlyPk, tOnlyUk, tNone, tPkUk));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.OnlyPrimaryKey);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + tOnlyPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tOnlyPk + "\" VALUES (1, 'only_pk')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tOnlyUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNone + "\" (id INT, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tPkUk + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE)");

            boolean loggedIgnore;
            try (io.tapdata.testsupport.LogCapture logs =
                         io.tapdata.testsupport.LogCapture.start(io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode.class)) {
                Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
                // 用 tInit 探针行作为屏障，确保本次扫描事件已被下游完全消费
                pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (99, 'barrier_opk')");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), initTbl, "id", 99, Map.of("name", "barrier_opk"), Duration.ofSeconds(45));
                loggedIgnore = logs.contains("Ignore DDL no primary key table '" + tOnlyPk + "'");
            }
            assertFalse(pair.targetJdbc().tableExists(tOnlyUk), "OnlyPrimaryKey 必须拦截仅唯一索引表");
            assertFalse(pair.targetJdbc().tableExists(tNone), "OnlyPrimaryKey 必须拦截无键表");
            assertFalse(pair.targetJdbc().tableExists(tPkUk), "OnlyPrimaryKey 必须拦截主键+唯一索引表");

            boolean onlyPkExists = pair.targetJdbc().tableExists(tOnlyPk);
            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#130/ENG-DEF-TBD-7A-02",
                    "HazelcastSourcePdkBaseNode#handleNewTables:1225-1226 的 OnlyPrimaryKey 分支未排除 primary=true 的主键自身索引，PG 主键索引同时标 primary=true,unique=true，导致纯主键表也被全部误杀",
                    "ENG-DEF-TBD-7A-02 OnlyPrimaryKey 策略在 PG 上误杀了纯主键表 " + tOnlyPk,
                    () -> {
                        if (!onlyPkExists && loggedIgnore) {
                            org.junit.jupiter.api.Assertions.fail(
                                    "ENG-DEF-TBD-7A-02 OnlyPrimaryKey 策略在 PG 上误杀了纯主键表 " + tOnlyPk);
                        }
                        assertTrue(onlyPkExists, "修复后目标 PG 必须创建纯主键表 " + tOnlyPk);
                        EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tOnlyPk, 1L, Duration.ofSeconds(30));
                    });
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-05 NoPrimaryKeyTableSelectType.OnlyUniqueIndex（TAP-5911）仅保留无主键且有唯一索引表")
    void eng04_3_05_onlyUniqueIndexKeepsOnlyUkWithoutPk() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_ouk");
        String prefix = "pkouk_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String tOnlyUk = prefix + "_only_uk";
        String tPk = prefix + "_pk";
        String tPkUk = prefix + "_pk_uk";
        String tNone = prefix + "_none";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04305-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, tOnlyUk, tPk, tPkUk, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, tOnlyUk, tPk, tPkUk, tNone));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.OnlyUniqueIndex);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + tOnlyUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tPkUk + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNone + "\" (id INT, name VARCHAR(64))");

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                    () -> {
                        try { return pair.targetJdbc().tableExists(tOnlyUk); } catch (Exception e) { return false; }
                    }, "OnlyUniqueIndex 策略下目标表必须建表: " + tOnlyUk);
            pair.sourceJdbc().execute("INSERT INTO \"" + tOnlyUk + "\" VALUES (1, 'uk_init')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tOnlyUk, 1L, Duration.ofSeconds(60));
            pair.sourceJdbc().execute("INSERT INTO \"" + tOnlyUk + "\" VALUES (2, 'uk_cdc')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tOnlyUk, 2L, Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(tPk));
            assertFalse(pair.targetJdbc().tableExists(tPkUk));
            assertFalse(pair.targetJdbc().tableExists(tNone));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-06 NoPrimaryKeyTableSelectType.View 过滤 PG 逻辑视图与物化视图、放行普通表")
    void eng04_3_06_viewStrategyFiltersLogicalAndMaterializedViews() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_view");
        String prefix = "pkvw_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String normalTbl = prefix + "_normal";
        String logicView = prefix + "_v_logic";
        String matView = prefix + "_mv_mat";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04306-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, normalTbl, logicView, matView));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgViewStrict(srcUrl, srcUser, srcPwd, matView, true));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgViewStrict(srcUrl, srcUser, srcPwd, logicView, false));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, normalTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'init')");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.View);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + normalTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + normalTbl + "\" VALUES (10, 'normal_ok')");
            pair.sourceJdbc().execute("CREATE VIEW \"" + logicView + "\" AS SELECT id, name FROM \"" + initTbl + "\"");
            pair.sourceJdbc().execute("CREATE MATERIALIZED VIEW \"" + matView + "\" AS SELECT id, name FROM \"" + initTbl + "\"");

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), normalTbl, "id", 10, Map.of("name", "normal_ok"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(logicView), "View 策略必须过滤逻辑视图");
            assertFalse(pair.targetJdbc().tableExists(matView), "View 策略必须过滤物化视图");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-08 动态新表全部被主键策略过滤时早退不重启连接器且不误报 missingTableNames")
    void eng04_3_08_allFilteredOutReturnsEarlyWithoutRestartOrMissingLog() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_early");
        String prefix = "pkear_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String np1 = prefix + "_np1";
        String np2 = prefix + "_np2";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04308-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, np1, np2));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, np1, np2));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.HasKeys);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            String assocBefore = Stage7ADynTableSupport.extractAssociateId(srcNode);

            pair.sourceJdbc().execute("CREATE TABLE \"" + np1 + "\" (id INT, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + np2 + "\" (id INT, name VARCHAR(64))");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            assertEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode), "全部新表被过滤时不得重启连接器");
            assertFalse(pair.targetJdbc().tableExists(np1));
            assertFalse(pair.targetJdbc().tableExists(np2));
            String diag = Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId);
            assertFalse(diag.contains("table models no longer exist"), "不得误报 missingTableNames，实际=" + diag);

            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (9, 'still_running')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), initTbl, "id", 9, Map.of("name", "still_running"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-09 候选动态表在 schema 发现前已被源库删除（missingTableNames 容错不阻断同批有效表）")
    void eng04_3_09_missingTableBeforeDiscoverDoesNotBlockValidTable() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("pk_miss");
        String prefix = "pkmiss_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String validTbl = prefix + "_valid";
        String goneTbl = prefix + "_gone";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04309-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, validTbl, goneTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, validTbl, goneTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, initTbl, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, initTbl, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + validTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + validTbl + "\" VALUES (1, 'valid_init')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + goneTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");

            // 先触发扫描捕获 [validTbl, goneTbl] 到 tableResult，再在 discoverSchema 前 DROP goneTbl
            Stage7ADynTableSupport.triggerMonitorScanOnly(Stage7ADynTableSupport.getTableMonitor(srcNode), srcNode.getConnectorNode());
            pair.sourceJdbc().execute("DROP TABLE \"" + goneTbl + "\"");
            Stage7ADynTableSupport.triggerHandleTableMonitorResult(srcNode);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), validTbl, "id", 1, Map.of("name", "valid_init"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(goneTbl), "瞬删表不得在目标库建表");
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId).contains(goneTbl),
                    "日志应记录缺失表 " + goneTbl);
            pair.sourceJdbc().execute("INSERT INTO \"" + validTbl + "\" VALUES (2, 'valid_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), validTbl, "id", 2, Map.of("name", "valid_cdc"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private TaskDto buildDynamicTask(
            String taskId, EngineFeatureHarness.DbPair pair, String srcNodeId, String initTbl,
            String prefix, NoPrimaryKeyTableSelectType selectType) {
        TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-" + prefix,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
        TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, selectType.name());
        Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
        Stage7ADynTableSupport.stampTaskForMetrics(task);
        return task;
    }

    private void startAndWaitCdc(
            String taskId, TaskDto task, EngineFeatureHarness.DbPair pair, String srcNodeId,
            String initTbl, String srcUrl, String srcUser, String srcPwd) {
        TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
        harness.trackTask(taskId);
        harness.runtime().submitTask(task);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskId, "CDC", 120);
        Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
    }

    private static void createFourKeyShapeTables(
            DirectDbVerifiers.DirectJdbcVerifier jdbc, String tPk, String tUk, String tPkUk, String tNone, boolean seed) throws Exception {
        jdbc.execute("CREATE TABLE \"" + tPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        jdbc.execute("CREATE TABLE \"" + tUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
        jdbc.execute("CREATE TABLE \"" + tPkUk + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE)");
        jdbc.execute("CREATE TABLE \"" + tNone + "\" (id INT, name VARCHAR(64))");
        if (seed) {
            jdbc.execute("INSERT INTO \"" + tPk + "\" VALUES (1, 'pk')");
            jdbc.execute("INSERT INTO \"" + tUk + "\" VALUES (2, 'uk')");
            jdbc.execute("INSERT INTO \"" + tPkUk + "\" VALUES (3, 'pkuk')");
            jdbc.execute("INSERT INTO \"" + tNone + "\" VALUES (4, 'none')");
        }
    }
}
