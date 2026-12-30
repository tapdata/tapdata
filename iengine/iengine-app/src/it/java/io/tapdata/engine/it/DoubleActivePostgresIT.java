package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkBaseNode;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.core.api.ConnectorNode;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.6 同构 PG↔PG 双向防循环、心跳表缺失、多 schema watch 与并发边界（PostgreSQL 真库）")
class DoubleActivePostgresIT {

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
    @DisplayName("ENG-04-19 双向防循环同步：同构 PG↔PG 与手动多语句事务零死循环")
    void eng04_19_pgToPgDoubleActiveAndManualMultiStatementTxConvergeWithoutLoop() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("da_tx");
        String table = pair.table();
        String urlA = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String userA = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String pwdA = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String urlB = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String userB = Stage6DEoSupport.pgUser(pair.targetSpec());
        String pwdB = Stage6DEoSupport.pgPassword(pair.targetSpec());

        String taskA2B = harness.newObjectIdHex();
        String taskB2A = harness.newObjectIdHex();
        String srcNodeA = "da19-a-src-" + taskA2B.substring(16);
        String tgtNodeB = "da19-b-tgt-" + taskA2B.substring(16);
        String srcNodeB = "da19-b-src-" + taskB2A.substring(16);
        String tgtNodeA = "da19-a-tgt-" + taskB2A.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskA2B, urlA, userA, pwdA));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.targetJdbc(), harness.tm(), taskB2A, urlB, userB, pwdB));
        cleanup.register(() -> harness.stopIfRunning(taskA2B));
        cleanup.register(() -> harness.stopIfRunning(taskB2A));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            startDoubleActivePair(pair, table, taskA2B, taskB2A, srcNodeA, tgtNodeB, srcNodeB, tgtNodeA);

            // A 端手动多语句事务：插入 101、102 并更新 101
            try (Connection connA = DriverManager.getConnection(urlA, userA, pwdA)) {
                connA.setAutoCommit(false);
                try (PreparedStatement ins = connA.prepareStatement("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)");
                     PreparedStatement upd = connA.prepareStatement("UPDATE \"" + table + "\" SET name = ? WHERE id = ?")) {
                    ins.setInt(1, 101);
                    ins.setString(2, "tx_a_1");
                    ins.executeUpdate();
                    ins.setInt(1, 102);
                    ins.setString(2, "tx_a_2");
                    ins.executeUpdate();
                    upd.setString(1, "tx_a_1_updated");
                    upd.setInt(2, 101);
                    upd.executeUpdate();
                }
                connA.commit();
            }

            // B 端手动多语句事务：插入 201、202 并删除 202
            try (Connection connB = DriverManager.getConnection(urlB, userB, pwdB)) {
                connB.setAutoCommit(false);
                try (PreparedStatement ins = connB.prepareStatement("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)");
                     PreparedStatement del = connB.prepareStatement("DELETE FROM \"" + table + "\" WHERE id = ?")) {
                    ins.setInt(1, 201);
                    ins.setString(2, "tx_b_1");
                    ins.executeUpdate();
                    ins.setInt(1, 202);
                    ins.setString(2, "tx_b_temp");
                    ins.executeUpdate();
                    del.setInt(1, 202);
                    del.executeUpdate();
                }
                connB.commit();
            }

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 101, Map.of("name", "tx_a_1_updated"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 102, Map.of("name", "tx_a_2"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.sourceJdbc(), table, "id", 201, Map.of("name", "tx_b_1"), Duration.ofSeconds(45));

            Object markerA = queryMarker(urlA, userA, pwdA);
            Object markerB = queryMarker(urlB, userB, pwdB);
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), Duration.ofMillis(300), () -> {
                try {
                    return pair.sourceJdbc().count(table) == 3L
                            && pair.targetJdbc().count(table) == 3L
                            && String.valueOf(markerA).equals(String.valueOf(queryMarker(urlA, userA, pwdA)))
                            && String.valueOf(markerB).equals(String.valueOf(queryMarker(urlB, userB, pwdB)));
                } catch (SQLException e) {
                    return false;
                }
            }, "PG↔PG 双活手动多语句事务后双端行数与 _tap_double_active.c2 必须保持静止零回弹");

            harness.stopCleanly(taskA2B);
            harness.stopCleanly(taskB2A);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.6-01 同构 PG↔PG 双向防循环互写与 _tap_double_active 事务过滤验证")
    void eng07_6_01_pgToPgDoubleActiveTableCreationUuidUpdateAndIsolation() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("da_basic");
        String table = pair.table();
        String urlA = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String userA = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String pwdA = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String urlB = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String userB = Stage6DEoSupport.pgUser(pair.targetSpec());
        String pwdB = Stage6DEoSupport.pgPassword(pair.targetSpec());

        String taskA2B = harness.newObjectIdHex();
        String taskB2A = harness.newObjectIdHex();
        String srcNodeA = "da01-a-src-" + taskA2B.substring(16);
        String tgtNodeB = "da01-b-tgt-" + taskA2B.substring(16);
        String srcNodeB = "da01-b-src-" + taskB2A.substring(16);
        String tgtNodeA = "da01-a-tgt-" + taskB2A.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskA2B, urlA, userA, pwdA));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.targetJdbc(), harness.tm(), taskB2A, urlB, userB, pwdB));
        cleanup.register(() -> harness.stopIfRunning(taskA2B));
        cleanup.register(() -> harness.stopIfRunning(taskB2A));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            startDoubleActivePair(pair, table, taskA2B, taskB2A, srcNodeA, tgtNodeB, srcNodeB, tgtNodeA);

            // 验证双端建表时已创建 _tap_double_active(c1 int pk, c2 varchar(50)) 且预置 (1, null)
            assertTrue(pair.sourceJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
            assertTrue(pair.targetJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
            List<Map<String, Object>> initMarkerA = Stage6DEoSupport.queryPgRows(urlA, userA, pwdA, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE, "c1");
            List<Map<String, Object>> initMarkerB = Stage6DEoSupport.queryPgRows(urlB, userB, pwdB, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE, "c1");
            assertEquals(1, initMarkerA.size());
            assertEquals(1, ((Number) initMarkerA.get(0).get("c1")).intValue());
            assertEquals(null, initMarkerA.get(0).get("c2"), "首次业务写前 A 端 _tap_double_active 必须预置 (1, null)");
            assertEquals(1, initMarkerB.size());
            assertEquals(1, ((Number) initMarkerB.get(0).get("c1")).intValue());
            assertEquals(null, initMarkerB.get(0).get("c2"), "首次业务写前 B 端 _tap_double_active 必须预置 (1, null)");

            // 校验 HazelcastPdkBaseNode#generateNodeConfig 透传 doubleActive=true
            TaskDto probeDto = TaskDtoBuilder.buildDoubleActiveTask(
                    harness.newObjectIdHex(), "it-da-cfg", pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Node<?> tgt = TaskDtoBuilder.findNode(probeDto, TaskDtoBuilder.TARGET_NODE_ID);
            HazelcastPdkBaseNode pdkNode = org.mockito.Mockito.mock(HazelcastPdkBaseNode.class, org.mockito.Mockito.CALLS_REAL_METHODS);
            @SuppressWarnings("unchecked")
            Map<String, Object> nodeCfg = ReflectionTestUtils.invokeMethod(pdkNode, "generateNodeConfig", tgt, probeDto);
            assertEquals(Boolean.TRUE, nodeCfg.get("doubleActive"));

            // 双向 insert/update/delete 并验证 _tap_double_active.c2 更新为 UUID 且零回弹
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "from_a");
            pair.targetJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "from_b");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "from_a"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.sourceJdbc(), table, "id", 2, Map.of("name", "from_b"), Duration.ofSeconds(45));

            String markerAfterA = String.valueOf(queryMarker(urlB, userB, pwdB));
            String markerAfterB = String.valueOf(queryMarker(urlA, userA, pwdA));
            assertTrue(markerAfterA.matches("^[0-9a-f-]{36}$"), "B 端 _tap_double_active.c2 应为 UUID，实际=" + markerAfterA);
            assertTrue(markerAfterB.matches("^[0-9a-f-]{36}$"), "A 端 _tap_double_active.c2 应为 UUID，实际=" + markerAfterB);

            pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = 'from_a_v2' WHERE id = 1");
            pair.targetJdbc().executeUpdate("DELETE FROM \"" + table + "\" WHERE id = 2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "from_a_v2"), Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> {
                        try {
                            return pair.sourceJdbc().count(table) == 1L && pair.targetJdbc().count(table) == 1L;
                        } catch (SQLException e) {
                            return false;
                        }
                    }, "双端删除收敛至 1 行");

            String stableA = String.valueOf(queryMarker(urlA, userA, pwdA));
            String stableB = String.valueOf(queryMarker(urlB, userB, pwdB));
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), Duration.ofMillis(300), () -> {
                try {
                    return stableA.equals(String.valueOf(queryMarker(urlA, userA, pwdA)))
                            && stableB.equals(String.valueOf(queryMarker(urlB, userB, pwdB)));
                } catch (SQLException e) {
                    return false;
                }
            }, "双向稳定后 _tap_double_active.c2 不应继续被回弹刷新");

            harness.stopCleanly(taskA2B);
            harness.stopCleanly(taskB2A);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.6-02 PostgreSQL 双活纯增量跳过 createTable 导致 _tap_double_active 缺失报错边界")
    void eng07_6_02_pgDoubleActivePureCdcWithoutMarkerTableFailsExplicitly() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("da_nomarker");
        String table = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "da02-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("DROP TABLE IF EXISTS \"" + Stage6DEoSupport.DOUBLE_ACTIVE_TABLE + "\" CASCADE");
            assertFalse(pair.targetJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));

            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                    taskId, "it-eng07602-cdc-nomarker", pair.sourceSpec().id, pair.targetSpec().id, List.of(table)));
            task.setType(ParentTaskDto.TYPE_CDC);
            task.setMaxRetryTimeMinute(0L);
            Stage6DEoSupport.isolateNodes(task, srcNode, "da02-tgt-" + taskId.substring(16));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));

            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            String slotName = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), taskId, java.util.Collections.emptySet(), srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    return Stage6ALifecycleSupport.pgSlotActive(srcUrl, srcUser, srcPwd, slotName);
                } catch (SQLException e) {
                    return false;
                }
            }, "等待 PG 复制槽 " + slotName + " 激活");

            // 首次纯增量启动时引擎仍会走 Apply table structure -> createTable 自动创建 _tap_double_active；
            // 停机后删除 _tap_double_active 并以已有 syncProgress 续跑（跳过 createTable），首次写入必报 relation does not exist
            assertTrue(pair.targetJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE),
                    "首次 TYPE_CDC 触发建表初始化后应自动创建 _tap_double_active");
            harness.stopCleanly(taskId);
            pair.targetJdbc().execute("DROP TABLE \"" + Stage6DEoSupport.DOUBLE_ACTIVE_TABLE + "\" CASCADE");
            assertFalse(pair.targetJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));

            Map<String, Object> resumeDoc = Stage6DEoSupport.stampTaskDocForMetrics(
                    harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId));
            assertNotNull(resumeDoc);
            resumeDoc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, resumeDoc);
            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    return Stage6ALifecycleSupport.pgSlotActive(srcUrl, srcUser, srcPwd, slotName);
                } catch (SQLException e) {
                    return false;
                }
            }, "等待续跑 PG 复制槽 " + slotName + " 重新激活");
            assertFalse(pair.targetJdbc().tableExists(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE),
                    "带位点续跑跳过 createTable 后不得自动重建 _tap_double_active");

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "boom");
            harness.awaitTaskError(taskId, 60);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> Stage6DEoSupport.taskLogsContainAny(harness.tm(), taskId,
                            Stage6DEoSupport.DOUBLE_ACTIVE_TABLE, "does not exist"),
                    "缺失 _tap_double_active 时首次写入必须显式报 relation does not exist");
            assertEquals(0L, pair.targetJdbc().count(table));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.6-03 PostgreSQL 多 schema 双活 watch 仅覆盖 postgresConfig.getSchema() 边界核查")
    void eng07_6_03_pgMultiSchemaWatchOnlyAppendsDefaultSchema() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("da_schema");
        String nonDefaultSchema = "da_nondef_" + pair.table().substring(pair.table().length() - 8);
        String table = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "da03-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6DEoSupport.dropPgSchemaStrict(srcUrl, srcUser, srcPwd, nonDefaultSchema));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            Stage6DEoSupport.executePgSql(srcUrl, srcUser, srcPwd, "CREATE SCHEMA IF NOT EXISTS \"" + nonDefaultSchema + "\"");
            Stage6DEoSupport.executePgSql(srcUrl, srcUser, srcPwd,
                    "CREATE TABLE \"" + nonDefaultSchema + "\".\"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");

            // 通过真 PG 连接器启动任务，借用真实 PG 连接器 ClassLoader 实例验证 PostgresCdcRunner#watch(Map)
            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                    taskId, "it-eng07603-schema", pair.sourceSpec().id, pair.targetSpec().id, List.of(table)));
            Stage6DEoSupport.isolateNodes(task, srcNodeId, "da03-tgt-" + taskId.substring(16));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);

            ConnectorNode pgConnectorNode = Stage6DEoSupport.findRunningConnectorNode(
                    cn -> cn.getConnector() != null && cn.getConnector().getClass().getName().contains("PostgresConnector"));
            if (pgConnectorNode == null) {
                throw new AssertionError("未找到运行中的 PostgresConnector 实例");
            }
            ClassLoader pgCl = pgConnectorNode.getConnector().getClass().getClassLoader();
            Class<?> cfgClass = pgCl.loadClass("io.tapdata.connector.postgres.config.PostgresConfig");
            Class<?> jdbcCtxClass = pgCl.loadClass("io.tapdata.connector.postgres.PostgresJdbcContext");
            Class<?> runnerClass = pgCl.loadClass("io.tapdata.connector.postgres.cdc.PostgresCdcRunner");
            Class<?> connCtxClass = pgCl.loadClass("io.tapdata.pdk.apis.context.TapConnectorContext");

            Field jdbcField = Stage6DEoSupport.findFieldInHierarchy(pgConnectorNode.getConnector().getClass(), "postgresJdbcContext");
            Object realJdbcCtx = jdbcField.get(pgConnectorNode.getConnector());
            assertNotNull(realJdbcCtx, "运行中 PostgresConnector 必须持有 postgresJdbcContext");

            Object pgCfg = cfgClass.getDeclaredConstructor().newInstance();
            pgCfg.getClass().getMethod("setSchema", String.class).invoke(pgCfg, "public");
            pgCfg.getClass().getMethod("setDoubleActive", Boolean.class).invoke(pgCfg, Boolean.TRUE);
            pgCfg.getClass().getMethod("setHost", String.class).invoke(pgCfg, String.valueOf(pair.sourceSpec().config.get("host")));
            pgCfg.getClass().getMethod("setPort", int.class).invoke(pgCfg, ((Number) pair.sourceSpec().config.get("port")).intValue());
            pgCfg.getClass().getMethod("setDatabase", String.class).invoke(pgCfg, String.valueOf(pair.sourceSpec().config.get("database")));
            pgCfg.getClass().getMethod("setUser", String.class).invoke(pgCfg, srcUser);
            pgCfg.getClass().getMethod("setPassword", String.class).invoke(pgCfg, srcPwd);

            Constructor<?> ctor = runnerClass.getConstructor(jdbcCtxClass, connCtxClass);
            Object runner = ctor.newInstance(realJdbcCtx, pgConnectorNode.getConnectorContext());
            Field cfgField = Stage6DEoSupport.findFieldInHierarchy(runnerClass, "postgresConfig");
            cfgField.set(runner, pgCfg);

            // 正向对照：包含默认 schema "public" 时必须追加 _tap_double_active
            Method watchMapMethod = runnerClass.getMethod("watch", Map.class);
            Map<String, List<String>> defaultSchemaMap = new LinkedHashMap<>();
            defaultSchemaMap.put("public", new ArrayList<>(List.of(table)));
            watchMapMethod.invoke(runner, defaultSchemaMap);
            assertTrue(defaultSchemaMap.get("public").contains(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE),
                    "默认 schema 对照下 watch(Map) 必须追加 _tap_double_active，实际=" + defaultSchemaMap);

            Map<String, List<String>> nonDefaultMap = new LinkedHashMap<>();
            nonDefaultMap.put(nonDefaultSchema, new ArrayList<>(List.of(table)));
            watchMapMethod.invoke(runner, nonDefaultMap);

            boolean watchedDefault = nonDefaultMap.containsKey("public")
                    && nonDefaultMap.get("public").contains(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE);
            boolean watchedNonDefault = nonDefaultMap.get(nonDefaultSchema).contains(Stage6DEoSupport.DOUBLE_ACTIVE_TABLE);
            boolean watchedAny = watchedDefault || watchedNonDefault;
            boolean exactOldDefect = !watchedAny && nonDefaultMap.size() == 1
                    && nonDefaultMap.get(nonDefaultSchema).equals(List.of(table));
            assertTrue(exactOldDefect || watchedAny,
                    "非默认 schema watch(Map) 出现非预期结果: " + nonDefaultMap);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#147/ENG-DEF-TBD-6D-05",
                    "tapdata-connectors PostgresCdcRunner#watch(Map) (L161-L167) 使用 computeIfPresent(postgresConfig.getSchema(), ...) 追加 _tap_double_active，schemaTableMap 仅含非默认 schema 时未监听心跳表导致双活过滤失效",
                    "非默认 schema 场景 watch(Map) 后必须监听 _tap_double_active",
                    () -> assertTrue(watchedAny,
                            "非默认 schema 场景 watch(Map) 后必须监听 _tap_double_active，实际=" + nonDefaultMap));

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.6-04 PostgreSQL 双活单边停启补写、同行并发竞争与单标量 dropTransactionId 边界")
    void eng07_6_04_singleSideStopRestartConcurrentRowUpdateAndScalarDropTxId() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("da_conc");
        String table = pair.table();
        String urlA = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String userA = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String pwdA = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String urlB = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String userB = Stage6DEoSupport.pgUser(pair.targetSpec());
        String pwdB = Stage6DEoSupport.pgPassword(pair.targetSpec());

        String taskA2B = harness.newObjectIdHex();
        String taskB2A = harness.newObjectIdHex();
        String srcNodeA = "da04-a-src-" + taskA2B.substring(16);
        String tgtNodeB = "da04-b-tgt-" + taskA2B.substring(16);
        String srcNodeB = "da04-b-src-" + taskB2A.substring(16);
        String tgtNodeA = "da04-a-tgt-" + taskB2A.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        ExecutorService exec = Executors.newFixedThreadPool(2);
        cleanup.register(() -> {
            exec.shutdownNow();
            exec.awaitTermination(15, TimeUnit.SECONDS);
        });
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskA2B, urlA, userA, pwdA));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(pair.targetJdbc(), harness.tm(), taskB2A, urlB, userB, pwdB));
        cleanup.register(() -> harness.stopIfRunning(taskA2B));
        cleanup.register(() -> harness.stopIfRunning(taskB2A));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 1, "seed");

            startDoubleActivePair(pair, table, taskA2B, taskB2A, srcNodeA, tgtNodeB, srcNodeB, tgtNodeA);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "seed"), Duration.ofSeconds(45));

            // 1. 暂停 B→A，在 A 端并发更新同主键及新增多行
            harness.stopCleanly(taskB2A);
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<?> f1 = exec.submit(() -> {
                startLatch.await();
                for (int i = 0; i < 3; i++) {
                    pair.sourceJdbc().executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = 1", "a_t1_" + i);
                }
                return null;
            });
            Future<?> f2 = exec.submit(() -> {
                startLatch.await();
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 2, "a_concurrent_2");
                pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 3, "a_concurrent_3");
                return null;
            });
            startLatch.countDown();
            f1.get(30, TimeUnit.SECONDS);
            f2.get(30, TimeUnit.SECONDS);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 3L, Duration.ofSeconds(45));
            String finalNameA = String.valueOf(pair.sourceJdbc().queryRowByPk(table, "id", 1).get("name"));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", finalNameA), Duration.ofSeconds(45));

            // 2. 重启 B→A 补写并验证无 ping-pong 震荡放大
            Map<String, Object> docB2A = Stage6DEoSupport.stampTaskDocForMetrics(
                    harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskB2A));
            assertNotNull(docB2A);
            docB2A.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, docB2A);
            harness.trackTask(taskB2A);
            harness.runtime().awaitTaskStatus(taskB2A, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskB2A, "CDC", 90);

            pair.targetJdbc().executeUpdate("INSERT INTO \"" + table + "\" VALUES (?, ?)", 4, "b_after_resume");
            EngineFeatureHarness.awaitRowEquals(pair.sourceJdbc(), table, "id", 4, Map.of("name", "b_after_resume"), Duration.ofSeconds(45));

            String markerA = String.valueOf(queryMarker(urlA, userA, pwdA));
            String markerB = String.valueOf(queryMarker(urlB, userB, pwdB));
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), Duration.ofMillis(300), () -> {
                try {
                    return pair.sourceJdbc().count(table) == 4L
                            && pair.targetJdbc().count(table) == 4L
                            && markerA.equals(String.valueOf(queryMarker(urlA, userA, pwdA)))
                            && markerB.equals(String.valueOf(queryMarker(urlB, userB, pwdB)));
                } catch (SQLException e) {
                    return false;
                }
            }, "单边停启补写后双端必须稳定收敛无 ping-pong 放大");

            // 3. 核查运行包 PostgresCdcRunner / WalLogMinerV2 / WalLogMinerV3 均采用单标量 String dropTransactionId
            ConnectorNode pgConnectorNode = Stage6DEoSupport.findRunningConnectorNode(
                    cn -> cn.getConnector() != null && cn.getConnector().getClass().getName().contains("PostgresConnector"));
            assertNotNull(pgConnectorNode, "未找到运行中的 PostgresConnector 实例");
            ClassLoader pgCl = pgConnectorNode.getConnector().getClass().getClassLoader();
            assertAll("dropTransactionId scalar field boundary",
                    () -> assertEquals(String.class, Stage6DEoSupport.findFieldInHierarchy(pgCl.loadClass("io.tapdata.connector.postgres.cdc.PostgresCdcRunner"), "dropTransactionId").getType()),
                    () -> assertEquals(String.class, Stage6DEoSupport.findFieldInHierarchy(pgCl.loadClass("io.tapdata.connector.postgres.cdc.WalLogMinerV2"), "dropTransactionId").getType()),
                    () -> assertEquals(String.class, Stage6DEoSupport.findFieldInHierarchy(pgCl.loadClass("io.tapdata.connector.postgres.cdc.WalLogMinerV3"), "dropTransactionId").getType())
            );

            harness.stopCleanly(taskA2B);
            harness.stopCleanly(taskB2A);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static void startDoubleActivePair(
            EngineFeatureHarness.DbPair pair, String table,
            String taskA2B, String taskB2A,
            String srcNodeA, String tgtNodeB, String srcNodeB, String tgtNodeA) {
        TaskDto a2b = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                taskA2B, "it-da-a2b", pair.sourceSpec().id, pair.targetSpec().id, List.of(table)));
        Stage6DEoSupport.isolateNodes(a2b, srcNodeA, tgtNodeB);
        TaskFixture.prepareCustom(harness.runtime(), a2b, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeA, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
        harness.trackTask(taskA2B);
        harness.runtime().submitTask(a2b);
        harness.runtime().awaitTaskStatus(taskA2B, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskA2B, "CDC", 90);

        TaskDto b2a = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildDoubleActiveTask(
                taskB2A, "it-da-b2a", pair.targetSpec().id, pair.sourceSpec().id, List.of(table)));
        Stage6DEoSupport.isolateNodes(b2a, srcNodeB, tgtNodeA);
        TaskFixture.prepareCustom(harness.runtime(), b2a, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeB, List.of(TaskFixture.TableModelSpec.table(table, Stage6DEoSupport.pgIntPkFields()))));
        harness.trackTask(taskB2A);
        harness.runtime().submitTask(b2a);
        harness.runtime().awaitTaskStatus(taskB2A, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskB2A, "CDC", 90);
    }

    private static Object queryMarker(String url, String user, String pwd) throws SQLException {
        List<Map<String, Object>> rows = Stage6DEoSupport.queryPgRows(url, user, pwd, Stage6DEoSupport.DOUBLE_ACTIVE_TABLE, "c1");
        return rows.isEmpty() ? null : rows.get(0).get("c2");
    }
}
