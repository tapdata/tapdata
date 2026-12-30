package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeySyncMode;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.5 PostgreSQL 复制任务进增量停机加减表（手动 & 正则 ldpNewTables）全链路恢复")
class RestartLdpNewTablesPostgresIT {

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
    @DisplayName("ENG-04.5-01 手动选表 5 表进 CDC 停机加 5 表重启：旧表绝不重跑全量且 dropTable 不删旧表哨兵")
    void eng04_5_01_manualAdd5TablesPreservesSentinels() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l01");
        String prefix = "l01_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        List<String> newTables = tableNames(prefix + "_n", 5);
        List<String> allTables = concat(oldTables, newTables);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04501-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "old");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-01-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldTables);
            TaskDtoBuilder.configureTargetWrite(task1, "dropTable", "updateOrInsert", null, false, 1, false);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t, 1L, Duration.ofSeconds(45));
                pair.targetJdbc().execute("INSERT INTO \"" + t + "\" VALUES (-1, 'sentinel_" + t + "')");
            }
            harness.stopCleanly(taskId);

            Map<String, Object> attrs = copyAttrs(taskId);
            createAndSeed(pair.sourceJdbc(), newTables, 10, "new");
            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-01-r2", pair, srcNodeId, allTables, newTables, attrs, "dropTable");
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, allTables, srcUrl, srcUser, srcPwd);

            for (String t : oldTables) {
                assertEquals("sentinel_" + t, pair.targetJdbc().queryRowByPk(t, "id", -1).get("name"),
                        "旧表哨兵行必须 100% 存活: " + t);
            }
            for (String t : newTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 10, Map.of("name", "new"), Duration.ofSeconds(60));
                pair.sourceJdbc().execute("INSERT INTO \"" + t + "\" VALUES (11, 'new_cdc')");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 11, Map.of("name", "new_cdc"), Duration.ofSeconds(45));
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
    @DisplayName("ENG-04.5-02 停机加 5 表窗口期旧 5 表并发 I/U/D 在重启后按原 streamOffset 零丢数接续")
    void eng04_5_02_gapWindowOldTableDmlZeroLoss() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l02");
        String prefix = "l02_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        List<String> newTables = tableNames(prefix + "_n", 5);
        List<String> allTables = concat(oldTables, newTables);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04502-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "base");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-02-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldTables);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t, 1L, Duration.ofSeconds(45));
            }
            harness.stopCleanly(taskId);

            // 停机窗执行 I/U/D
            Map<String, Object> attrs = copyAttrs(taskId);
            for (String t : oldTables) {
                pair.sourceJdbc().execute("INSERT INTO \"" + t + "\" VALUES (2, 'gap_ins')");
                pair.sourceJdbc().execute("UPDATE \"" + t + "\" SET name='gap_upd' WHERE id=1");
                pair.sourceJdbc().execute("INSERT INTO \"" + t + "\" VALUES (3, 'to_del')");
                pair.sourceJdbc().execute("DELETE FROM \"" + t + "\" WHERE id=3");
            }
            createAndSeed(pair.sourceJdbc(), newTables, 10, "new_init");

            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-02-r2", pair, srcNodeId, allTables, newTables, attrs, "dropTable");
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, allTables, srcUrl, srcUser, srcPwd);

            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 1, Map.of("name", "gap_upd"), Duration.ofSeconds(60));
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 2, Map.of("name", "gap_ins"), Duration.ofSeconds(60));
                assertEquals(2L, pair.targetJdbc().count(t), "停机窗 DELETE id=3 必须生效: " + t);
            }
            for (String t : newTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 10, Map.of("name", "new_init"), Duration.ofSeconds(60));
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
    @DisplayName("ENG-04.5-03 修改正则 tableExpression 扩容 5 表停机重启：removeData 不清旧表哨兵且新表纳入动态监控")
    void eng04_5_03_expandRegexRemoveDataKeepsSentinelsAndMonitors() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l03");
        String tag = pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames("rx_" + tag + "_a", 5);
        List<String> newTables = tableNames("rx_" + tag + "_b", 5);
        String futureTbl = "rx_" + tag + "_b_future";
        List<String> allTables = new ArrayList<>(concat(oldTables, newTables));
        allTables.add(futureTbl);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04503-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "a_init");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-03-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldTables);
            TaskDtoBuilder.configureDynamicExpressionTable(task1, "^rx_" + tag + "_a.*", true, "All");
            TaskDtoBuilder.configureTargetWrite(task1, "removeData", "updateOrInsert", null, false, 1, false);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t, 1L, Duration.ofSeconds(45));
                pair.targetJdbc().execute("INSERT INTO \"" + t + "\" VALUES (-1, 'keep_me')");
            }
            harness.stopCleanly(taskId);

            Map<String, Object> attrs = copyAttrs(taskId);
            List<String> initAll = concat(oldTables, newTables);
            createAndSeed(pair.sourceJdbc(), newTables, 10, "b_init");
            TaskDto task2 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-03-r2",
                    pair.sourceSpec().id, pair.targetSpec().id, initAll);
            TaskDtoBuilder.configureDynamicExpressionTable(task2, "^rx_" + tag + "_(a|b).*", true, "All");
            TaskDtoBuilder.configureTargetWrite(task2, "removeData", "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureLdpNewTables(task2, newTables);
            Map<String, String> rel = new LinkedHashMap<>();
            for (String t : initAll) {
                rel.put(t, t);
            }
            Stage7ADynTableSupport.configureTargetTableNameRelation(task2, rel);
            task2.setAttrs(attrs);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, initAll, srcUrl, srcUser, srcPwd);

            for (String t : oldTables) {
                assertEquals("keep_me", pair.targetJdbc().queryRowByPk(t, "id", -1).get("name"),
                        "removeData 不得清空旧表哨兵: " + t);
            }
            for (String t : newTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 10, Map.of("name", "b_init"), Duration.ofSeconds(60));
            }
            // 新正则域内继续建表仍可被 TableMonitor 动态捕获
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + futureTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + futureTbl + "\" VALUES (99, 'dyn_after_expand')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), futureTbl, "id", 99, Map.of("name", "dyn_after_expand"), Duration.ofSeconds(60));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-04 补扫 ldpNewTables 表 X 期间并发动态追加表 Y，回归验证 newTables.clear() 引用别名不丢新表 Y 哨兵")
    void eng04_5_04_ldpNewTablesConcurrentTableYClearedByAlias() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l04");
        String prefix = "l04_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tX = prefix + "_x";
        String tY = prefix + "_y";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04504-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, List.of(tBase, tX, tY));
        Throwable primary = null;
        try {
            // 启动阶段仅建 tBase，严禁提前建 tX/tY 造成假绿
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tBase));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            submitAndWaitCdc(taskId, task, pair, srcNodeId, List.of(tBase), srcUrl, srcUser, srcPwd);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + tX + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tX + "\" VALUES (1, 'x_row')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tY + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tY + "\" VALUES (2, 'y_sentinel')");
            pair.targetJdbc().execute("CREATE TABLE \"" + tX + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.targetJdbc().execute("CREATE TABLE \"" + tY + "\" (id INT PRIMARY KEY, name VARCHAR(64))");

            io.tapdata.schema.TapTableMap<String, io.tapdata.entity.schema.TapTable> srcMap = srcNode.getProcessorBaseContext().getTapTableMap();
            io.tapdata.schema.TapTableMap<String, io.tapdata.entity.schema.TapTable> tgtMap = findTargetTapTableMap(taskId);
            io.tapdata.entity.schema.TapTable txMeta = pgTapTable(tX);
            io.tapdata.entity.schema.TapTable tyMeta = pgTapTable(tY);
            srcMap.putNew(tX, txMeta, "T_manual_" + tX);
            srcMap.putNew(tY, tyMeta, "T_manual_" + tY);
            if (tgtMap != null) {
                tgtMap.putNew(tX, txMeta, "T_manual_" + tX);
                tgtMap.putNew(tY, tyMeta, "T_manual_" + tY);
            }
            assertEquals(0L, pair.targetJdbc().count(tX), "阻塞前目标 tX 必须为 0 行");
            assertEquals(0L, pair.targetJdbc().count(tY), "阻塞前目标 tY 必须为 0 行");

            @SuppressWarnings("unchecked")
            CopyOnWriteArrayList<String> newTables = (CopyOnWriteArrayList<String>) ReflectionTestUtils.getField(srcNode, "newTables");
            newTables.clear();
            TaskDto ldpDto = new TaskDto();
            ldpDto.setLdpNewTables(List.of(tX));

            Thread addThread;
            try (Connection lockConn = DriverManager.getConnection(srcUrl, srcUser, srcPwd)) {
                lockConn.setAutoCommit(false);
                try (Statement st = lockConn.createStatement()) {
                    st.execute("LOCK TABLE \"" + tX + "\" IN ACCESS EXCLUSIVE MODE");
                }
                Method addLdp = HazelcastSourcePdkDataNode.class.getDeclaredMethod("addLdpNewTablesIfNeed", TaskDto.class);
                addLdp.setAccessible(true);
                addThread = new Thread(() -> {
                    try {
                        addLdp.invoke(srcNode, ldpDto);
                    } catch (Throwable ignored) {
                    }
                }, "s7a-045-04-ldp");
                addThread.start();
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> hasWaitingQueryOnTable(srcUrl, srcUser, srcPwd, tX),
                        "addLdpNewTablesIfNeed 应在 PG LOCK TABLE 上等待读取 " + tX);
                newTables.add(tY);
                lockConn.commit();
            }
            addThread.join(30_000L);
            assertFalse(addThread.isAlive());
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tX, "id", 1, Map.of("name", "x_row"), Duration.ofSeconds(30));
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (99, 'barrier_04')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 99, Map.of("name", "barrier_04"), Duration.ofSeconds(30));
            long yCount = pair.targetJdbc().count(tY);

            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#129/ENG-DEF-TBD-7A-03",
                    "HazelcastSourcePdkDataNode#addLdpNewTablesIfNeed:397-406 与 startSourceRunner:330-333 同源：将 this.newTables 直接传入 doSnapshot(newTables)，doSnapshot:533-536 执行 tableList.clear() 导致并发追加的新表 Y 被连带清空漏读",
                    "ENG-DEF-TBD-7A-03 补扫 ldpNewTables 期间并发追加的新表 " + tY + " 不得被 newTables.clear() 引用别名连带清空漏读",
                    () -> assertEquals(1L, yCount,
                            "ENG-DEF-TBD-7A-03 补扫 ldpNewTables 期间并发追加的新表 " + tY + " 不得被 newTables.clear() 引用别名连带清空漏读"));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-05 新 5 表选择性建表、同步二级索引与外键约束（syncIndex/syncForeignKey），旧表结构零扰动")
    void eng04_5_05_newTablesSyncIndexesAndForeignKeysWithoutTouchingOld() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l05");
        String prefix = "l05_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String oldTbl = prefix + "_old";
        String parentTbl = prefix + "_parent";
        String childTbl = prefix + "_child";
        String idxOld = "idx_" + oldTbl + "_name";
        String idxParent = "idx_" + parentTbl + "_name";
        String fkChild = "fk_" + childTbl + "_parent";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04505-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage7ADynTableSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage7ADynTableSupport.pgPassword(pair.targetSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, List.of(childTbl, parentTbl, oldTbl));
        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + oldTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE INDEX \"" + idxOld + "\" ON \"" + oldTbl + "\" (name)");
            pair.sourceJdbc().execute("INSERT INTO \"" + oldTbl + "\" VALUES (1, 'old')");

            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-05-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(oldTbl));
            DatabaseNode tgt1 = (DatabaseNode) TaskDtoBuilder.findNode(task1, TaskDtoBuilder.TARGET_NODE_ID);
            tgt1.setSyncIndexEnable(true);
            tgt1.setSyncForeignKeyEnable(true);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, List.of(oldTbl), srcUrl, srcUser, srcPwd);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), oldTbl, 1L, Duration.ofSeconds(45));
            pair.targetJdbc().execute("INSERT INTO \"" + oldTbl + "\" VALUES (-1, 'sentinel_old')");
            Set<String> oldIndexesBefore = Stage7ADynTableSupport.listPgIndexNames(tgtUrl, tgtUser, tgtPwd, oldTbl);
            harness.stopCleanly(taskId);

            // 新增带二级索引的父表与外键子表
            Map<String, Object> attrs = copyAttrs(taskId);
            pair.sourceJdbc().execute("CREATE TABLE \"" + parentTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE INDEX \"" + idxParent + "\" ON \"" + parentTbl + "\" (name)");
            pair.sourceJdbc().execute("INSERT INTO \"" + parentTbl + "\" VALUES (10, 'p1')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + childTbl + "\" (id INT PRIMARY KEY, pid INT, CONSTRAINT \"" + fkChild
                    + "\" FOREIGN KEY (pid) REFERENCES \"" + parentTbl + "\"(id))");
            pair.sourceJdbc().execute("INSERT INTO \"" + childTbl + "\" VALUES (20, 10)");

            com.tapdata.tm.commons.schema.TableIndex parentIdx = new com.tapdata.tm.commons.schema.TableIndex();
            parentIdx.setIndexName(idxParent);
            parentIdx.setUnique(false);
            parentIdx.setPrimaryKey("false");
            com.tapdata.tm.commons.schema.TableIndexColumn col = new com.tapdata.tm.commons.schema.TableIndexColumn();
            col.setColumnName("name");
            col.setColumnIsAsc(true);
            parentIdx.setColumns(List.of(col));

            io.tapdata.entity.schema.TapConstraint fk = new io.tapdata.entity.schema.TapConstraint(
                    fkChild, io.tapdata.entity.schema.TapConstraint.ConstraintType.FOREIGN_KEY);
            fk.setReferencesTableName(parentTbl);
            io.tapdata.entity.schema.TapConstraintMapping m = new io.tapdata.entity.schema.TapConstraintMapping();
            m.setForeignKey("pid");
            m.setReferenceKey("id");
            fk.setMappingFields(List.of(m));

            com.tapdata.tm.commons.schema.Field cId = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
            cId.setPrimaryKeyPosition(1);
            com.tapdata.tm.commons.schema.Field cPid = TaskFixture.field("pid", "integer", "{\"type\":8}", false, 2);

            List<String> allTables = List.of(oldTbl, parentTbl, childTbl);
            List<String> newTables = List.of(parentTbl, childTbl);
            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-05-r2", pair, srcNodeId, allTables, newTables, attrs, "dropTable");
            DatabaseNode tgt2 = (DatabaseNode) TaskDtoBuilder.findNode(task2, TaskDtoBuilder.TARGET_NODE_ID);
            tgt2.setSyncIndexEnable(true);
            tgt2.setSyncForeignKeyEnable(true);
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(oldTbl, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(parentTbl, Stage7ADynTableSupport.pgIntPkFields(), List.of(parentIdx)),
                            TaskFixture.TableModelSpec.tableWithConstraints(childTbl, List.of(cId, cPid), List.of(), List.of(fk)))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task2);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), parentTbl, "id", 10, Map.of("name", "p1"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), childTbl, "id", 20, Map.of("pid", 10), Duration.ofSeconds(60));
            assertEquals("sentinel_old", pair.targetJdbc().queryRowByPk(oldTbl, "id", -1).get("name"));
            assertEquals(oldIndexesBefore, Stage7ADynTableSupport.listPgIndexNames(tgtUrl, tgtUser, tgtPwd, oldTbl),
                    "旧表索引不得遭重建或丢失");
            Set<String> newParentIndexes = Stage7ADynTableSupport.listPgIndexNames(tgtUrl, tgtUser, tgtPwd, parentTbl);
            assertTrue(newParentIndexes.stream().anyMatch(i -> i.contains(idxParent) || i.toLowerCase().contains("name")),
                    "新表二级索引必须同步就位，实际=" + newParentIndexes);
            Set<String> newChildFks = Stage7ADynTableSupport.listPgForeignKeyNames(tgtUrl, tgtUser, tgtPwd, childTbl);
            assertFalse(newChildFks.isEmpty(), "新表外键约束必须同步就位");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-06 补扫 ldpNewTables 里程碑 !addLdpNewTables 保真且不倒退 SNAPSHOT 阶段")
    void eng04_5_06_ldpNewTablesMilestoneDoesNotRegressSnapshot() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l06");
        String prefix = "l06_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tOld = prefix + "_old";
        String tNew = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04506-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, List.of(tOld, tNew));
        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tOld + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tOld + "\" VALUES (1, 'old')");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-06-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tOld));
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, List.of(tOld), srcUrl, srcUser, srcPwd);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tOld, 1L, Duration.ofSeconds(45));
            pair.sourceJdbc().execute("INSERT INTO \"" + tOld + "\" VALUES (10, 'lsn_r1')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tOld, "id", 10, Map.of("name", "lsn_r1"), Duration.ofSeconds(45));
            Long lsnBeforeR2 = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    v -> v != null, "r1 停机前 PG LSN 不得为 null");
            int r1MilestoneCount = harness.tm().getMilestoneSnapshots(taskId).size();
            harness.stopCleanly(taskId);

            Map<String, Object> attrs = copyAttrs(taskId);
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (2, 'new')");
            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-06-r2", pair, srcNodeId,
                    List.of(tOld, tNew), List.of(tNew), attrs, "dropTable");
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, List.of(tOld, tNew), srcUrl, srcUser, srcPwd);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNew, "id", 2, Map.of("name", "new"), Duration.ofSeconds(60));
            pair.sourceJdbc().execute("INSERT INTO \"" + tOld + "\" VALUES (11, 'lsn_r2')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tOld, "id", 11, Map.of("name", "lsn_r2"), Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> harness.tm().getMilestoneSnapshots(taskId).stream().anyMatch(ms -> {
                        Object e = ms.get("CDC");
                        if (!(e instanceof Map<?, ?> m)) {
                            return false;
                        }
                        String st = String.valueOf(m.get("status"));
                        return "RUNNING".equals(st) || "FINISH".equals(st);
                    }),
                    "任务 " + taskId + " 里程碑 CDC 应推进至 RUNNING/FINISH");
            // 审查 r2 期间新增里程碑快照中 SNAPSHOT 不得倒退回 RUNNING
            List<Map<String, Object>> allMs = harness.tm().getMilestoneSnapshots(taskId);
            List<Map<String, Object>> r2Ms = allMs.size() > r1MilestoneCount ? allMs.subList(r1MilestoneCount, allMs.size()) : List.of();
            for (Map<String, Object> ms : r2Ms) {
                Object snap = ms.get("SNAPSHOT");
                if (snap instanceof Map<?, ?> sm) {
                    assertFalse("RUNNING".equals(String.valueOf(sm.get("status"))),
                            "补扫 ldpNewTables 期间 SNAPSHOT 里程碑不得倒退回 RUNNING，实际=" + ms);
                }
            }
            Long lsnAfterR2 = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    v -> v != null && v > lsnBeforeR2,
                    "r2 消费增量后 LSN 必须严格前移，lsnBeforeR2=" + lsnBeforeR2);
            assertTrue(lsnAfterR2 > lsnBeforeR2);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            assertEquals(Boolean.TRUE, ReflectionTestUtils.getField(srcNode, "addLdpNewTables"),
                    "补扫 ldpNewTables 时 addLdpNewTables 标志必须为 true");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-07 加表重启进入 RUNNING 清除 ldpNewTables 后二次停启不再重跑任何表全量")
    void eng04_5_07_secondRestartAfterClearingLdpNewTablesSkipsAllSnapshots() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l07");
        String prefix = "l07_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        List<String> newTables = tableNames(prefix + "_n", 5);
        List<String> allTables = concat(oldTables, newTables);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04507-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "o1");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-07-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldTables);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            harness.stopCleanly(taskId);

            Map<String, Object> attrs1 = copyAttrs(taskId);
            createAndSeed(pair.sourceJdbc(), newTables, 10, "n1");
            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-07-r2", pair, srcNodeId, allTables, newTables, attrs1, "dropTable");
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, allTables, srcUrl, srcUser, srcPwd);
            for (String t : allTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t, 1L, Duration.ofSeconds(60));
                pair.targetJdbc().execute("INSERT INTO \"" + t + "\" VALUES (-1, 'sent_" + t + "')");
            }
            harness.stopCleanly(taskId);

            // 二次停启（模拟 TM TaskStateMachineConfig#setOperTime 在 STATUS_RUNNING 时 unset ldpNewTables）
            Map<String, Object> attrs2 = copyAttrs(taskId);
            TaskDto task3 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-07-r3",
                    pair.sourceSpec().id, pair.targetSpec().id, allTables);
            TaskDtoBuilder.configureTargetWrite(task3, "dropTable", "updateOrInsert", null, false, 1, false);
            task3.setAttrs(attrs2);
            Stage7ADynTableSupport.isolateSourceNodeId(task3, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task3);
            submitAndWaitRunningCdcLog(taskId, task3, pair, srcNodeId, allTables, srcUrl, srcUser, srcPwd);

            for (String t : allTables) {
                assertEquals("sent_" + t, pair.targetJdbc().queryRowByPk(t, "id", -1).get("name"),
                        "二次停启绝不得重跑全量或清掉哨兵: " + t);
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
    @DisplayName("ENG-04.5-08 新表补全量中途停机再重启临界态：已完新表不重扫、未完新表续补零丢数")
    void eng04_5_08_partialNewTableSnapshotStopAndResume() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l08");
        String prefix = "l08_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        String tNew1 = prefix + "_new1";
        String tNew2 = prefix + "_new2";
        List<String> allTables = new ArrayList<>(oldTables);
        allTables.add(tNew1);
        allTables.add(tNew2);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04508-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            // r1：旧 5 表进 CDC 插哨兵行停机
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "old");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-08-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldTables);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t, 1L, Duration.ofSeconds(45));
                pair.targetJdbc().execute("INSERT INTO \"" + t + "\" VALUES (-1, 'sent_" + t + "')");
            }
            harness.stopCleanly(taskId);

            // r2：同时携带 ldpNewTables=[tNew1, tNew2]，用 PG LOCK TABLE tNew2 阻塞在读取 tNew2 中途，待 tNew1 补完并插哨兵后停机
            Map<String, Object> attrs1 = copyAttrs(taskId);
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew1 + "\" VALUES (10, 'n1_init')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew2 + "\" VALUES (20, 'n2_a'), (21, 'n2_b')");

            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-08-r2", pair, srcNodeId,
                    allTables, List.of(tNew1, tNew2), attrs1, "dropTable");
            List<TaskFixture.TableModelSpec> allSpecs = allTables.stream()
                    .map(t -> TaskFixture.TableModelSpec.table(t, Stage7ADynTableSupport.pgIntPkFields())).toList();
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, allSpecs));

            try (Connection lockConn = DriverManager.getConnection(srcUrl, srcUser, srcPwd)) {
                lockConn.setAutoCommit(false);
                try (Statement st = lockConn.createStatement()) {
                    st.execute("LOCK TABLE \"" + tNew2 + "\" IN ACCESS EXCLUSIVE MODE");
                }
                harness.trackTask(taskId);
                harness.runtime().submitTask(task2);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
                // 等待 tNew1 补完落库且 r2 真实卡在读取 tNew2 的 PG 锁上
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNew1, "id", 10, Map.of("name", "n1_init"), Duration.ofSeconds(60));
                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(150),
                        () -> hasWaitingQueryOnTable(srcUrl, srcUser, srcPwd, tNew2),
                        "r2 应卡在读取 " + tNew2 + " 的 PG ACCESS EXCLUSIVE 锁上形成真实中途停机临界态");
                pair.targetJdbc().execute("INSERT INTO \"" + tNew1 + "\" VALUES (-2, 'sent_n1')");
                // 在中途阻塞态发起停机并释放锁让停机完成
                harness.runtime().requestStopTask(taskId);
                lockConn.commit();
            }
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");

            // r3：携带真实中途停机的 attrs2，仅未完表 tNew2 续补（旧 5 表与已完 tNew1 哨兵存活不重扫）
            Map<String, Object> attrs2 = copyAttrs(taskId);
            TaskDto task3 = buildRestartWithLdp(taskId, "it-eng045-08-r3", pair, srcNodeId,
                    allTables, List.of(tNew2), attrs2, "dropTable");
            submitAndWaitRunningCdcLog(taskId, task3, pair, srcNodeId, allTables, srcUrl, srcUser, srcPwd);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tNew2, 2L, Duration.ofSeconds(60));
            for (String t : oldTables) {
                assertEquals("sent_" + t, pair.targetJdbc().queryRowByPk(t, "id", -1).get("name"),
                        "旧表哨兵必须存活不重扫: " + t);
            }
            assertEquals("sent_n1", pair.targetJdbc().queryRowByPk(tNew1, "id", -2).get("name"),
                    "已完新表 tNew1 哨兵必须存活不重扫");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew2 + "\" VALUES (22, 'n2_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNew2, "id", 22, Map.of("name", "n2_cdc"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-09 停机混合删旧表加新表重启：保留旧表连续、新表补扫、移出旧表停同步不物理删")
    void eng04_5_09_mixedRemoveOldAndAddNewTables() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l09");
        String prefix = "l09_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        String removedTbl = oldTables.get(4);
        List<String> keptTables = oldTables.subList(0, 4);
        List<String> newTables = tableNames(prefix + "_n", 2);
        List<String> phase2Tables = concat(keptTables, newTables);
        List<String> allTables = concat(oldTables, newTables);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04509-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "init");
            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-09-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, oldTables);
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t, 1L, Duration.ofSeconds(45));
            }
            harness.stopCleanly(taskId);

            Map<String, Object> attrs = copyAttrs(taskId);
            createAndSeed(pair.sourceJdbc(), newTables, 10, "new_init");
            for (String t : keptTables) {
                pair.sourceJdbc().execute("INSERT INTO \"" + t + "\" VALUES (2, 'kept_gap')");
            }
            pair.sourceJdbc().execute("INSERT INTO \"" + removedTbl + "\" VALUES (99, 'should_stop')");

            TaskDto task2 = buildRestartWithLdp(taskId, "it-eng045-09-r2", pair, srcNodeId,
                    phase2Tables, newTables, attrs, "dropTable");
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, phase2Tables, srcUrl, srcUser, srcPwd);

            for (String t : keptTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 2, Map.of("name", "kept_gap"), Duration.ofSeconds(60));
            }
            for (String t : newTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t, "id", 10, Map.of("name", "new_init"), Duration.ofSeconds(60));
            }
            assertTrue(pair.targetJdbc().tableExists(removedTbl), "移出旧表不得物理删除");
            assertEquals(1L, pair.targetJdbc().count(removedTbl), "移出旧表后续写入不得同步到目标");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.5-10 停机删旧表重启后再停机加回原表，核验源库间隔变更与数据连续性")
    void eng04_5_10_removeOldTableThenAddBackCapturesGapChanges() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l10");
        String prefix = "l10_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tKeep = prefix + "_keep";
        String tToggle = prefix + "_toggle";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04510-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, List.of(tKeep, tToggle));
        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tKeep + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tToggle + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tToggle + "\" VALUES (1, 'v1')");

            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-10-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tKeep, tToggle));
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, List.of(tKeep, tToggle), srcUrl, srcUser, srcPwd);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tToggle, 1L, Duration.ofSeconds(45));
            harness.stopCleanly(taskId);

            // 移出 tToggle 重启
            Map<String, Object> attrs1 = copyAttrs(taskId);
            TaskDto task2 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng045-10-r2",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tKeep));
            task2.setAttrs(attrs1);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            submitAndWaitRunningCdcLog(taskId, task2, pair, srcNodeId, List.of(tKeep), srcUrl, srcUser, srcPwd);
            pair.sourceJdbc().execute("UPDATE \"" + tToggle + "\" SET name='v2_gap' WHERE id=1");
            pair.sourceJdbc().execute("INSERT INTO \"" + tToggle + "\" VALUES (2, 'new_gap')");
            pair.sourceJdbc().execute("INSERT INTO \"" + tKeep + "\" VALUES (10, 'keep_ok')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tKeep, "id", 10, Map.of("name", "keep_ok"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);

            // 边界说明：TM 侧可通过 TAP-13760 / cleanRemoveTableBatchOffset 清理已移出旧表 batchOffset；
            // 本用例先验证清理残留 batchOffset 后正向加回可完整恢复历史与间隔变更，再验证残留 OVER 下 Engine 防御兜底缺陷 ENG-DEF-TBD-7A-06。
            Map<String, Object> attrs2 = copyAttrs(taskId);
            Map<String, Object> cleanedAttrs = removeTableFromBatchOffset(attrs2, tToggle);
            TaskDto task3Clean = buildRestartWithLdp(taskId, "it-eng045-10-r3-clean", pair, srcNodeId,
                    List.of(tKeep, tToggle), List.of(tToggle), cleanedAttrs, "dropTable");
            submitAndWaitRunningCdcLog(taskId, task3Clean, pair, srcNodeId, List.of(tKeep, tToggle), srcUrl, srcUser, srcPwd);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tToggle, "id", 1, Map.of("name", "v2_gap"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tToggle, "id", 2, Map.of("name", "new_gap"), Duration.ofSeconds(60));
            harness.stopCleanly(taskId);

            // 再验证未清理残留 OVER（Engine 单独防御兜底路径）重新加回 tToggle 时的缺陷 ENG-DEF-TBD-7A-06
            TaskDto task3 = buildRestartWithLdp(taskId, "it-eng045-10-r3-stale", pair, srcNodeId,
                    List.of(tKeep, tToggle), List.of(tToggle), attrs2, "dropTable");
            boolean skippedDueToStaleOver;
            try (io.tapdata.testsupport.LogCapture logs =
                         io.tapdata.testsupport.LogCapture.startByNames("io.tapdata.flow.engine.V2.node.hazelcast.data.pdk", "job-file-log-" + taskId)) {
                submitAndWaitRunningCdcLog(taskId, task3, pair, srcNodeId, List.of(tKeep, tToggle), srcUrl, srcUser, srcPwd);
                pair.sourceJdbc().execute("INSERT INTO \"" + tToggle + "\" VALUES (3, 'after_readd')");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tToggle, "id", 3, Map.of("name", "after_readd"), Duration.ofSeconds(45));
                skippedDueToStaleOver = logs.contains("Skip table [" + tToggle + "] in batch read")
                        || Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId).contains("Skip table [" + tToggle + "] in batch read");
            }
            Map<String, Object> row1 = pair.targetJdbc().queryRowByPk(tToggle, "id", 1);
            Map<String, Object> row2 = pair.targetJdbc().queryRowByPk(tToggle, "id", 2);
            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#132/ENG-DEF-TBD-7A-06",
                    "HazelcastSourcePdkDataNode#addLdpNewTablesIfNeed:397-406 未清除 syncProgress.batchOffsetObj 中已移出旧表残留的 OVER 状态（Engine 防御兜底缺失，需与 TM TAP-13760/cleanRemoveTableBatchOffset 协同），停机删表再加回时目标端 initTargetDB 执行 DROP+CREATE 清空表，源端 doSnapshot:501-509 却误判 OVER 跳过全量，导致历史与间隔变更 100% 静默丢失",
                    "ENG-DEF-TBD-7A-06 停机删旧表再加回 " + tToggle + " 时因残留 OVER 跳过全量丢失历史与间隔数据",
                    () -> {
                        if (skippedDueToStaleOver && row1 == null && row2 == null) {
                            org.junit.jupiter.api.Assertions.fail(
                                    "ENG-DEF-TBD-7A-06 停机删旧表再加回 " + tToggle + " 时因残留 OVER 跳过全量丢失历史与间隔数据");
                        }
                        assertNotNull(row1, "修复后目标表必须恢复 id=1");
                        assertEquals("v2_gap", row1.get("name"));
                        assertNotNull(row2, "修复后目标表必须恢复 id=2");
                        assertEquals("new_gap", row2.get("name"));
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
    @DisplayName("ENG-04.5-11 停机加表叠加 TableRename 改名节点按 tableNameRelation 精准建表与路由")
    void eng04_5_11_ldpNewTablesWithTableRenameUsesRelation() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l11");
        String prefix = "l11_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        List<String> newTables = tableNames(prefix + "_n", 2);
        List<String> allTables = concat(oldTables, newTables);
        List<String> allTargets = allTables.stream().map(t -> "ods_" + t).toList();
        List<String> dropList = new ArrayList<>(allTargets);
        dropList.addAll(allTables);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04511-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, dropList);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "old");
            TaskDto task1 = TaskDtoBuilder.migratePipeline(taskId, "it-eng045-11-r1",
                            pair.sourceSpec().id, pair.targetSpec().id, oldTables)
                    .addTableRename("ren-l11", "ods_", "", "", null)
                    .build();
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            for (String t : oldTables) {
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), "ods_" + t, 1L, Duration.ofSeconds(45));
                pair.targetJdbc().execute("INSERT INTO \"ods_" + t + "\" VALUES (-1, 'sent_ods')");
            }
            harness.stopCleanly(taskId);

            Map<String, Object> attrs = copyAttrs(taskId);
            createAndSeed(pair.sourceJdbc(), newTables, 10, "new");
            TaskDto task2 = TaskDtoBuilder.migratePipeline(taskId, "it-eng045-11-r2",
                            pair.sourceSpec().id, pair.targetSpec().id, allTables)
                    .addTableRename("ren-l11", "ods_", "", "", null)
                    .build();
            TaskDtoBuilder.configureTargetWrite(task2, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureLdpNewTables(task2, newTables);
            Map<String, String> rel = new LinkedHashMap<>();
            for (String t : allTables) {
                rel.put(t, "ods_" + t);
            }
            Stage7ADynTableSupport.configureTargetTableNameRelation(task2, rel);
            task2.setAttrs(attrs);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            submitAndWaitCdc(taskId, task2, pair, srcNodeId, allTables, srcUrl, srcUser, srcPwd);

            for (String t : oldTables) {
                assertEquals("sent_ods", pair.targetJdbc().queryRowByPk("ods_" + t, "id", -1).get("name"));
            }
            for (String t : newTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), "ods_" + t, "id", 10, Map.of("name", "new"), Duration.ofSeconds(60));
                assertFalse(pair.targetJdbc().tableExists(t));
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
    @DisplayName("ENG-04.5-12 停机加无主键新表叠加 _no_pk_hash 虚拟列与 JS 加工节点全链路一致")
    void eng04_5_12_ldpNewNoPkTableWithHashAndJs() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("l12");
        String prefix = "l12_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> oldTables = tableNames(prefix + "_o", 5);
        String newNoPk = prefix + "_new_nopk";
        List<String> allTables = new ArrayList<>(oldTables);
        allTables.add(newNoPk);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04512-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage7ADynTableSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage7ADynTableSupport.pgPassword(pair.targetSpec());

        registerPgCleanup(cleanup, pair, taskId, srcUrl, srcUser, srcPwd, allTables);
        Throwable primary = null;
        try {
            createAndSeed(pair.sourceJdbc(), oldTables, 1, "old");
            TaskDto task1 = TaskDtoBuilder.migratePipeline(taskId, "it-eng045-12-r1",
                            pair.sourceSpec().id, pair.targetSpec().id, oldTables)
                    .addStandardJs("js-l12", "record.derived = String(record.val || record.name || '') + '_js'; return record;")
                    .build();
            TaskDtoBuilder.configureTargetWrite(task1, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureNoPkSyncMode(task1, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            submitAndWaitCdc(taskId, task1, pair, srcNodeId, oldTables, srcUrl, srcUser, srcPwd);
            harness.stopCleanly(taskId);

            Map<String, Object> attrs = copyAttrs(taskId);
            pair.sourceJdbc().execute("CREATE TABLE \"" + newNoPk + "\" (code VARCHAR(64), val VARCHAR(64))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + newNoPk + "\" REPLICA IDENTITY FULL");

            TaskDto task2 = TaskDtoBuilder.migratePipeline(taskId, "it-eng045-12-r2",
                            pair.sourceSpec().id, pair.targetSpec().id, allTables)
                    .addStandardJs("js-l12", "record.derived = String(record.val || record.name || '') + '_js'; return record;")
                    .build();
            TaskDtoBuilder.configureTargetWrite(task2, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureNoPkSyncMode(task2, NoPrimaryKeySyncMode.ADD_HASH.name());
            TaskDtoBuilder.configureLdpNewTables(task2, List.of(newNoPk));
            Map<String, String> rel = new LinkedHashMap<>();
            for (String t : allTables) {
                rel.put(t, t);
            }
            Stage7ADynTableSupport.configureTargetTableNameRelation(task2, rel);
            task2.setAttrs(attrs);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            List<TaskFixture.TableModelSpec> allSpecs = new ArrayList<>();
            for (String t : oldTables) {
                allSpecs.add(TaskFixture.TableModelSpec.table(t, Stage7ADynTableSupport.pgIntPkFields()));
            }
            allSpecs.add(TaskFixture.TableModelSpec.table(newNoPk, Stage7ADynTableSupport.pgNoPkFields()));
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, allSpecs));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task2);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                    () -> {
                        try {
                            return pair.targetJdbc().tableExists(newNoPk)
                                    && Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId)
                                    .contains("Starting incremental sync using database log parser");
                        } catch (Exception e) {
                            return false;
                        }
                    },
                    "等待无主键新表建表并进入 CDC");
            pair.sourceJdbc().execute("INSERT INTO \"" + newNoPk + "\" VALUES ('c1', 'v1')");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newNoPk, "code", "c1",
                    Map.of("val", "v1", "derived", "v1_js"), Duration.ofSeconds(60));
            String hash = String.valueOf(Stage7ADynTableSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, newNoPk, "code")
                    .get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage7ADynTableSupport.MD5_HEX_32.matcher(hash).matches());
            pair.sourceJdbc().execute("UPDATE \"" + newNoPk + "\" SET val='v2' WHERE code='c1'");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newNoPk, "code", "c1",
                    Map.of("val", "v2", "derived", "v2_js"), Duration.ofSeconds(45));
            assertEquals(1L, pair.targetJdbc().count(newNoPk));
            pair.sourceJdbc().execute("DELETE FROM \"" + newNoPk + "\" WHERE code='c1'");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), newNoPk, 0L, Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private void registerPgCleanup(
            Stage7ADynTableSupport.CleanupScope cleanup, EngineFeatureHarness.DbPair pair,
            String taskId, String srcUrl, String srcUser, String srcPwd, List<String> tables) {
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tables));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tables));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));
    }

    private void submitAndWaitCdc(
            String taskId, TaskDto task, EngineFeatureHarness.DbPair pair, String srcNodeId,
            List<String> tables, String srcUrl, String srcUser, String srcPwd) {
        List<TaskFixture.TableModelSpec> specs = tables.stream()
                .map(t -> TaskFixture.TableModelSpec.table(t, Stage7ADynTableSupport.pgIntPkFields())).toList();
        TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, specs));
        harness.trackTask(taskId);
        harness.runtime().submitTask(task);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskId, "CDC", 120);
        Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
    }

    private void submitAndWaitRunningCdcLog(
            String taskId, TaskDto task, EngineFeatureHarness.DbPair pair, String srcNodeId,
            List<String> tables, String srcUrl, String srcUser, String srcPwd) {
        List<TaskFixture.TableModelSpec> specs = tables.stream()
                .map(t -> TaskFixture.TableModelSpec.table(t, Stage7ADynTableSupport.pgIntPkFields())).toList();
        TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, specs));
        harness.trackTask(taskId);
        harness.runtime().submitTask(task);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(300),
                () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId)
                        .contains("Starting incremental sync using database log parser"),
                "重启任务 " + taskId + " 应跳过全量并进入增量读取");
        Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
    }

    private static TaskDto buildRestartWithLdp(
            String taskId, String name, EngineFeatureHarness.DbPair pair, String srcNodeId,
            List<String> allTables, List<String> ldpNew, Map<String, Object> attrs, String existMode) {
        TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, name, pair.sourceSpec().id, pair.targetSpec().id, allTables);
        TaskDtoBuilder.configureTargetWrite(task, existMode, "updateOrInsert", null, false, 1, false);
        TaskDtoBuilder.configureLdpNewTables(task, ldpNew);
        Map<String, String> rel = new LinkedHashMap<>();
        for (String t : allTables) {
            rel.put(t, t);
        }
        Stage7ADynTableSupport.configureTargetTableNameRelation(task, rel);
        task.setAttrs(attrs);
        Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
        Stage7ADynTableSupport.stampTaskForMetrics(task);
        return task;
    }

    private static void createAndSeed(DirectDbVerifiers.DirectJdbcVerifier jdbc, List<String> tables, int id, String name) throws Exception {
        for (String t : tables) {
            jdbc.execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            jdbc.execute("INSERT INTO \"" + t + "\" VALUES (" + id + ", '" + name + "')");
        }
    }

    private static List<String> tableNames(String prefix, int count) {
        List<String> list = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            list.add(prefix + "_" + i);
        }
        return list;
    }

    private static List<String> concat(List<String> a, List<String> b) {
        List<String> out = new ArrayList<>(a);
        out.addAll(b);
        return out;
    }

    private static io.tapdata.entity.schema.TapTable pgTapTable(String tableName) {
        io.tapdata.entity.schema.TapTable t = Stage7ADynTableSupport.simpleTapTable(tableName, true, false, "table");
        t.getNameFieldMap().get("id").setDataType("integer");
        t.getNameFieldMap().get("name").setDataType("character varying(64)");
        return t;
    }

    private static io.tapdata.schema.TapTableMap<String, io.tapdata.entity.schema.TapTable> findTargetTapTableMap(String taskId) {
        for (String assoc : TaskNodeInspector.listAssociateIds(taskId)) {
            io.tapdata.pdk.core.api.ConnectorNode cn = io.tapdata.node.pdk.ConnectorNodeService.getInstance().getConnectorNode(assoc);
            if (cn != null && cn.getConnectorContext() != null
                    && cn.getConnectorContext().getLog() instanceof io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.StopTaskOnErrorLog stopLog) {
                Object baseNode = ReflectionTestUtils.getField(stopLog, "hazelcastBaseNode");
                if (baseNode instanceof io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode tgt) {
                    return tgt.getProcessorBaseContext().getTapTableMap();
                }
            }
        }
        return null;
    }

    private static boolean hasWaitingQueryOnTable(String url, String user, String pwd, String table) {
        try (Connection c = DriverManager.getConnection(url, user, pwd);
             Statement st = c.createStatement();
             java.sql.ResultSet rs = st.executeQuery(
                     "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query ILIKE '%" + table + "%'")) {
            return rs.next() && rs.getLong(1) > 0;
        } catch (Exception e) {
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> removeTableFromBatchOffset(Map<String, Object> attrs, String tableName) {
        Map<String, Object> copy = new HashMap<>(attrs);
        Object rawSp = copy.get("syncProgress");
        if (!(rawSp instanceof Map<?, ?> spMap)) {
            return copy;
        }
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        Map<String, Object> newSp = new HashMap<>();
        for (Map.Entry<?, ?> entry : spMap.entrySet()) {
            String key = String.valueOf(entry.getKey());
            String val = entry.getValue() == null ? null : String.valueOf(entry.getValue());
            try {
                Map<String, Object> obj = mapper.readValue(val, new com.fasterxml.jackson.core.type.TypeReference<>() {});
                Object rawBo = obj.get("batchOffset");
                if (rawBo instanceof String bo && !bo.isBlank()) {
                    byte[] bytes = EngineFeatureHarness.decodeStreamOffsetBytes(bo);
                    Object decoded = io.tapdata.entity.utils.InstanceFactory.instance(
                            io.tapdata.entity.utils.ObjectSerializable.class).toObject(bytes);
                    if (decoded instanceof Map<?, ?> bm) {
                        Map<Object, Object> filtered = new HashMap<>(bm);
                        filtered.remove(tableName);
                        obj.put("batchOffset", io.tapdata.flow.engine.V2.util.PdkUtil.encodeOffset(filtered));
                    }
                }
                newSp.put(key, mapper.writeValueAsString(obj));
            } catch (Exception e) {
                throw new IllegalStateException("清理 syncProgress.batchOffset 中的表 " + tableName + " 失败", e);
            }
        }
        copy.put("syncProgress", newSp);
        return copy;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> copyAttrs(String taskId) {
        Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
        if (doc == null || !(doc.get("attrs") instanceof Map<?, ?> m)) {
            return new HashMap<>();
        }
        return new HashMap<>((Map<String, Object>) m);
    }
}
