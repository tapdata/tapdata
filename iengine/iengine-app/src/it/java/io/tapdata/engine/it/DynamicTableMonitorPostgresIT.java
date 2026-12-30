package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.1 PostgreSQL 动态表监控 4 门控、正则含/排除、>100 表分页与旧 associateId 丢弃")
class DynamicTableMonitorPostgresIT {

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
    @DisplayName("ENG-04.1-01 动态表 4 门控全满足正向启动 TableMonitor 并发现同步新表")
    void eng04_1_01_allFourGatesPassStartsTableMonitorAndSyncsNewTable() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d01");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String prefix = "d01_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String newTbl = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04101-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'base')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-01",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            // 验证 enableDynamicTable=null 亦默认开启
            ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID)).setEnableDynamicTable(null);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), initTbl, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            assertEquals(Boolean.TRUE, ReflectionTestUtils.invokeMethod(srcNode, "needDynamicTable"));
            assertNotNull(Stage7ADynTableSupport.getTableMonitor(srcNode), "必须启动 TableMonitor");
            assertNotNull(ReflectionTestUtils.getField(srcNode, "tableMonitorResultHandler"), "必须启动 tableMonitorResultHandler");

            pair.sourceJdbc().execute("CREATE TABLE \"" + newTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + newTbl + "\" VALUES (10, 'new_init')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newTbl, "id", 10, Map.of("name", "new_init"), Duration.ofSeconds(60));
            pair.sourceJdbc().execute("INSERT INTO \"" + newTbl + "\" VALUES (11, 'new_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newTbl, "id", 11, Map.of("name", "new_cdc"), Duration.ofSeconds(45));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "正向动态建表不得产生错误事件");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-02 门控 1 反例：migrateTableSelectType 非 expression（手动选表/空值）关闭动态表监控")
    void eng04_1_02_nonExpressionSelectTypeDisablesDynamicMonitor() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d02");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String prefix = "d02_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String newTbl = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04102-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'base')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-02",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            DatabaseNode srcDb = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
            srcDb.setMigrateTableSelectType("custom");
            srcDb.setEnableDynamicTable(true);
            srcDb.setTableExpression("^" + prefix + "_.*");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(srcNode, "needDynamicTable"));
            assertNull(Stage7ADynTableSupport.getTableMonitor(srcNode));
            assertNull(ReflectionTestUtils.getField(srcNode, "tableMonitorResultHandler"));
            String assocBefore = Stage7ADynTableSupport.extractAssociateId(srcNode);

            // 空白值也必须返回 false
            srcDb.setMigrateTableSelectType("   ");
            assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(srcNode, "needDynamicTable"));
            srcDb.setMigrateTableSelectType("custom");

            pair.sourceJdbc().execute("CREATE TABLE \"" + newTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + newTbl + "\" VALUES (2, 'nope')");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (2, 'still_ok')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), initTbl, "id", 2, Map.of("name", "still_ok"), Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(newTbl), "手动选表模式下目标库不得物理建新表");
            assertEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode), "不得触发 restartPdkConnector");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-03 门控 2 反例：enableDynamicTable=false 显式关闭动态表监控")
    void eng04_1_03_enableDynamicTableFalseDisablesMonitor() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d03");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String prefix = "d03_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String newTbl = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04103-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'base')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-03",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", false, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(srcNode, "needDynamicTable"));
            assertNull(Stage7ADynTableSupport.getTableMonitor(srcNode));
            String assocBefore = Stage7ADynTableSupport.extractAssociateId(srcNode);

            pair.sourceJdbc().execute("CREATE TABLE \"" + newTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (2, 'ok')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), initTbl, "id", 2, Map.of("name", "ok"), Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(newTbl), "enableDynamicTable=false 时目标 PG 不得建新表");
            assertEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-04 门控 3 反例：纯全量任务（INITIAL_SYNC）禁用动态表监控")
    void eng04_1_04_initialSyncDisablesDynamicMonitorAndCompletes() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d04");
        String prefix = "d04_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String newTbl = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04104-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, newTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, newTbl));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'full_only')");

            TaskDto task = TaskDtoBuilder.buildFullSyncTask(taskId, "it-eng041-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            pair.sourceJdbc().execute("CREATE TABLE \"" + newTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + newTbl + "\" VALUES (99, 'not_scanned')");

            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, pair.targetJdbc().count(initTbl));
            assertFalse(pair.targetJdbc().tableExists(newTbl), "纯全量任务不得补扫或同步新建匹配表");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-06 连接级包含/排除通配符过滤（排除规则优先于包含规则）")
    void eng04_1_06_connectionIncludeExcludeWildcardExcludeWins() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d06");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String tag = pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = "biz_" + tag + "_init";
        String orderTbl = "biz_" + tag + "_order";
        String tmpTbl = "biz_tmp_" + tag + "_log";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04106-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, orderTbl, tmpTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, orderTbl, tmpTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'init')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-06",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^biz_.*" + tag + ".*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.patchConnectionTableFilters(harness.tm(), pair.sourceSpec().id, "biz_*", "biz_tmp_*");
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + orderTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + orderTbl + "\" VALUES (10, 'order_ok')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tmpTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tmpTbl + "\" VALUES (20, 'tmp_excluded')");

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), orderTbl, "id", 10, Map.of("name", "order_ok"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(tmpTbl), "排除规则 biz_tmp_* 优先于包含规则 biz_*，绝不得建表");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-07 连接级 TableFilter 与节点级 tableExpression 正则双层交集过滤")
    void eng04_1_07_doubleLayerIntersectionFilter() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d07");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String tag = pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = "cinc_" + tag + "_expr_init";
        String connOnlyTbl = "cinc_" + tag + "_other";
        String exprOnlyTbl = "oinc_" + tag + "_expr_only";
        String bothTbl = "cinc_" + tag + "_expr_both";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04107-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, connOnlyTbl, exprOnlyTbl, bothTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, connOnlyTbl, exprOnlyTbl, bothTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'init')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            TaskDtoBuilder.configureDynamicExpressionTable(task, ".*_" + tag + "_expr_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.patchConnectionTableFilters(harness.tm(), pair.sourceSpec().id, "cinc_" + tag + "_*", null);
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + connOnlyTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + exprOnlyTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + bothTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + bothTbl + "\" VALUES (7, 'both_hit')");

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), bothTbl, "id", 7, Map.of("name", "both_hit"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(connOnlyTbl), "仅命中连接级过滤不得建表");
            assertFalse(pair.targetJdbc().tableExists(exprOnlyTbl), "仅命中节点级正则不得建表");
            assertFalse(srcNode.getProcessorBaseContext().getTapTableMap().containsKey(connOnlyTbl));
            assertFalse(srcNode.getProcessorBaseContext().getTapTableMap().containsKey(exprOnlyTbl));
            assertTrue(srcNode.getProcessorBaseContext().getTapTableMap().containsKey(bothTbl));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-08 源库超过 100 张表分页扫描（BATCH_SIZE=100）零遗漏且不误判删表")
    void eng04_1_08_over100TablesPagedScanNoFalseDrop() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d08");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String prefix = "p105_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        List<String> initTables = new ArrayList<>();
        List<String> newTables = new ArrayList<>();
        for (int i = 0; i < 105; i++) {
            initTables.add(String.format("%s_%03d", prefix, i));
        }
        for (int i = 105; i < 108; i++) {
            newTables.add(String.format("%s_%03d", prefix, i));
        }
        List<String> allTables = new ArrayList<>(initTables);
        allTables.addAll(newTables);
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04108-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), allTables));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), allTables));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            StringBuilder ddl = new StringBuilder();
            for (String t : initTables) {
                ddl.append("CREATE TABLE \"").append(t).append("\" (id INT PRIMARY KEY, name VARCHAR(64));");
            }
            Stage7ADynTableSupport.executePgSql(srcUrl, srcUser, srcPwd, ddl.toString());

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-08",
                    pair.sourceSpec().id, pair.targetSpec().id, initTables);
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            List<TaskFixture.TableModelSpec> initSpecs = initTables.stream()
                    .map(t -> TaskFixture.TableModelSpec.table(t, Stage7ADynTableSupport.pgIntPkFields())).toList();
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()), Map.of(srcNodeId, initSpecs));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 180);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            for (String nt : newTables) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + nt + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().execute("INSERT INTO \"" + nt + "\" VALUES (1, 'page2_" + nt + "')");
            }
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            for (String nt : newTables) {
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), nt, "id", 1,
                        Map.of("name", "page2_" + nt), Duration.ofSeconds(90));
            }
            @SuppressWarnings("unchecked")
            List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
            assertTrue(removed == null || removed.isEmpty(), "跨页扫描既有 105 表绝不得误判删表，实际 removeTables=" + removed);
            pair.sourceJdbc().execute("INSERT INTO \"" + newTables.get(2) + "\" VALUES (2, 'cdc_tail')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newTables.get(2), "id", 2,
                    Map.of("name", "cdc_tail"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-13 源连接器替换后旧 associateId 迟到元数据失败被丢弃不误杀新连接器任务")
    void eng04_1_13_staleAssociateIdMetadataFailureDiscarded() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("d13");
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String prefix = "d13_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initTbl = prefix + "_init";
        String newTbl = prefix + "_new";
        String nextTbl = prefix + "_next";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04113-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), initTbl, newTbl, nextTbl));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), initTbl, newTbl, nextTbl));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + initTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + initTbl + "\" VALUES (1, 'init')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-13",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initTbl));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTbl, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);
            String oldAssocId = Stage7ADynTableSupport.extractAssociateId(srcNode);

            // 动态新增表触发 restartPdkConnector 替换 associateId
            pair.sourceJdbc().execute("CREATE TABLE \"" + newTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + newTbl + "\" VALUES (2, 't_new')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newTbl, "id", 2, Map.of("name", "t_new"), Duration.ofSeconds(60));
            String newAssocId = Stage7ADynTableSupport.extractAssociateId(srcNode);
            assertNotEquals(oldAssocId, newAssocId, "动态建表重启必须替换 associateId");

            // 模拟旧 associateId 迟到元数据失败，断言 consume 丢弃并清空 metadataFailure
            TableMonitor.MetadataQueryException stale =
                    new TableMonitor.MetadataQueryException(new RuntimeException("late stale failure"));
            ReflectionTestUtils.setField(monitor, "metadataFailure", stale);
            ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", oldAssocId);
            Stage7ADynTableSupport.triggerHandleTableMonitorResult(srcNode);
            assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"), "旧 associateId 故障必须被丢弃清空");
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId), "不得误杀新连接器任务");

            // 后续新表依然正常同步
            pair.sourceJdbc().execute("CREATE TABLE \"" + nextTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + nextTbl + "\" VALUES (3, 't_next')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), nextTbl, "id", 3, Map.of("name", "t_next"), Duration.ofSeconds(60));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }
}
