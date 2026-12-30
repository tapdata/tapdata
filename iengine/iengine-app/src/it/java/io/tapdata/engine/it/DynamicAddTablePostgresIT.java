package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeySyncMode;
import com.tapdata.tm.commons.util.NoPrimaryKeyTableSelectType;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
import com.tapdata.tm.error.NoPrimaryKeyVirtualFieldExCode_42;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.ddl.DDLFilter;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.2 PostgreSQL 运行中动态新增表全链路、并发回归与 DDLFilter 核查")
class DynamicAddTablePostgresIT {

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
    @DisplayName("ENG-01-12 DDL 动态加表同步模型后停止再重启同任务零空指针")
    void eng01_12_dynamicAddTableThenStopAndRestartNoNpe() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("e0112");
        String prefix = "e0112_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_base";
        String t2 = prefix + "_dyn";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg0112-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), t1, t2));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), t1, t2));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (1, 'b1')");

            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng01-12-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1));
            TaskDtoBuilder.configureDynamicExpressionTable(task1, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            TaskFixture.prepareCustom(harness.runtime(), task1, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task1);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (10, 'dyn_init')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t2, "id", 10, Map.of("name", "dyn_init"), Duration.ofSeconds(60));
            harness.stopCleanly(taskId);

            // 停止再重启同任务（携带真实持久化 syncProgress 与新旧两表模型）
            Map<String, Object> attrs = copyAttrs(taskId);
            TaskDto task2 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng01-12-r2",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            TaskDtoBuilder.configureDynamicExpressionTable(task2, "^" + prefix + "_.*", true, "All");
            task2.setAttrs(attrs);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task2);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            ItAwait.awaitUntil(Duration.ofSeconds(90), Duration.ofMillis(300),
                    () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId)
                            .contains("Starting incremental sync using database log parser"),
                    "ENG-01-12 重启后应跳过全量并恢复增量读取");

            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (2, 'b2_after')");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (11, 'dyn_after')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 2, Map.of("name", "b2_after"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t2, "id", 11, Map.of("name", "dyn_after"), Duration.ofSeconds(45));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "重启后不得出现模型 NPE 或错误事件");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-06-08 运行中动态新增匹配源表与动态移除/删源表（任务不断流）")
    void eng06_08_dynamicAddAndDropSourceTableWithoutStoppingTask() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("e0608");
        String prefix = "e0608_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tNew = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg0608-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (1, 'added')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNew, "id", 1, Map.of("name", "added"), Duration.ofSeconds(60));

            pair.sourceJdbc().execute("DROP TABLE \"" + tNew + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (2, 'still_flowing')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 2, Map.of("name", "still_flowing"), Duration.ofSeconds(45));
            assertTrue(pair.targetJdbc().tableExists(tNew));
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-01 CDC 期动态建匹配新表触发重启连接器→补全量→切回 CDC 全链路")
    void eng04_2_01_cdcDynamicAddTriggersRestartSnapshotAndCdc() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a01");
        String prefix = "a01_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tNew = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04201-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (1, 'old_1')");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            String oldAssoc = Stage7ADynTableSupport.extractAssociateId(srcNode);
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (10, 'lsn_seed')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 10, Map.of("name", "lsn_seed"), Duration.ofSeconds(45));
            Long lsnBefore = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    v -> v != null, "动态建表前 PG streamOffset LSN 不得为 null");

            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (100, 'snap_1'), (101, 'snap_2')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tNew, 2L, Duration.ofSeconds(60));
            String newAssoc = Stage7ADynTableSupport.extractAssociateId(srcNode);
            assertNotEquals(oldAssoc, newAssoc, "restartPdkConnector 必须重建 associateId");
            assertEquals(newAssoc, ReflectionTestUtils.getField(Stage7ADynTableSupport.getTableMonitor(srcNode), "associateId"),
                    "TableMonitor#setAssociateId 必须同步新 associateId");

            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (2, 'old_cdc')");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (102, 'new_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 2, Map.of("name", "old_cdc"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNew, "id", 102, Map.of("name", "new_cdc"), Duration.ofSeconds(45));
            Long lsnAfter = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    v -> v != null && v > lsnBefore,
                    "动态建表切回 CDC 后 streamOffset LSN 必须严格前移，lsnBefore=" + lsnBefore);
            assertNotNull(lsnBefore);
            assertNotNull(lsnAfter);
            assertTrue(lsnAfter > lsnBefore, "streamOffset LSN 必须严格前移: " + lsnBefore + " -> " + lsnAfter);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-02 全量读取未结束时建匹配新表免重启并入当轮 doSnapshot")
    void eng04_2_02_newTableDuringSnapshotMergesWithoutRestart() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a02");
        String prefix = "a02_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tMid = prefix + "_mid";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04202-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tMid));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tMid));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (1, 'init')");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            String assocBefore = Stage7ADynTableSupport.extractAssociateId(srcNode);
            java.util.concurrent.atomic.AtomicBoolean endSnapshotLoop =
                    (java.util.concurrent.atomic.AtomicBoolean) ReflectionTestUtils.getField(srcNode, "endSnapshotLoop");
            assertNotNull(endSnapshotLoop);

            pair.sourceJdbc().execute("CREATE TABLE \"" + tMid + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tMid + "\" VALUES (77, 'mid_snap')");
            try {
                // 置 endSnapshotLoop=false 模拟全量未结束窗口
                endSnapshotLoop.set(false);
                Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
                assertEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode),
                        "endSnapshotLoop=false 时不得触发 restartPdkConnector");
                @SuppressWarnings("unchecked")
                List<String> pendingNew = (List<String>) ReflectionTestUtils.getField(srcNode, "newTables");
                assertTrue(pendingNew != null && pendingNew.contains(tMid), "新表必须先暂存进 newTables 等待本轮 doSnapshot 并入");

                // 模拟当轮 doSnapshot(new ArrayList<>()) 在循环末尾消费 newTables 并置 endSnapshotLoop=true
                Method doSnapshot = HazelcastSourcePdkDataNode.class.getDeclaredMethod("doSnapshot", List.class);
                doSnapshot.setAccessible(true);
                doSnapshot.invoke(srcNode, new java.util.ArrayList<String>());
                assertTrue(endSnapshotLoop.get(), "消费完 newTables 后 endSnapshotLoop 应置回 true");
                EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tMid, "id", 77, Map.of("name", "mid_snap"), Duration.ofSeconds(45));
            } finally {
                endSnapshotLoop.set(true);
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
    @DisplayName("ENG-04.2-03 missingTableNames 建后瞬删容错不中断任务")
    void eng04_2_03_missingTableDroppedBeforeDiscoverIgnored() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a03");
        String prefix = "a03_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tGone = prefix + "_gone";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04203-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tGone));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tGone));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            String assocBefore = Stage7ADynTableSupport.extractAssociateId(srcNode);

            pair.sourceJdbc().execute("CREATE TABLE \"" + tGone + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            Stage7ADynTableSupport.triggerMonitorScanOnly(Stage7ADynTableSupport.getTableMonitor(srcNode), srcNode.getConnectorNode());
            pair.sourceJdbc().execute("DROP TABLE \"" + tGone + "\"");
            Stage7ADynTableSupport.triggerHandleTableMonitorResult(srcNode);

            assertEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode), "loadedTableNames 为空不得重启连接器");
            assertFalse(pair.targetJdbc().tableExists(tGone));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (1, 'alive')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 1, Map.of("name", "alive"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-04 动态新增无主键表在 ADD_HASH 模式下自动补 _no_pk_hash 虚拟列")
    void eng04_2_04_dynamicAddNoPkTableAddsHashAndChecksIncompleteKeys() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a04");
        String prefix = "a04_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tNoPk = prefix + "_nopk";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04204-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage7ADynTableSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage7ADynTableSupport.pgPassword(pair.targetSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tNoPk));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tNoPk));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (code VARCHAR(64), val VARCHAR(64))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + tBase + "\" REPLICA IDENTITY FULL");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            TaskDtoBuilder.configureTargetWrite(task, null, "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(tBase, Stage7ADynTableSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            // 先建空表并扫表建好目标表进 CDC，再执行 I/U/D（避免旧 LSN WAL 重放导致无唯一索引目标表双插）
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNoPk + "\" (code VARCHAR(64), val VARCHAR(64))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + tNoPk + "\" REPLICA IDENTITY FULL");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                    () -> {
                        try {
                            return pair.targetJdbc().tableExists(tNoPk)
                                    && Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId)
                                    .contains("Starting incremental sync using database log parser");
                        } catch (Exception e) {
                            return false;
                        }
                    },
                    "等待动态新增无主键表建表完成并进入 CDC");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNoPk + "\" VALUES ('k1', 'v1')");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNoPk, "code", "k1", Map.of("val", "v1"), Duration.ofSeconds(60));
            String hash = String.valueOf(Stage7ADynTableSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, tNoPk, "code")
                    .get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage7ADynTableSupport.MD5_HEX_32.matcher(hash).matches(), "必须自动生成 32 位 MD5 _no_pk_hash，实际=" + hash);

            pair.sourceJdbc().execute("UPDATE \"" + tNoPk + "\" SET val='v2' WHERE code='k1'");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNoPk, "code", "k1", Map.of("val", "v2"), Duration.ofSeconds(45));
            assertEquals(1L, pair.targetJdbc().count(tNoPk), "UPDATE 不得产生重复行");
            pair.sourceJdbc().execute("DELETE FROM \"" + tNoPk + "\" WHERE code='k1'");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tNoPk, 0L, Duration.ofSeconds(45));

            // 校验缺失哈希字段更新抛出 HASH_KEYS_INCOMPLETE
            NoPrimaryKeyVirtualField vfield = (NoPrimaryKeyVirtualField) ReflectionTestUtils.getField(srcNode, "noPrimaryKeyVirtualField");
            TapUpdateRecordEvent badUpdate = TapUpdateRecordEvent.create()
                    .table(tNoPk)
                    .before(new LinkedHashMap<>(Map.of("code", "k1")))
                    .after(new LinkedHashMap<>(Map.of("code", "k1", "val", "v3")));
            com.tapdata.tm.commons.exception.NoPrimaryKeyException ex = assertThrows(
                    com.tapdata.tm.commons.exception.NoPrimaryKeyException.class, () -> vfield.addHashValue(badUpdate));
            assertTrue(ex.getCause() instanceof TapCodeException, "内层 cause 应为 TapCodeException，实际=" + ex.getCause());
            assertEquals(NoPrimaryKeyVirtualFieldExCode_42.HASH_KEYS_INCOMPLETE, ((TapCodeException) ex.getCause()).getCode());
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-05 正则选表叠加 NoPrimaryKeyTableSelectType 动态加表筛选")
    void eng04_2_05_expressionWithHasKeysAndNoKeysFiltering() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a05");
        String prefix = "a05_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tPk = prefix + "_pk";
        String tUk = prefix + "_uk";
        String tNone = prefix + "_none";
        String nkPrefix = "a05nk_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String nkBase = nkPrefix + "_base";
        String nkPk = nkPrefix + "_pk";
        String nkUk = nkPrefix + "_uk";
        String nkNone = nkPrefix + "_none";
        String taskId = harness.newObjectIdHex();
        String nkTaskId = harness.newObjectIdHex();
        String srcNodeId = "pg04205-src-" + taskId.substring(16);
        String nkSrcNodeId = "pg04205nk-src-" + nkTaskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tPk, tUk, tNone, nkBase, nkPk, nkUk, nkNone));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tPk, tUk, tNone, nkBase, nkPk, nkUk, nkNone));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), nkTaskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(nkTaskId));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.HasKeys);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + tPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNone + "\" (id INT, name VARCHAR(64))");

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            for (String tbl : List.of(tPk, tUk)) {
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                        () -> {
                            try { return pair.targetJdbc().tableExists(tbl); } catch (Exception e) { return false; }
                        }, "HasKeys 策略下目标表必须建表: " + tbl);
            }
            pair.sourceJdbc().execute("INSERT INTO \"" + tPk + "\" VALUES (1, 'pk')");
            pair.sourceJdbc().execute("INSERT INTO \"" + tUk + "\" VALUES (2, 'uk')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tPk, 1L, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tUk, 1L, Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(tNone));
            assertFalse(Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId).contains("table models no longer exist"));
            harness.stopCleanly(taskId);

            // NoKeys 模式对照：仅纯无主键表 nkNone 建表同步，nkPk 与 nkUk 被精确拦截
            pair.sourceJdbc().execute("CREATE TABLE \"" + nkBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto nkTask = buildDynamicTask(nkTaskId, pair, nkSrcNodeId, nkBase, nkPrefix, NoPrimaryKeyTableSelectType.NoKeys);
            startAndWaitCdc(nkTaskId, nkTask, pair, nkSrcNodeId, nkBase, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode nkSrcNode = Stage7ADynTableSupport.awaitSourceNode(nkTaskId, nkSrcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + nkPk + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + nkUk + "\" (id INT, code VARCHAR(64) UNIQUE)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + nkNone + "\" (id INT, name VARCHAR(64))");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(nkSrcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                    () -> {
                        try { return pair.targetJdbc().tableExists(nkNone); } catch (Exception e) { return false; }
                    }, "NoKeys 策略下目标表必须建表: " + nkNone);
            pair.sourceJdbc().execute("INSERT INTO \"" + nkNone + "\" VALUES (3, 'nk_only')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), nkNone, 1L, Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(nkPk), "NoKeys 必须拦截有主键表");
            assertFalse(pair.targetJdbc().tableExists(nkUk), "NoKeys 必须拦截仅唯一索引表");
            assertFalse(Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), nkTaskId).contains("table models no longer exist"));
            harness.stopCleanly(nkTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-06 运行中动态新增表经表改名节点正确建表与写入")
    void eng04_2_06_dynamicAddTableThroughRenameNode() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a06");
        String prefix = "a06_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tNew = prefix + "_new";
        String rBase = "ods_" + tBase;
        String rNew = "ods_" + tNew;
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04206-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), rBase, rNew, tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "it-eng042-06",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(tBase))
                    .addTableRename("ren-06", "ods_", "", "", null)
                    .build();
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (1, 'ren_init')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), rNew, "id", 1, Map.of("name", "ren_init"), Duration.ofSeconds(60));
            pair.sourceJdbc().execute("UPDATE \"" + tNew + "\" SET name='ren_upd' WHERE id=1");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), rNew, "id", 1, Map.of("name", "ren_upd"), Duration.ofSeconds(45));
            pair.sourceJdbc().execute("DELETE FROM \"" + tNew + "\" WHERE id=1");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), rNew, 0L, Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(tNew), "目标库不得创建未改名原表");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-07 动态新增表经处理/Union 节点模型同步与目标建表")
    void eng04_2_07_dynamicAddTableThroughProcessorNode() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a07");
        String prefix = "a07_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tNew = prefix + "_new";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04207-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tNew));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "it-eng042-07",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(tBase))
                    .addStandardJs("js-07", "record.name = String(record.name || '') + '_js'; return record;")
                    .build();
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (1, 'proc_new')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tNew, "id", 1,
                    Map.of("name", "proc_new_js"), Duration.ofSeconds(60));
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (2, 'base_alive')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 2,
                    Map.of("name", "base_alive_js"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-08 CDC 补读 newTables 并发新表被 tableList.clear 误清空回归")
    void eng04_2_08_concurrentNewTableClearedByTableListAlias() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a08");
        String prefix = "a08_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String tX = prefix + "_x";
        String tY = prefix + "_y";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04208-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase, tX, tY));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase, tX, tY));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            // 启动阶段源 PG 只存在 tBase，彻底避免 TableMonitor 提前扫走 tX/tY 造成假绿
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");

            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(tBase, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            // 仅在 tBase 进 CDC 后才创建源/目标空表与内存模型（绕开启动扫描），并硬断言此时目标 tX/tY 均为 0 行
            pair.sourceJdbc().execute("CREATE TABLE \"" + tX + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tX + "\" VALUES (1, 'x_row')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tY + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tY + "\" VALUES (2, 'y_sentinel')");
            pair.targetJdbc().execute("CREATE TABLE \"" + tX + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.targetJdbc().execute("CREATE TABLE \"" + tY + "\" (id INT PRIMARY KEY, name VARCHAR(64))");

            io.tapdata.schema.TapTableMap<String, TapTable> srcMap = srcNode.getProcessorBaseContext().getTapTableMap();
            io.tapdata.schema.TapTableMap<String, TapTable> tgtMap = findTargetTapTableMap(taskId);
            TapTable txMeta = pgTapTable(tX);
            TapTable tyMeta = pgTapTable(tY);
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
            newTables.add(tX);

            // 使用独立 PG 事务锁阻塞 batchRead(tX)，在阻塞窗口并发向 newTables 追加 tY，然后释放锁验证 tableList.clear() 别名清空后果
            Thread snapThread;
            try (Connection lockConn = DriverManager.getConnection(srcUrl, srcUser, srcPwd)) {
                lockConn.setAutoCommit(false);
                try (Statement st = lockConn.createStatement()) {
                    st.execute("LOCK TABLE \"" + tX + "\" IN ACCESS EXCLUSIVE MODE");
                }
                Method doSnapshot = HazelcastSourcePdkDataNode.class.getDeclaredMethod("doSnapshot", List.class);
                doSnapshot.setAccessible(true);
                snapThread = new Thread(() -> {
                    try {
                        doSnapshot.invoke(srcNode, newTables);
                    } catch (Throwable ignored) {
                    }
                }, "s7a-042-08-snap");
                snapThread.start();
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> hasWaitingQueryOnTable(srcUrl, srcUser, srcPwd, tX),
                        "doSnapshot 应在 PG LOCK TABLE 上等待读取 " + tX);
                newTables.add(tY);
                lockConn.commit();
            }
            snapThread.join(30_000L);
            assertFalse(snapThread.isAlive(), "doSnapshot 线程应已退出");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tX, "id", 1, Map.of("name", "x_row"), Duration.ofSeconds(30));
            // 等待一小段窗口确保 tY 确实未被排空补读（用 tBase 探针屏障行落库替代 sleep）
            pair.sourceJdbc().execute("INSERT INTO \"" + tBase + "\" VALUES (99, 'barrier_08')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tBase, "id", 99, Map.of("name", "barrier_08"), Duration.ofSeconds(30));
            long yCount = pair.targetJdbc().count(tY);

            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#129/ENG-DEF-TBD-7A-03",
                    "HazelcastSourcePdkDataNode#doSnapshot:533-536 在调用方传入 this.newTables 作为 tableList 时，先执行 tableList.clear() 再 addAll(newTables) 导致并发追加的新表 tY 被连带清空漏读",
                    "ENG-DEF-TBD-7A-03 并发追加的新表 " + tY + " 不得被 doSnapshot(newTables) 中的 tableList.clear() 连带清空漏读",
                    () -> assertEquals(1L, yCount,
                            "ENG-DEF-TBD-7A-03 并发追加的新表 " + tY + " 不得被 doSnapshot(newTables) 中的 tableList.clear() 连带清空漏读"));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-09 动态建表事件 snapshotEntireBatchOffset 不可变快照隔离")
    void eng04_2_09_snapshotEntireBatchOffsetIsolation() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a09");
        String prefix = "a09_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04209-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = buildDynamicTask(taskId, pair, srcNodeId, tBase, prefix, NoPrimaryKeyTableSelectType.All);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            com.tapdata.entity.dataflow.SyncProgress sp = (com.tapdata.entity.dataflow.SyncProgress) ReflectionTestUtils.getField(srcNode, "syncProgress");
            BatchOffsetUtil.updateBatchOffset(sp, tBase, "marker_val", com.tapdata.entity.dataflow.TableBatchReadStatus.OVER.name());
            io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset pto =
                    new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset()
                            .table(tBase + "_part")
                            .tableCompleted(false);
            pto.partitionCompleted("p0", 10L);
            @SuppressWarnings("unchecked")
            Map<Object, Object> liveRef = (Map<Object, Object>) sp.getBatchOffsetObj();
            liveRef.put(tBase + "_part", pto);

            Method snapMethod = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("snapshotEntireBatchOffset");
            snapMethod.setAccessible(true);
            Object snapshot = snapMethod.invoke(srcNode);
            assertTrue(snapshot instanceof Map<?, ?>, "snapshotEntireBatchOffset 必须返回 Map 快照");
            @SuppressWarnings("unchecked")
            Map<Object, Object> snapMap = (Map<Object, Object>) snapshot;
            snapMap.put("injected_dirty_key", "dirty_val");
            snapMap.remove(tBase);
            Object snapPtoObj = snapMap.get(tBase + "_part");
            assertTrue(snapPtoObj instanceof io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset,
                    "快照内应保留 PartitionTableOffset 副本");
            io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset snapPto =
                    (io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset) snapPtoObj;
            snapPto.partitionCompleted("p_mutated", 999L);
            snapPto.tableCompleted(true);

            assertTrue(sp.getBatchOffsetObj() instanceof Map<?, ?>);
            Map<?, ?> liveMap = (Map<?, ?>) sp.getBatchOffsetObj();
            assertFalse(liveMap.containsKey("injected_dirty_key"), "修改返回快照不得污染源端 syncProgress.batchOffsetObj");
            assertTrue(liveMap.containsKey(tBase), "移除返回快照键不得影响源端 syncProgress.batchOffsetObj");
            io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset livePto =
                    (io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset) liveMap.get(tBase + "_part");
            assertFalse(livePto.getCompletedPartitions().containsKey("p_mutated"),
                    "修改快照 PartitionTableOffset.completedPartitions 不得污染源端");
            assertEquals(Boolean.FALSE, livePto.getTableCompleted(),
                    "修改快照 PartitionTableOffset.tableCompleted 不得污染源端");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-10 checkDDLFilterPredicate 的 isNotEmpty 写反核查（已于 TAP-13706 修复，验证正反过滤）")
    void eng04_2_10_checkDdlFilterPredicateFixedBehavior() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("a10");
        String prefix = "sync_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tBase = prefix + "_base";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04210-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tBase));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tBase));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tBase + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-" + prefix,
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tBase));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, NoPrimaryKeyTableSelectType.All.name());
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.FILTER, List.of());
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            startAndWaitCdc(taskId, task, pair, srcNodeId, tBase, srcUrl, srcUser, srcPwd);
            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));

            DDLFilter filter = (DDLFilter) ReflectionTestUtils.getField(srcNode, "ddlFilter");
            assertNotNull(filter);

            TapCreateTableEvent nonMatch = new TapCreateTableEvent();
            nonMatch.setTableId("other_t");
            nonMatch.setTable(new TapTable("other_t"));
            assertFalse(Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(srcNode, "checkDDLFilterPredicate", nonMatch)),
                    "TAP-13706 已修复 isEmpty：不匹配正则的表 other_t 必须返回 false");
            assertFalse(filter.test(nonMatch), "DDLConfiguration.FILTER 下不匹配表 other_t 必须被 DDLFilter 拦截");

            TapCreateTableEvent emptyEvent = new TapCreateTableEvent();
            emptyEvent.setTableId("");
            emptyEvent.setTable(new TapTable(""));
            assertFalse(Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(srcNode, "checkDDLFilterPredicate", emptyEvent)),
                    "空表名必须返回 false");

            TapCreateTableEvent match = new TapCreateTableEvent();
            match.setTableId(prefix + "_matched");
            match.setTable(new TapTable(prefix + "_matched"));
            assertTrue(Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(srcNode, "checkDDLFilterPredicate", match)));
            assertTrue(filter.test(match));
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

    private static TapTable pgTapTable(String tableName) {
        TapTable t = Stage7ADynTableSupport.simpleTapTable(tableName, true, false, "table");
        t.getNameFieldMap().get("id").setDataType("integer");
        t.getNameFieldMap().get("name").setDataType("character varying(64)");
        return t;
    }

    private static io.tapdata.schema.TapTableMap<String, TapTable> findTargetTapTableMap(String taskId) {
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
    private static Map<String, Object> copyAttrs(String taskId) {
        Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
        if (doc == null || !(doc.get("attrs") instanceof Map<?, ?> m)) {
            return new HashMap<>();
        }
        return new HashMap<>((Map<String, Object>) m);
    }
}
