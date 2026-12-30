package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.4 PostgreSQL 运行中动态删表、删后重建与停启边界")
class DynamicDropAndRecreatePostgresIT {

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
    @DisplayName("ENG-04.4-01 CDC 运行期动态删源表发 TapDropTableEvent、目标不物理删表且其余表不断流")
    void eng04_4_01_dropSourceTableKeepsTargetTableAndOthersFlowing() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp01");
        String prefix = "drp01_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String t3 = prefix + "_3";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04401-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), t1, t2, t3));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), t1, t2, t3));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            for (String t : List.of(t1, t2, t3)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
                pair.sourceJdbc().execute("INSERT INTO \"" + t + "\" VALUES (1, 'init_" + t + "')");
            }
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-01",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2, t3));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t3, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(t2);
                    },
                    "源删表后 removeTables 必须包含 " + t2);
            assertTrue(pair.targetJdbc().tableExists(t2), "目标 PG 不得物理删除已删源表");
            assertEquals(1L, pair.targetJdbc().count(t2), "目标 PG 已删源表历史数据必须留存");

            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (2, 't1_cdc')");
            pair.sourceJdbc().execute("UPDATE \"" + t1 + "\" SET name='t1_upd' WHERE id=1");
            pair.sourceJdbc().execute("INSERT INTO \"" + t3 + "\" VALUES (2, 't3_cdc')");
            pair.sourceJdbc().execute("DELETE FROM \"" + t3 + "\" WHERE id=1");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 1, Map.of("name", "t1_upd"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 2, Map.of("name", "t1_cdc"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t3, "id", 2, Map.of("name", "t3_cdc"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t3, 1L, Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-02 已删表在途残留 DML 被 enqueue 过滤且多轮扫描不重复发 TapDropTableEvent")
    void eng04_4_02_residualDmlDroppedAndRescanNoDuplicateDrop() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp02");
        String prefix = "drp02_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04402-src-" + taskId.substring(16);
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
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (1, 'old')");
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-02",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(t2);
                    },
                    "t2 应进入 removeTables");

            // 模拟源端残留已删表 t2 的在途 DML 经 enqueue() 投递
            TapInsertRecordEvent residual = TapInsertRecordEvent.create()
                    .table(t2)
                    .after(new LinkedHashMap<>(Map.of("id", 999, "name", "ghost")))
                    .referenceTime(System.currentTimeMillis());
            residual.setTime(System.currentTimeMillis());
            com.tapdata.entity.TapdataEvent wrapped = new com.tapdata.entity.TapdataEvent();
            wrapped.setTapEvent(residual);
            wrapped.setSyncStage(com.tapdata.entity.SyncStage.CDC);
            srcNode.enqueue(wrapped);

            // 先等待首条 TapDropTableEvent 真正抵达目标端记录日志，再执行多轮扫描确认不重复发事件
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId)
                            .contains("Drop table event will be ignored at sink node: " + t2),
                    "首轮删表事件应抵达目标端并记录忽略日志");
            int dropLogsBefore = countOccurrences(Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId),
                    "Drop table event will be ignored at sink node: " + t2);
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (10, 'barrier')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 10, Map.of("name", "barrier"), Duration.ofSeconds(45));

            assertEquals(1L, pair.targetJdbc().count(t2), "已删表残留 DML 必须被 enqueue 丢弃");
            int dropLogsAfter = countOccurrences(Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId),
                    "Drop table event will be ignored at sink node: " + t2);
            assertEquals(dropLogsBefore, dropLogsAfter, "多轮扫描不得重复发送 TapDropTableEvent");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-03 已删表运行期同名重建移出 removeTables 并恢复全量与增量同步")
    void eng04_4_03_recreatedDroppedTableResumesFullAndCdc() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp03");
        String prefix = "drp03_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04403-src-" + taskId.substring(16);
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
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (1, 'old')");
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-03",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(t2);
                    },
                    "t2 应进入 removeTables");

            // 同名重建并写入新初始行
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (20, 'recreated_init')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t2, "id", 20, Map.of("name", "recreated_init"), Duration.ofSeconds(60));
            @SuppressWarnings("unchecked")
            List<String> removedAfter = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
            assertFalse(removedAfter != null && removedAfter.contains(t2), "重建后 t2 必须移出 removeTables");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (21, 'recreated_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t2, "id", 21, Map.of("name", "recreated_cdc"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-04 全量阶段尚未扫描到的表被源库删除，doSnapshot 跳过全量读不报错")
    void eng04_4_04_doSnapshotSkipsRemovedTableWithoutError() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp04");
        String prefix = "drp04_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String tFirst = prefix + "_a_first";
        String tLate = prefix + "_z_late";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04404-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), tFirst, tLate));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), tFirst, tLate));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tFirst + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tFirst + "\" VALUES (1, 'first')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tLate + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tLate + "\" VALUES (2, 'late')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tFirst, tLate));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(tFirst, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(tLate, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            // 复现全量待读表 tLate 已被加入 removeTables 且源表已 DROP 时执行 doSnapshot([tLate])，校验 L517-521 跳过不报错并移出 removeTables
            pair.sourceJdbc().execute("DROP TABLE \"" + tLate + "\"");
            @SuppressWarnings("unchecked")
            List<String> removeTables = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
            removeTables.add(tLate);
            com.tapdata.entity.dataflow.SyncProgress sp = (com.tapdata.entity.dataflow.SyncProgress) ReflectionTestUtils.getField(srcNode, "syncProgress");
            Object savedBatch = sp.getBatchOffsetObj();
            if (savedBatch instanceof Map<?, ?> bm) {
                bm.remove(tLate);
            }
            Method doSnapshot = HazelcastSourcePdkDataNode.class.getDeclaredMethod("doSnapshot", List.class);
            doSnapshot.setAccessible(true);
            doSnapshot.invoke(srcNode, new ArrayList<>(List.of(tLate)));

            assertFalse(removeTables.contains(tLate), "doSnapshot 跳过后必须将表移出 removeTables");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "跳过已删表全量不得报错");
            pair.sourceJdbc().execute("INSERT INTO \"" + tFirst + "\" VALUES (2, 'after_skip')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tFirst, "id", 2, Map.of("name", "after_skip"), Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-05 删表后再动态增表触发重启时 excludeRemoveTable 剔除已删表不重回 CDC 白名单")
    void eng04_4_05_excludeRemoveTableFiltersDroppedOnRestart() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp05");
        String prefix = "drp05_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String t4 = prefix + "_4";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04405-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), t1, t2, t4));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), t1, t2, t4));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-05",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(t2);
                    },
                    "t2 应进入 removeTables");

            // 再动态新增 t4 触发 restartPdkConnector()
            pair.sourceJdbc().execute("CREATE TABLE \"" + t4 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t4 + "\" VALUES (4, 't4_init')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t4, "id", 4, Map.of("name", "t4_init"), Duration.ofSeconds(60));

            // 直接断言 excludeRemoveTable 将已删表 t2 从候选列表剔除
            List<String> candidates = new ArrayList<>(List.of(t1, t2, t4));
            Method excludeRemoveTable = HazelcastSourcePdkDataNode.class.getDeclaredMethod("excludeRemoveTable", List.class);
            excludeRemoveTable.setAccessible(true);
            excludeRemoveTable.invoke(srcNode, candidates);
            assertEquals(List.of(t1, t4), candidates, "excludeRemoveTable 必须剔除已删表 " + t2);

            pair.sourceJdbc().execute("INSERT INTO \"" + t4 + "\" VALUES (5, 't4_cdc')");
            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (1, 't1_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t4, "id", 5, Map.of("name", "t4_cdc"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 1, Map.of("name", "t1_cdc"), Duration.ofSeconds(45));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-06 动态删表与重建叠加 TableRename 改名节点清除 innerTableCacheMap 路由不串表")
    void eng04_4_06_dropAndRecreateWithTableRenameClearsCache() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp06");
        String prefix = "drp06_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String odsT1 = "ods_" + t1;
        String odsT2 = "ods_" + t2;
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04406-src-" + taskId.substring(16);
        String srcUrl = Stage7ADynTableSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage7ADynTableSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage7ADynTableSupport.pgPassword(pair.sourceSpec());

        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.targetJdbc(), odsT1, odsT2, t1, t2));
        cleanup.register(() -> Stage7ADynTableSupport.dropPgTablesStrict(pair.sourceJdbc(), t1, t2));
        cleanup.register(() -> Stage7ADynTableSupport.cleanupPgSlotsForTaskStrict(pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (1, 'old')");

            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "it-eng044-06",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2))
                    .addTableRename("rename-node", "ods_", "", "", null)
                    .build();
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), odsT2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId)
                            .contains("Drop table event will be ignored at sink node: " + odsT2),
                    "TapDropTableEvent 经 TableRename 节点后应输出 " + odsT2);
            assertTrue(pair.targetJdbc().tableExists(odsT2), "目标改名表不得被物理删除");

            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (2, 'rebuilt')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), odsT2, "id", 2, Map.of("name", "rebuilt"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(t2), "重建后数据必须路由至 ods_ 改名表，不得串表");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-07 动态删表与重建（含新列）叠加字段改名与 JS 加工节点元数据无缝重推演")
    void eng04_4_07_dropAndRecreateWithNewColumnAndFieldRenameJs() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp07");
        String prefix = "drp07_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04407-src-" + taskId.substring(16);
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
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (1, 'init')");

            Operation globalOp = new Operation();
            globalOp.setPrefix("f_");
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "it-eng044-07",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2))
                    .addMigrateFieldRename("fr-node", globalOp, new ArrayList<TableFieldInfo>())
                    .addStandardJs("js-node", "record.derived = String(record.f_name || '') + '_js'; return record;")
                    .build();
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t2, "f_id", 1,
                    Map.of("f_name", "init", "derived", "init_js"), Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(t2);
                    },
                    "t2 应进入 removeTables");

            // 重建 t2 并新增列 ext_col
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64), ext_col VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (2, 'newv', 'ext_val')");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(250),
                    () -> {
                        String d = Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId);
                        return (d.contains("15019") && d.contains("f_ext_col"))
                                || targetHasNewColRow(pair.targetJdbc(), t2, 2, "ext_val");
                    },
                    "等待重建带新列 ext_col 触发预期缺陷 15019 或修复后落库成功");
            String diag = Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId);
            assertFalse(diag.contains("11011"), "不得抛 GET_NODE_METADATA_BY_TABLE_NAME_FAILED(11011)");
            io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#131/ENG-DEF-TBD-7A-05",
                    "HazelcastTargetPdkDataNode#executeCreateTableFunction 在动态删表后重建同名新列时因目标物理表仍存在直接跳过，不补齐新增列 f_ext_col，导致 writeRecord 报 15019（column does not exist）并陷入重试",
                    "ENG-DEF-TBD-7A-05 重建带新列表 " + t2 + " 因目标物理表已存在未补列 f_ext_col 报 15019",
                    () -> {
                        if (diag.contains("15019") && diag.contains("column \"f_ext_col\" of relation \"" + t2 + "\" does not exist")) {
                            org.junit.jupiter.api.Assertions.fail(
                                    "ENG-DEF-TBD-7A-05 重建带新列表 " + t2 + " 因目标物理表已存在未补列 f_ext_col 报 15019");
                        }
                        EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t2, "f_id", 2,
                                Map.of("f_name", "newv", "f_ext_col", "ext_val", "derived", "newv_js"), Duration.ofSeconds(45));
                    });
            harness.stopIfRunning(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.4-08 动态删表后任务停机再重启边界：存活表断点续传且不因源缺已删表启动失败")
    void eng04_4_08_stopAndRestartAfterDynamicDropContinuesAliveTables() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("drp08");
        String prefix = "drp08_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String t1 = prefix + "_1";
        String t2 = prefix + "_2";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "pg04408-src-" + taskId.substring(16);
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
            pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (1, 't1_init')");
            pair.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (1, 't2_hist')");

            TaskDto task1 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-08-r1",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
            TaskDtoBuilder.configureDynamicExpressionTable(task1, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task1, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task1);
            TaskFixture.prepareCustom(harness.runtime(), task1, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(
                            TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(t2, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task1);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage7ADynTableSupport.awaitPgSlotForTask(harness.tm(), taskId, srcUrl, srcUser, srcPwd, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t2, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + t2 + "\"");
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> {
                        @SuppressWarnings("unchecked")
                        List<String> removed = (List<String>) ReflectionTestUtils.getField(srcNode, "removeTables");
                        return removed != null && removed.contains(t2);
                    },
                    "t2 应进入 removeTables");
            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (10, 'lsn_seed')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 10, Map.of("name", "lsn_seed"), Duration.ofSeconds(45));
            Long lsnBefore = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    v -> v != null, "停机前 PG streamOffset LSN 不得为 null");
            harness.stopCleanly(taskId);

            // 抓取真实 syncProgress，且源库缺失 t2、停机窗对存活表 t1 写入
            Map<String, Object> savedDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            @SuppressWarnings("unchecked")
            Map<String, Object> savedAttrs = savedDoc != null && savedDoc.get("attrs") instanceof Map<?, ?> m
                    ? new HashMap<>((Map<String, Object>) m) : new HashMap<>();
            pair.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (2, 't1_gap')");

            TaskDto task2 = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng044-08-r2",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1));
            TaskDtoBuilder.configureDynamicExpressionTable(task2, "^" + prefix + "_.*", true, "All");
            task2.setAttrs(savedAttrs);
            Stage7ADynTableSupport.isolateSourceNodeId(task2, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task2);
            TaskFixture.prepareCustom(harness.runtime(), task2, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(t1, Stage7ADynTableSupport.pgIntPkFields()))));
            harness.trackTask(taskId);
            try (io.tapdata.testsupport.LogCapture r2Logs = io.tapdata.testsupport.LogCapture.startByNames(
                    "io.tapdata.flow.engine.V2.node.hazelcast.data.pdk", "job-file-log-" + taskId)) {
                harness.runtime().submitTask(task2);
                harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
                ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250),
                        () -> r2Logs.contains("Starting incremental sync using database log parser"),
                        "ENG-04.4-08 r2 应跳过全量并恢复增量读取");
            }
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), t1, "id", 2, Map.of("name", "t1_gap"), Duration.ofSeconds(45));
            assertEquals(1L, pair.targetJdbc().count(t2), "重启后目标 PG 应保留 t2 历史数据");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "不得因源缺失 t2 启动失败");
            Long lsnAfter = ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> EngineFeatureHarness.extractPgStreamLsn(harness.tm(), taskId, srcNodeId, TaskDtoBuilder.TARGET_NODE_ID),
                    v -> v != null && v > lsnBefore,
                    "重启消费停机窗增量后 LSN 必须严格前移，lsnBefore=" + lsnBefore);
            assertNotNull(lsnBefore);
            assertNotNull(lsnAfter);
            assertTrue(lsnAfter > lsnBefore, "重启后 LSN 必须严格前移: " + lsnBefore + " -> " + lsnAfter);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static boolean targetHasNewColRow(
            DirectDbVerifiers.DirectJdbcVerifier jdbc, String table, int id, String expectedExt) {
        try {
            Map<String, Object> row = jdbc.queryRowByPk(table, "f_id", id);
            return row != null && expectedExt.equals(String.valueOf(row.get("f_ext_col")));
        } catch (Exception e) {
            return false;
        }
    }

    private static int countOccurrences(String text, String sub) {
        if (text == null || sub == null || sub.isEmpty()) {
            return 0;
        }
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(sub, idx)) >= 0) {
            count++;
            idx += sub.length();
        }
        return count;
    }
}
