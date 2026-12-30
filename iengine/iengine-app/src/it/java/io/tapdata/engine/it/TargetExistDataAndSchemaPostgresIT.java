package io.tapdata.engine.it;

import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.task.ExistsDataProcessEnum;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.engine.it.fakepdk.Stage6CWritePolicyPdkConnector;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.schema.TapTableMap;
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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.2] 目标已有数据三策略、哨兵存活、物理列序与索引同步（PostgreSQL）")
class TargetExistDataAndSchemaPostgresIT {

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.open();
        Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-04-03 目标已有数据处理首次全量三策略：dropTable 删重建 / removeData 清表 / keepData 保留合并")
    void shouldApplyDropRemoveAndKeepDataOnFirstFullSync() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) dropTable: 删旧表重建（旧扩展列 legacy_col 消失，哨兵 -1 消失，新行写入）
            EngineFeatureHarness.DbPair dropPair = h.postgresToPostgres("ex_drop");
            String tDrop = dropPair.table();
            String dropTaskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(dropPair.sourceJdbc(), h.tm(), dropTaskId));
            cleanup.register(() -> h.stopIfRunning(dropTaskId));
            dropPair.sourceJdbc().execute("CREATE TABLE \"" + tDrop + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            dropPair.sourceJdbc().execute("INSERT INTO \"" + tDrop + "\" VALUES (1, 'n1')");
            dropPair.targetJdbc().execute("CREATE TABLE \"" + tDrop + "\" (id INT PRIMARY KEY, name VARCHAR(128), legacy_col VARCHAR(32))");
            dropPair.targetJdbc().execute("INSERT INTO \"" + tDrop + "\" VALUES (-1, 'sentinel', 'old')");

            TaskDto dropTask = TaskDtoBuilder.buildFullSyncTask(dropTaskId, "s6c-04-03-drop",
                    dropPair.sourceSpec().id, dropPair.targetSpec().id, List.of(tDrop));
            TaskDtoBuilder.configureTargetWrite(dropTask, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dropTask, List.of(dropPair.sourceSpec(), dropPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tDrop, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(dropTask);
            h.trackTask(dropTaskId);
            h.runtime().awaitTaskStatus(dropTaskId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, dropPair.targetJdbc().count(tDrop));
            assertNull(dropPair.targetJdbc().queryRowByPk(tDrop, "id", -1), "dropTable 必须清除旧哨兵行");
            assertFalse(dropPair.targetJdbc().columnOrder(tDrop).contains("legacy_col"), "dropTable 必须删旧结构按新模型重建");

            // 2) removeData: 保留原表结构（legacy_col 仍在），仅清空旧哨兵行并写入新行
            EngineFeatureHarness.DbPair rmPair = h.postgresToPostgres("ex_rm");
            String tRm = rmPair.table();
            String rmTaskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(rmPair.sourceJdbc(), h.tm(), rmTaskId));
            cleanup.register(() -> h.stopIfRunning(rmTaskId));
            rmPair.sourceJdbc().execute("CREATE TABLE \"" + tRm + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            rmPair.sourceJdbc().execute("INSERT INTO \"" + tRm + "\" VALUES (1, 'n1')");
            rmPair.targetJdbc().execute("CREATE TABLE \"" + tRm + "\" (id INT PRIMARY KEY, name VARCHAR(128), legacy_col VARCHAR(32))");
            rmPair.targetJdbc().execute("INSERT INTO \"" + tRm + "\" VALUES (-1, 'sentinel', 'old')");

            TaskDto rmTask = TaskDtoBuilder.buildFullSyncTask(rmTaskId, "s6c-04-03-rm",
                    rmPair.sourceSpec().id, rmPair.targetSpec().id, List.of(tRm));
            TaskDtoBuilder.configureTargetWrite(rmTask, "removeData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), rmTask, List.of(rmPair.sourceSpec(), rmPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tRm, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(rmTask);
            h.trackTask(rmTaskId);
            h.runtime().awaitTaskStatus(rmTaskId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, rmPair.targetJdbc().count(tRm));
            assertNull(rmPair.targetJdbc().queryRowByPk(tRm, "id", -1), "removeData 必须清空旧哨兵行");
            assertTrue(rmPair.targetJdbc().columnOrder(tRm).contains("legacy_col"), "removeData 必须保留原表结构");

            // 3) keepData: 保留旧哨兵行并合并新行
            EngineFeatureHarness.DbPair keepPair = h.postgresToPostgres("ex_keep");
            String tKeep = keepPair.table();
            String keepTaskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(keepPair.sourceJdbc(), h.tm(), keepTaskId));
            cleanup.register(() -> h.stopIfRunning(keepTaskId));
            keepPair.sourceJdbc().execute("CREATE TABLE \"" + tKeep + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            keepPair.sourceJdbc().execute("INSERT INTO \"" + tKeep + "\" VALUES (1, 'n1')");
            keepPair.targetJdbc().execute("CREATE TABLE \"" + tKeep + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            keepPair.targetJdbc().execute("INSERT INTO \"" + tKeep + "\" VALUES (-1, 'sentinel')");

            TaskDto keepTask = TaskDtoBuilder.buildFullSyncTask(keepTaskId, "s6c-04-03-keep",
                    keepPair.sourceSpec().id, keepPair.targetSpec().id, List.of(tKeep));
            TaskDtoBuilder.configureTargetWrite(keepTask, "keepData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), keepTask, List.of(keepPair.sourceSpec(), keepPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tKeep, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(keepTask);
            h.trackTask(keepTaskId);
            h.runtime().awaitTaskStatus(keepTaskId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(2L, keepPair.targetJdbc().count(tKeep));
            assertEquals("sentinel", keepPair.targetJdbc().queryRowByPk(tKeep, "id", -1).get("name"),
                    "keepData 必须保留目标哨兵行");
            assertEquals("n1", keepPair.targetJdbc().queryRowByPk(tKeep, "id", 1).get("name"));
        }
    }

    @Test
    @DisplayName("ENG-04-04 dropTable/removeData 在纯增量与续跑重启时绝不误删目标哨兵行")
    void shouldNeverDeleteSentinelOnPureCdcOrRestartWithoutReset() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) 纯增量 + dropTable
            EngineFeatureHarness.DbPair cdcDrop = h.postgresToPostgres("cdc_drop");
            String t1 = cdcDrop.table();
            String task1 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(cdcDrop.sourceJdbc(), h.tm(), task1));
            cleanup.register(() -> h.stopIfRunning(task1));
            cdcDrop.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            cdcDrop.targetJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            cdcDrop.targetJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (-1, 'sentinel_drop')");

            TaskDto dto1 = TaskDtoBuilder.buildPureCdcTask(task1, "s6c-04-04-cdc-drop",
                    cdcDrop.sourceSpec().id, cdcDrop.targetSpec().id, List.of(t1));
            TaskDtoBuilder.configureTargetWrite(dto1, "dropTable", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(cdcDrop, dto1, Stage6CWriteSupport.pgIdNameFields(), "src-" + t1);
            cdcDrop.sourceJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (1, 'cdc1')");
            EngineFeatureHarness.awaitRowEquals(cdcDrop.targetJdbc(), t1, "id", 1, Map.of("name", "cdc1"), Duration.ofSeconds(30));
            assertEquals("sentinel_drop", cdcDrop.targetJdbc().queryRowByPk(t1, "id", -1).get("name"),
                    "纯增量配置 dropTable 绝不能删掉哨兵行");
            h.stopCleanly(task1);

            // 2) 纯增量 + removeData
            EngineFeatureHarness.DbPair cdcRm = h.postgresToPostgres("cdc_rm");
            String t2 = cdcRm.table();
            String task2 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(cdcRm.sourceJdbc(), h.tm(), task2));
            cleanup.register(() -> h.stopIfRunning(task2));
            cdcRm.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            cdcRm.targetJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            cdcRm.targetJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (-1, 'sentinel_rm')");

            TaskDto dto2 = TaskDtoBuilder.buildPureCdcTask(task2, "s6c-04-04-cdc-rm",
                    cdcRm.sourceSpec().id, cdcRm.targetSpec().id, List.of(t2));
            TaskDtoBuilder.configureTargetWrite(dto2, "removeData", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(cdcRm, dto2, Stage6CWriteSupport.pgIdNameFields(), "src-" + t2);
            cdcRm.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (2, 'cdc2')");
            EngineFeatureHarness.awaitRowEquals(cdcRm.targetJdbc(), t2, "id", 2, Map.of("name", "cdc2"), Duration.ofSeconds(30));
            assertEquals("sentinel_rm", cdcRm.targetJdbc().queryRowByPk(t2, "id", -1).get("name"),
                    "纯增量配置 removeData 绝不能清空哨兵行");
            h.stopCleanly(task2);

            // 3) 无重置重启（带 syncProgress）+ dropTable
            EngineFeatureHarness.DbPair restartPair = h.postgresToPostgres("rst_drop");
            String t3 = restartPair.table();
            String task3 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(restartPair.sourceJdbc(), h.tm(), task3));
            cleanup.register(() -> h.stopIfRunning(task3));
            restartPair.sourceJdbc().execute("CREATE TABLE \"" + t3 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            restartPair.sourceJdbc().execute("INSERT INTO \"" + t3 + "\" VALUES (1, 'init')");
            TaskDto dto3 = TaskDtoBuilder.buildMigrateTask(task3, "s6c-04-04-restart",
                    restartPair.sourceSpec().id, restartPair.targetSpec().id, List.of(t3));
            TaskDtoBuilder.configureTargetWrite(dto3, "dropTable", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(restartPair, dto3, Stage6CWriteSupport.pgIdNameFields(), "src-" + t3);
            EngineFeatureHarness.awaitRowEquals(restartPair.targetJdbc(), t3, "id", 1, Map.of("name", "init"), Duration.ofSeconds(30));
            // 停机前向目标写入哨兵行，无重置重启后不得误删
            h.stopCleanly(task3);
            restartPair.targetJdbc().execute("INSERT INTO \"" + t3 + "\" VALUES (-1, 'sentinel_restart')");
            Map<String, Object> savedTask = h.tm().findById(EngineRuntime.TASK_COLLECTION, task3);
            assertNotNull(savedTask.get("syncProgress"), "停机后必须存在 syncProgress 以模拟无重置重启");
            long prevReuseCount = Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), task3).stream()
                    .filter(s -> s.contains("Using an existing logical replication slot"))
                    .count();
            java.util.Set<String> task3Slots = Stage6CWriteSupport.extractPgSlotsForTask(h.tm(), task3);
            assertFalse(task3Slots.isEmpty(), "停机前 MonitoringLogs 必须记录任务归属 PG 复制槽");
            String task3Slot = task3Slots.iterator().next();
            h.runtime().resubmitExistingTask(task3);
            h.trackTask(task3);
            h.runtime().awaitTaskStatus(task3, 90, TaskDto.STATUS_RUNNING);
            io.tapdata.testsupport.ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
                boolean logSeen = Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), task3).stream()
                        .filter(s -> s.contains("Using an existing logical replication slot"))
                        .count() > prevReuseCount;
                if (!logSeen) {
                    return false;
                }
                try {
                    java.util.List<Map<String, Object>> rows = restartPair.sourceJdbc().queryRows(
                            "SELECT active FROM pg_replication_slots WHERE slot_name = ?", task3Slot);
                    return !rows.isEmpty() && Boolean.TRUE.equals(rows.get(0).get("active"));
                } catch (java.sql.SQLException e) {
                    return false;
                }
            }, "等待无重置重启后 PG 源连接器复用复制槽 " + task3Slot + " 并变为 active");
            restartPair.sourceJdbc().execute("INSERT INTO \"" + t3 + "\" VALUES (2, 'after_restart')");
            EngineFeatureHarness.awaitRowEquals(restartPair.targetJdbc(), t3, "id", 2, Map.of("name", "after_restart"), Duration.ofSeconds(60));
            assertEquals("sentinel_restart", restartPair.targetJdbc().queryRowByPk(t3, "id", -1).get("name"),
                    "无重置重启（syncProgress 非空）配置 dropTable 绝不能误删哨兵行");
            h.stopCleanly(task3);
        }
    }

    @Test
    @DisplayName("ENG-04-17 目标物理列序写入契约：新建遵循推演列序 / 已有列序倒置不重建按名写")
    void shouldPreserveDeducedOrderOnNewTableAndMapByNameOnReversedExistingTable() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            List<Field> deducedFields = Arrays.asList(
                    pkField("id", 1),
                    TaskFixture.field("col_z", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2),
                    TaskFixture.field("col_a", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 3),
                    TaskFixture.field("col_m", "integer", "{\"type\":8}", false, 4)
            );

            // 1) 新建表：物理列序等于推演序
            EngineFeatureHarness.DbPair newPair = h.postgresToPostgres("ord_new");
            String tNew = newPair.table();
            String taskNew = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(newPair.sourceJdbc(), h.tm(), taskNew));
            cleanup.register(() -> h.stopIfRunning(taskNew));
            newPair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, col_z VARCHAR(64), col_a VARCHAR(64), col_m INT)");
            newPair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (1, 'z1', 'a1', 100)");

            TaskDto dtoNew = TaskDtoBuilder.buildFullSyncTask(taskNew, "s6c-04-17-new",
                    newPair.sourceSpec().id, newPair.targetSpec().id, List.of(tNew));
            TaskDtoBuilder.configureTargetWrite(dtoNew, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoNew, List.of(newPair.sourceSpec(), newPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tNew, deducedFields))));
            h.runtime().submitTask(dtoNew);
            h.trackTask(taskNew);
            h.runtime().awaitTaskStatus(taskNew, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(List.of("id", "col_z", "col_a", "col_m"), newPair.targetJdbc().columnOrder(tNew),
                    "新建目标表物理列序必须严格等于推演序");

            // 2) 已有表列序倒置：不重建表结构，全量+CDC 按名落列零错位
            EngineFeatureHarness.DbPair revPair = h.postgresToPostgres("ord_rev");
            String tRev = revPair.table();
            String taskRev = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(revPair.sourceJdbc(), h.tm(), taskRev));
            cleanup.register(() -> h.stopIfRunning(taskRev));
            revPair.sourceJdbc().execute("CREATE TABLE \"" + tRev + "\" (id INT PRIMARY KEY, col_z VARCHAR(64), col_a VARCHAR(64), col_m INT)");
            revPair.sourceJdbc().execute("INSERT INTO \"" + tRev + "\" VALUES (1, 'z_init', 'a_init', 11)");
            revPair.targetJdbc().execute("CREATE TABLE \"" + tRev + "\" (col_m INT, col_a VARCHAR(64), col_z VARCHAR(64), id INT PRIMARY KEY)");

            TaskDto dtoRev = TaskDtoBuilder.buildMigrateTask(taskRev, "s6c-04-17-rev",
                    revPair.sourceSpec().id, revPair.targetSpec().id, List.of(tRev));
            TaskDtoBuilder.configureTargetWrite(dtoRev, "keepData", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(revPair, dtoRev, deducedFields, "src-" + tRev);
            EngineFeatureHarness.awaitRowEquals(revPair.targetJdbc(), tRev, "id", 1,
                    Map.of("col_z", "z_init", "col_a", "a_init", "col_m", 11), Duration.ofSeconds(30));

            revPair.sourceJdbc().execute("INSERT INTO \"" + tRev + "\" VALUES (2, 'z_cdc', 'a_cdc', 22)");
            EngineFeatureHarness.awaitRowEquals(revPair.targetJdbc(), tRev, "id", 2,
                    Map.of("col_z", "z_cdc", "col_a", "a_cdc", "col_m", 22), Duration.ofSeconds(30));
            assertEquals(List.of("col_m", "col_a", "col_z", "id"), revPair.targetJdbc().columnOrder(tRev),
                    "已有倒置列序目标表不得被重建或更改列序");
            h.stopCleanly(taskRev);
        }
    }

    @Test
    @DisplayName("ENG-07.2-01 existDataProcessMode 缺省/空白时默认回退 keepData 不误删目标存量数据")
    void shouldFallbackToKeepDataWhenExistDataProcessModeNullOrBlank() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // TableNode: null
            runBlankExistModeCase(h, cleanup, true, null, "tn_null");
            // TableNode: blank
            runBlankExistModeCase(h, cleanup, true, "   ", "tn_blank");
            // DatabaseNode: null
            runBlankExistModeCase(h, cleanup, false, null, "db_null");
            // DatabaseNode: blank
            runBlankExistModeCase(h, cleanup, false, "", "db_blank");
        }
    }

    @Test
    @DisplayName("ENG-07.2-02 syncProgress 非空续跑跳过全量 initTargetDB 但 migrate ldpNewTables 仍触发建表")
    void shouldSkipExistingTableButCreateLdpNewTableWhenSyncProgressPresent() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("ldp_new");
            String oldTable = pair.table() + "_old";
            String newTable = pair.table() + "_new";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.sourceJdbc(), oldTable, newTable));
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), oldTable, newTable));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + oldTable + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + newTable + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + newTable + "\" VALUES (10, 'new_row')");
            pair.targetJdbc().execute("CREATE TABLE \"" + oldTable + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("INSERT INTO \"" + oldTable + "\" VALUES (-1, 'old_sentinel')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "s6c-072-02",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(oldTable, newTable));
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + pair.table());
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskDtoBuilder.configureLdpNewTables(task, List.of(newTable));

            DatabaseNode tgtDb = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
            SyncObjects syncObjects = new SyncObjects();
            syncObjects.setType("table");
            LinkedHashMap<String, String> relation = new LinkedHashMap<>();
            relation.put(oldTable, oldTable);
            relation.put(newTable, newTable);
            syncObjects.setTableNameRelation(relation);
            tgtDb.setSyncObjects(List.of(syncObjects));

            // 预置非空 syncProgress（模拟续跑重启）
            Map<String, Object> spMap = new HashMap<>();
            spMap.put("[\"src-" + pair.table() + "\",\"" + TaskDtoBuilder.TARGET_NODE_ID + "\"]",
                    "{\"syncStage\":\"CDC\",\"streamOffset\":\"\"}");
            task.setAttrs(Map.of("syncProgress", spMap));

            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + pair.table(), List.of(
                            TaskFixture.TableModelSpec.table(oldTable, Stage6CWriteSupport.pgIdNameFields()),
                            TaskFixture.TableModelSpec.table(newTable, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            assertTrue(pair.targetJdbc().tableExists(newTable),
                    "syncProgress 非空时 ldpNewTables 匹配的新表仍必须自动创建");
            assertEquals("old_sentinel", pair.targetJdbc().queryRowByPk(oldTable, "id", -1).get("name"),
                    "syncProgress 非空时旧表必须跳过 dropTable/createTable，哨兵行存活");

            pair.sourceJdbc().execute("INSERT INTO \"" + newTable + "\" VALUES (11, 'new_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newTable, "id", 11, Map.of("name", "new_cdc"), Duration.ofSeconds(30));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.2-03 建表/删表/清表异常精准错误码暴露：15002 / 15004 / 15006")
    void shouldExposePreciseErrorCodes15002And15004And15006() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 15002: tapTable == null
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("ex_codes");
            String table = pair.table();
            String childTable = table + "_fk_child";
            String taskNull = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), childTable, table));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskNull));
            cleanup.register(() -> h.stopIfRunning(taskNull));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + childTable + "\" (cid INT PRIMARY KEY, pid INT REFERENCES \"" + table + "\"(id))");
            pair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'p1')");
            pair.targetJdbc().execute("INSERT INTO \"" + childTable + "\" VALUES (10, 1)");

            TaskDto baseDto = TaskDtoBuilder.buildPureCdcTask(taskNull, "s6c-072-03-15002",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            h.prepareAndStartCdc(pair, baseDto, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(h.runtime(), taskNull, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode, "应能定位运行中 HazelcastTargetPdkDataNode");
            Method createTblMethod = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "createTable", TapTableMap.class, io.tapdata.aspect.TableInitFuncAspect.class,
                    Node.class, ExistsDataProcessEnum.class, String.class, boolean.class);
            createTblMethod.setAccessible(true);
            InvocationTargetException invEx = assertThrows(InvocationTargetException.class, () ->
                    createTblMethod.invoke(targetNode, targetNode.getDataProcessorContext().getTapTableMap(),
                            null, targetNode.getNode(), ExistsDataProcessEnum.KEEP_DATE, "non_existent_table_xyz", true));
            h.stopCleanly(taskNull);

            // 15004: 无表所有权/DROP 权限执行 dropTable 失败（注：PG connector 默认 DROP TABLE ... CASCADE，外键引用不会阻断）
            String noDropUser = "it_s6c_nodrop_" + java.util.UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            String noDropPass = "ItNoDrop!123";
            cleanup.register(() -> Stage6CWriteSupport.dropPgRoleStrict(pair.targetJdbc(), noDropUser));
            cleanup.register(() -> pair.targetJdbc().setWritePrivilege(noDropUser, table, true));
            pair.targetJdbc().createReadOnlyUserForObject(noDropUser, noDropPass, table);
            pair.targetJdbc().setWritePrivilege(noDropUser, table, true);
            Map<String, Object> limitedCfg = new LinkedHashMap<>(pair.targetSpec().config);
            limitedCfg.put("user", noDropUser);
            limitedCfg.put("password", noDropPass);
            TaskFixture.ConnSpec noDropTarget = new TaskFixture.ConnSpec()
                    .id(h.newObjectIdHex())
                    .name("pg-nodrop-" + table)
                    .connectionType("source_target")
                    .databaseType(pair.targetSpec().databaseType)
                    .pdkHash(pair.targetSpec().pdkHash)
                    .pdkType(pair.targetSpec().pdkType)
                    .config(limitedCfg);

            String taskDropErr = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskDropErr));
            cleanup.register(() -> h.stopIfRunning(taskDropErr));
            TaskDto dropErrDto = TaskDtoBuilder.buildFullSyncTask(taskDropErr, "s6c-072-03-15004",
                    pair.sourceSpec().id, noDropTarget.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(dropErrDto, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dropErrDto, List.of(pair.sourceSpec(), noDropTarget),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(dropErrDto);
            h.trackTask(taskDropErr);
            h.awaitTaskError(taskDropErr, 60);
            String dropErrs = String.valueOf(h.awaitErrorEvents(taskDropErr, Duration.ofSeconds(15)))
                    + h.tm().getMonitoringLogs(taskDropErr);
            assertTrue(dropErrs.contains(TaskTargetProcessorExCode_15.DROP_TABLE_FAILED) && dropErrs.contains(table),
                    "dropTable 无权限必须暴露 15004 与表名，实际=" + dropErrs);

            // 15006: 外键引用（默认 cascadeTruncate=false）导致 clearData 失败
            String taskClearErr = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskClearErr));
            cleanup.register(() -> h.stopIfRunning(taskClearErr));
            TaskDto clearErrDto = TaskDtoBuilder.buildFullSyncTask(taskClearErr, "s6c-072-03-15006",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(clearErrDto, "removeData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), clearErrDto, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(clearErrDto);
            h.trackTask(taskClearErr);
            h.awaitTaskError(taskClearErr, 60);
            String clearErrs = String.valueOf(h.awaitErrorEvents(taskClearErr, Duration.ofSeconds(15)))
                    + h.tm().getMonitoringLogs(taskClearErr);
            assertTrue(clearErrs.contains(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED) && clearErrs.contains(table),
                    "clearData 被外键引用阻塞必须暴露 15006 与表名，实际=" + clearErrs);

            // 15002 缺陷实证：HazelcastTargetPdkDataNode#createTable(270) 在判空 tapTable==null 前调用 getUpdateConditionFields -> NPE
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#143/ENG-DEF-TBD-6C-07",
                    "HazelcastTargetPdkDataNode#createTable 在判空 tapTable==null 之前调用 getUpdateConditionFields(node, tapTable)，导致 DatabaseNode 下直接抛 NPE 而无法抛出 15002",
                    "java.lang.NullPointerException",
                    () -> {
                        if (!(invEx.getCause() instanceof TapCodeException nullTblEx)) {
                            throw new AssertionError("15002 未触发，实际抛出 " + invEx.getCause());
                        }
                        assertEquals(TaskTargetProcessorExCode_15.INIT_TARGET_TABLE_TAP_TABLE_NULL, nullTblEx.getCode());
                        assertTrue(String.valueOf(nullTblEx.getDynamicDescriptionParameters()).contains("non_existent_table_xyz"));
                    });
        }
    }

    @Test
    @DisplayName("ENG-07.2-04 discoverTargetPhysicalFields 缓存物理列类型驱动 fromTapValue 且不篡改逻辑模型")
    void shouldDiscoverPhysicalFieldsWithoutMutatingLogicalModel() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("disc_phy");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            // 目标表列序倒置且 name 为 TEXT（与逻辑模型 varchar(64) 不同）
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (name TEXT, id INT PRIMARY KEY)");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            @SuppressWarnings("unchecked")
            Map<String, Map<String, TapField>> discovered =
                    (Map<String, Map<String, TapField>>) ReflectionTestUtils.getField(targetNode, "discoveredTargetFieldMaps");
            assertNotNull(discovered);
            assertTrue(discovered.containsKey(table), "init 后 discoveredTargetFieldMaps 必须缓存目标物理表字段");
            Map<String, TapField> physicalMap = discovered.get(table);
            assertEquals("text", physicalMap.get("name").getDataType().toLowerCase(),
                    "discoveredTargetFieldMaps 应反映 PG 目标物理类型 text");

            // 逻辑模型 TapTableMap 未被原地篡改
            TapTable logicalTable = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            assertEquals("character varying(128)", logicalTable.getNameFieldMap().get("name").getDataType(),
                    "逻辑模型字段类型绝不能被 discoverTargetPhysicalFields 原地篡改");

            Method targetFieldMapMethod = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "targetFieldMapForFromTapValue", String.class, Map.class);
            targetFieldMapMethod.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<String, TapField> merged = (Map<String, TapField>) targetFieldMapMethod.invoke(
                    targetNode, table, logicalTable.getNameFieldMap());
            assertEquals("text", merged.get("name").getDataType().toLowerCase(),
                    "targetFieldMapForFromTapValue 必须用物理字段元数据覆盖逻辑字段");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.2-05 目标 writeDDL 成功后按字段或按表精确失效 discoveredTargetFieldMaps 缓存")
    void shouldInvalidateDiscoveredTargetFieldsCacheOnWriteDdl() throws Exception {
        try (WriteEndpoint tgtEp = WriteEndpoint.create("s6c_072_05")) {
            String table = h.uniqueTable("inv_ddl");
            tgtEp.withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_072_05").withDefaultTable(table);
            h.onClose(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-05", srcSpec.id, tgtSpec.id, List.of(table));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(
                            TaskFixture.field("id", "INT", "{\"type\":8}", true, 1),
                            TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2))))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            @SuppressWarnings("unchecked")
            Map<String, Map<String, TapField>> discovered =
                    (Map<String, Map<String, TapField>>) ReflectionTestUtils.getField(targetNode, "discoveredTargetFieldMaps");
            Method writeDdl = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeDDL", List.class);
            writeDdl.setAccessible(true);

            // 1) TapNewFieldEvent 精确失效新增字段
            seedDiscoveredCache(discovered, table, "id", "name", "col_new");
            TapTable model = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            model.add(new TapField("col_new", "STRING"));
            TapNewFieldEvent newFieldEv = new TapNewFieldEvent();
            newFieldEv.setTableId(table);
            newFieldEv.setNewFields(List.of(new TapField("col_new", "STRING")));
            writeDdl.invoke(targetNode, List.of(newFieldEv));
            assertFalse(discovered.get(table).containsKey("col_new"));
            assertTrue(discovered.get(table).containsKey("name"));

            // 2) TapAlterFieldAttributesEvent 失效目标字段
            seedDiscoveredCache(discovered, table, "id", "name");
            TapAlterFieldAttributesEvent attrEv = new TapAlterFieldAttributesEvent();
            attrEv.setTableId(table);
            attrEv.setFieldName("name");
            attrEv.setDataTypeChange(new ValueChange<>("STRING", "STRING"));
            writeDdl.invoke(targetNode, List.of(attrEv));
            assertFalse(discovered.get(table).containsKey("name"));
            assertTrue(discovered.get(table).containsKey("id"));

            // 3) TapAlterFieldNameEvent 失效前后双列名
            seedDiscoveredCache(discovered, table, "id", "old_col", "new_col");
            TapAlterFieldNameEvent renameEv = new TapAlterFieldNameEvent();
            renameEv.setTableId(table);
            renameEv.setNameChange(new ValueChange<>("old_col", "new_col"));
            writeDdl.invoke(targetNode, List.of(renameEv));
            assertFalse(discovered.get(table).containsKey("old_col"));
            assertFalse(discovered.get(table).containsKey("new_col"));
            assertTrue(discovered.get(table).containsKey("id"));

            // 4) TapDropFieldEvent 失效删除字段
            seedDiscoveredCache(discovered, table, "id", "drop_col");
            TapDropFieldEvent dropEv = new TapDropFieldEvent();
            dropEv.setTableId(table);
            dropEv.setFieldName("drop_col");
            writeDdl.invoke(targetNode, List.of(dropEv));
            assertFalse(discovered.get(table).containsKey("drop_col"));
            assertTrue(discovered.get(table).containsKey("id"));

            // 5) 跳过建表不失效整表缓存
            seedDiscoveredCache(discovered, table, "id", "name");
            TapCreateTableEvent skipCreate = new TapCreateTableEvent();
            skipCreate.setTableId(table);
            skipCreate.setTable(model);
            skipCreate.addInfo("SKIP_TARGET_CREATE_TABLE", true);
            writeDdl.invoke(targetNode, List.of(skipCreate));
            assertTrue(discovered.containsKey(table), "跳过建表事件不得失效整表物理字段缓存");

            // 6) 非跳过 TapCreateTableEvent 整表失效
            TapCreateTableEvent realCreate = new TapCreateTableEvent();
            realCreate.setTableId(table);
            realCreate.setTable(model);
            writeDdl.invoke(targetNode, List.of(realCreate));
            assertFalse(discovered.containsKey(table), "非跳过 TapCreateTableEvent 必须清除整表缓存");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.2-06 createTargetIndex 跳过与降级边界：appendWrite、超 16 列与 uniqueIndexEnable=false")
    void shouldSkipOrDowngradeCreateTargetIndexAtBoundaries() throws Exception {
        try (WriteEndpoint tgtEp = WriteEndpoint.create("s6c_072_06")) {
            String table = h.uniqueTable("crt_idx");
            tgtEp.withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_072_06").withDefaultTable(table);
            h.onClose(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-06", srcSpec.id, tgtSpec.id, List.of(table));
            Field fakeId1 = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
            fakeId1.setPrimaryKeyPosition(1);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(
                            fakeId1,
                            TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2))))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            TapTable tapTable = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            Method createTargetIdx = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "createTargetIndex", List.class, boolean.class, String.class, TapTable.class, boolean.class, List.class);
            createTargetIdx.setAccessible(true);

            // 1) appendWrite 直接 return 不建索引
            ReflectionTestUtils.setField(targetNode, "writeStrategy", "appendWrite");
            createTargetIdx.invoke(targetNode, List.of("name"), true, table, tapTable, true, null);
            assertTrue(tgtEp.createdIndexes().isEmpty(), "appendWrite 不得创建目标索引");

            // 2) 超 16 列仅 warn 不建索引
            ReflectionTestUtils.setField(targetNode, "writeStrategy", "updateOrInsert");
            List<String> seventeen = new ArrayList<>();
            for (int i = 1; i <= 17; i++) {
                seventeen.add("c" + i);
            }
            createTargetIdx.invoke(targetNode, seventeen, true, table, tapTable, true, null);
            assertTrue(tgtEp.createdIndexes().isEmpty(), "超过 MAX_INDEX_FIELDS_COUNT(16) 不得自动创建索引");

            // 3) 新建表且 updateConditionFields 等于主键集合时跳过重复建索引
            createTargetIdx.invoke(targetNode, List.of("id"), true, table, tapTable, true, null);
            assertTrue(tgtEp.createdIndexes().isEmpty(), "新建表且 updateConditionFields 等于主键时不得重复建索引");

            // 4) uniqueIndexEnable=false 降级创建非唯一索引
            ((DatabaseNode) targetNode.getNode()).setUniqueIndexEnable(false);
            createTargetIdx.invoke(targetNode, List.of("name"), true, table, tapTable, true, null);
            assertEquals(1, tgtEp.createdIndexes().size(), "非主键 updateConditionFields 应创建索引");
            assertEquals(Boolean.FALSE, tgtEp.createdIndexes().get(0).get("unique"),
                    "uniqueIndexEnable=false 必须降级为非唯一索引");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.2-07 syncIndex 跳过阈值与物理索引去重：已存在表、未知行数、超 500 万行与同名/同序去重")
    void shouldSkipSyncIndexByThresholdsAndDeduplicateExistingIndexes() throws Exception {
        try (WriteEndpoint tgtEp = WriteEndpoint.create("s6c_072_07")) {
            String table = h.uniqueTable("sync_idx");
            tgtEp.withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_072_07").withDefaultTable(table);
            h.onClose(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-07", srcSpec.id, tgtSpec.id, List.of(table));
            Stage6CWriteSupport.setSyncIndexEnable(task, true);
            Field fakeId2 = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
            fakeId2.setPrimaryKeyPosition(1);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(
                            fakeId2,
                            TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2))))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            TapTable tapTable = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            Method syncIdx = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "syncIndex", String.class, TapTable.class, List.class, boolean.class);
            syncIdx.setAccessible(true);

            TapIndex idxSameName = tapIndex("idx_same_name", false, "name", true);
            TapIndex idxSameOrder = tapIndex("idx_new_name_same_order", false, "id", true);
            TapIndex idxUniqueNew = tapIndex("idx_unique_new", true, "name", true);
            List<TapIndex> sourceIndexes = List.of(idxSameName, idxSameOrder, idxUniqueNew);

            // 1) autoCreateTable=false 跳过
            syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, false);
            assertTrue(tgtEp.createdIndexes().isEmpty(), "已存在表（autoCreateTable=false）必须跳过 syncIndex");

            // 2) numOfRows=null 跳过
            tgtEp.tableInfoRows(table, Stage6CWritePolicyPdkConnector.SENTINEL_NUM_ROWS_NULL);
            syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, true);
            assertTrue(tgtEp.createdIndexes().isEmpty(), "numOfRows=null 未知行数必须跳过 syncIndex");

            // 3) numOfRows > 5000000 跳过
            tgtEp.tableInfoRows(table, HazelcastTargetPdkDataNode.CREATE_INDEX_THRESHOLD + 1L);
            syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, true);
            assertTrue(tgtEp.createdIndexes().isEmpty(), "超过 CREATE_INDEX_THRESHOLD(5000000) 必须跳过 syncIndex");

            // 4) 行数合规，已有同名索引（定义不同）与同字段升序索引被去重，仅创建 idx_unique_new
            tgtEp.tableInfoRows(table, 100L);
            tgtEp.existingIndexes(table, List.of(
                    tapIndex("idx_same_name", true, "id", false),
                    tapIndex("idx_existing_other_name", false, "id", true)));
            syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, true);
            assertEquals(1, tgtEp.createdIndexes().size(), "同名与同序索引去重后应仅创建 1 个新索引");
            assertEquals("idx_unique_new", tgtEp.createdIndexes().get(0).get("name"));
            h.stopCleanly(taskId);
        }
    }

    private static void runBlankExistModeCase(
            EngineFeatureHarness h,
            CleanupScope cleanup,
            boolean useTableNode,
            String mode,
            String prefix) throws Exception {
        EngineFeatureHarness.DbPair pair = h.postgresToPostgres(prefix);
        String table = pair.table();
        String taskId = h.newObjectIdHex();
        cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
        cleanup.register(() -> h.stopIfRunning(taskId));

        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'new_row')");
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        pair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (-1, 'sentinel')");

        TaskDto task = useTableNode
                ? TaskDtoBuilder.buildTableSyncTask(taskId, "s6c-072-01-" + prefix,
                        pair.sourceSpec().id, table, pair.targetSpec().id, table, ParentTaskDto.TYPE_INITIAL_SYNC)
                : TaskDtoBuilder.buildFullSyncTask(taskId, "s6c-072-01-" + prefix,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        Node<?> tgt = TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        if (tgt instanceof TableNode tn) {
            tn.setExistDataProcessMode(mode);
        } else if (tgt instanceof DatabaseNode db) {
            db.setExistDataProcessMode(mode);
        }
        TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
        h.runtime().submitTask(task);
        h.trackTask(taskId);
        h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_COMPLETE);
        assertEquals(2L, pair.targetJdbc().count(table), prefix + " 缺省/空白必须回退 keepData 保留哨兵并合并");
        assertEquals("sentinel", pair.targetJdbc().queryRowByPk(table, "id", -1).get("name"));
        assertEquals("new_row", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
    }

    private static Field pkField(String name, int pos) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8}", true, pos);
        f.setPrimaryKeyPosition(1);
        return f;
    }

    private static TapIndex tapIndex(String name, boolean unique, String fieldName, boolean asc) {
        TapIndex idx = new TapIndex().name(name).unique(unique).primary(false);
        TapIndexField f = new TapIndexField().name(fieldName).fieldAsc(asc);
        idx.setIndexFields(List.of(f));
        return idx;
    }

    private static void seedDiscoveredCache(Map<String, Map<String, TapField>> discovered, String table, String... fieldNames) {
        Map<String, TapField> map = new LinkedHashMap<>();
        for (String fn : fieldNames) {
            map.put(fn, new TapField(fn, "STRING"));
        }
        discovered.put(table, map);
    }
}
