package io.tapdata.engine.it;

import com.tapdata.entity.task.ExistsDataProcessEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.LogCapture;
import io.tapdata.engine.it.Stage6CWriteSupport.TempPgRole;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectorCapabilities;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
            // 1) dropTable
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
            Stage6CWriteSupport.initTaskMetrics(dropTask, h);
            TaskDtoBuilder.configureTargetWrite(dropTask, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dropTask, List.of(dropPair.sourceSpec(), dropPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tDrop, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(dropTask);
            h.trackTask(dropTaskId);
            h.runtime().awaitTaskStatus(dropTaskId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, dropPair.targetJdbc().count(tDrop));
            assertNull(dropPair.targetJdbc().queryRowByPk(tDrop, "id", -1), "dropTable 必须清除旧哨兵行");
            assertFalse(dropPair.targetJdbc().columnOrder(tDrop).contains("legacy_col"), "dropTable 必须删旧结构按新模型重建");

            // 2) removeData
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
            Stage6CWriteSupport.initTaskMetrics(rmTask, h);
            TaskDtoBuilder.configureTargetWrite(rmTask, "removeData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), rmTask, List.of(rmPair.sourceSpec(), rmPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tRm, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(rmTask);
            h.trackTask(rmTaskId);
            h.runtime().awaitTaskStatus(rmTaskId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, rmPair.targetJdbc().count(tRm));
            assertNull(rmPair.targetJdbc().queryRowByPk(tRm, "id", -1), "removeData 必须清空旧哨兵行");
            assertTrue(rmPair.targetJdbc().columnOrder(tRm).contains("legacy_col"), "removeData 必须保留原表结构");

            // 3) keepData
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
            Stage6CWriteSupport.initTaskMetrics(keepTask, h);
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
            Stage6CWriteSupport.initTaskMetrics(dto1, h);
            TaskDtoBuilder.configureTargetWrite(dto1, "dropTable", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(cdcDrop, dto1, Stage6CWriteSupport.pgIdNameFields(), "src-" + t1);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), task1, Duration.ofSeconds(30));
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
            Stage6CWriteSupport.initTaskMetrics(dto2, h);
            TaskDtoBuilder.configureTargetWrite(dto2, "removeData", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(cdcRm, dto2, Stage6CWriteSupport.pgIdNameFields(), "src-" + t2);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), task2, Duration.ofSeconds(30));
            cdcRm.sourceJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (2, 'cdc2')");
            EngineFeatureHarness.awaitRowEquals(cdcRm.targetJdbc(), t2, "id", 2, Map.of("name", "cdc2"), Duration.ofSeconds(30));
            assertEquals("sentinel_rm", cdcRm.targetJdbc().queryRowByPk(t2, "id", -1).get("name"),
                    "纯增量配置 removeData 绝不能清空哨兵行");
            h.stopCleanly(task2);

            // 3) 无重置重启 + dropTable
            verifyRestartWithoutResetKeepsSentinel(cleanup, "rst_drop", "dropTable");
            // 4) 无重置重启 + removeData
            verifyRestartWithoutResetKeepsSentinel(cleanup, "rst_rm", "removeData");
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

            // 1) 新建表
            EngineFeatureHarness.DbPair newPair = h.postgresToPostgres("ord_new");
            String tNew = newPair.table();
            String taskNew = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(newPair.sourceJdbc(), h.tm(), taskNew));
            cleanup.register(() -> h.stopIfRunning(taskNew));
            newPair.sourceJdbc().execute("CREATE TABLE \"" + tNew + "\" (id INT PRIMARY KEY, col_z VARCHAR(64), col_a VARCHAR(64), col_m INT)");
            newPair.sourceJdbc().execute("INSERT INTO \"" + tNew + "\" VALUES (1, 'z1', 'a1', 100)");

            TaskDto dtoNew = TaskDtoBuilder.buildFullSyncTask(taskNew, "s6c-04-17-new",
                    newPair.sourceSpec().id, newPair.targetSpec().id, List.of(tNew));
            Stage6CWriteSupport.initTaskMetrics(dtoNew, h);
            TaskDtoBuilder.configureTargetWrite(dtoNew, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoNew, List.of(newPair.sourceSpec(), newPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tNew, deducedFields))));
            h.runtime().submitTask(dtoNew);
            h.trackTask(taskNew);
            h.runtime().awaitTaskStatus(taskNew, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(List.of("id", "col_z", "col_a", "col_m"), newPair.targetJdbc().columnOrder(tNew),
                    "新建目标表物理列序必须严格等于推演序");

            // 2) 已有表列序倒置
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
            Stage6CWriteSupport.initTaskMetrics(dtoRev, h);
            TaskDtoBuilder.configureTargetWrite(dtoRev, "keepData", "updateOrInsert", null, false, 1, false);
            h.prepareAndStartCdc(revPair, dtoRev, deducedFields, "src-" + tRev);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskRev, Duration.ofSeconds(30));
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
            runBlankExistModeCase(cleanup, true, null, "tn_null");
            runBlankExistModeCase(cleanup, true, "   ", "tn_blank");
            runBlankExistModeCase(cleanup, false, null, "db_null");
            runBlankExistModeCase(cleanup, false, "", "db_blank");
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
            Stage6CWriteSupport.initTaskMetrics(task, h);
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
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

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
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("ex_codes");
            String table = pair.table();
            String childTable = table + "_fk_child";
            String taskNull = h.newObjectIdHex();
            // 先登记删表，后登记角色/槽/停任务，确保 LIFO：停任务 -> 清槽 -> 撤销授权/删角色 -> 删表
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), childTable, table));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskNull));
            cleanup.register(() -> h.stopIfRunning(taskNull));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + childTable + "\" (cid INT PRIMARY KEY, pid INT REFERENCES \"" + table + "\"(id))");
            pair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'p1')");
            pair.targetJdbc().execute("INSERT INTO \"" + childTable + "\" VALUES (10, 1)");

            // 15002: tapTable == null（任务名不含任何错误码）
            TaskDto baseDto = TaskDtoBuilder.buildPureCdcTask(taskNull, "s6c-null-tbl-err",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(baseDto, h);
            h.prepareAndStartCdc(pair, baseDto, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskNull, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskNull, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            Method createTblMethod = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "createTable", TapTableMap.class, io.tapdata.aspect.TableInitFuncAspect.class,
                    Node.class, ExistsDataProcessEnum.class, String.class, boolean.class);
            createTblMethod.setAccessible(true);
            InvocationTargetException invEx = assertThrows(InvocationTargetException.class, () ->
                    createTblMethod.invoke(targetNode, targetNode.getDataProcessorContext().getTapTableMap(),
                            null, targetNode.getNode(), ExistsDataProcessEnum.KEEP_DATE, "non_existent_table_xyz", true));
            h.stopCleanly(taskNull);

            // 15004: 无表所有权执行 dropTable（随机口令、不预删同名角色、先停任务清槽再撤销授权/删角色）
            TempPgRole noDropRole = Stage6CWriteSupport.createLimitedPgRoleStrict(
                    pair.targetJdbc(), "it_s6c_nodrop", table, true, cleanup);
            TaskFixture.ConnSpec noDropTarget = clonePgSpecWithCreds(
                    pair.targetSpec(), h.newObjectIdHex(), noDropRole.username(), noDropRole.password());

            String taskDropErr = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskDropErr));
            cleanup.register(() -> h.stopIfRunning(taskDropErr));
            TaskDto dropErrDto = TaskDtoBuilder.buildFullSyncTask(taskDropErr, "s6c-drop-err",
                    pair.sourceSpec().id, noDropTarget.id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(dropErrDto, h);
            TaskDtoBuilder.configureTargetWrite(dropErrDto, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dropErrDto, List.of(pair.sourceSpec(), noDropTarget),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(dropErrDto);
            h.trackTask(taskDropErr);
            h.awaitTaskError(taskDropErr, 60);
            Map<String, Object> dropEv = Stage6CWriteSupport.awaitMatchingErrorEvent(h.tm(), taskDropErr, Duration.ofSeconds(15), ev -> {
                String txt = String.valueOf(ev).toLowerCase(Locale.ROOT);
                return String.valueOf(ev).contains(TaskTargetProcessorExCode_15.DROP_TABLE_FAILED)
                        && txt.contains(table.toLowerCase(Locale.ROOT))
                        && (txt.contains("must be owner") || txt.contains("permission denied"));
            }, "等待单条 errorEvent 精确匹配 15004 + 表名 + owner/permission 原因");
            assertNotNull(dropEv);
            h.stopIfRunning(taskDropErr);

            // 15006(a): 外键引用（默认 cascadeTruncate=false）导致 clearData 失败（任务名不含 15006）
            String taskClearFkErr = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskClearFkErr));
            cleanup.register(() -> h.stopIfRunning(taskClearFkErr));
            TaskDto clearFkDto = TaskDtoBuilder.buildFullSyncTask(taskClearFkErr, "s6c-clear-fk-err",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(clearFkDto, h);
            TaskDtoBuilder.configureTargetWrite(clearFkDto, "removeData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), clearFkDto, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(clearFkDto);
            h.trackTask(taskClearFkErr);
            h.awaitTaskError(taskClearFkErr, 60);
            Map<String, Object> clearFkEv = Stage6CWriteSupport.awaitMatchingErrorEvent(h.tm(), taskClearFkErr, Duration.ofSeconds(15), ev -> {
                String txt = String.valueOf(ev).toLowerCase(Locale.ROOT);
                return String.valueOf(ev).contains(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED)
                        && txt.contains(table.toLowerCase(Locale.ROOT))
                        && (txt.contains("foreign key") || txt.contains("0a000"));
            }, "等待单条 errorEvent 精确匹配 15006 + 表名 + foreign key 原因");
            assertNotNull(clearFkEv);
            h.stopIfRunning(taskClearFkErr);

            // 15006(b): 无 TRUNCATE/DELETE 权限受限角色执行 clearData 失败
            TempPgRole noClearRole = Stage6CWriteSupport.createLimitedPgRoleStrict(
                    pair.targetJdbc(), "it_s6c_noclr", table, false, cleanup);
            TaskFixture.ConnSpec noClearTarget = clonePgSpecWithCreds(
                    pair.targetSpec(), h.newObjectIdHex(), noClearRole.username(), noClearRole.password());

            String taskClearPermErr = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskClearPermErr));
            cleanup.register(() -> h.stopIfRunning(taskClearPermErr));
            TaskDto clearPermDto = TaskDtoBuilder.buildFullSyncTask(taskClearPermErr, "s6c-clear-perm-err",
                    pair.sourceSpec().id, noClearTarget.id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(clearPermDto, h);
            TaskDtoBuilder.configureTargetWrite(clearPermDto, "removeData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), clearPermDto, List.of(pair.sourceSpec(), noClearTarget),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(clearPermDto);
            h.trackTask(taskClearPermErr);
            h.awaitTaskError(taskClearPermErr, 60);
            Map<String, Object> clearPermEv = Stage6CWriteSupport.awaitMatchingErrorEvent(h.tm(), taskClearPermErr, Duration.ofSeconds(15), ev -> {
                String txt = String.valueOf(ev).toLowerCase(Locale.ROOT);
                return String.valueOf(ev).contains(TaskTargetProcessorExCode_15.CLEAR_TABLE_FAILED)
                        && txt.contains(table.toLowerCase(Locale.ROOT))
                        && (txt.contains("permission denied") || txt.contains("42501"));
            }, "等待单条 errorEvent 精确匹配 15006 + 表名 + permission denied 原因");
            assertNotNull(clearPermEv);
            h.stopIfRunning(taskClearPermErr);

            // 15002 缺陷实证：仅精确匹配首帧 getUpdateConditionFields 的 NullPointerException；修复后用 assertArrayEquals 验证参数并触发 XPASS
            Throwable cause = invEx.getCause();
            boolean isExactNpe = cause instanceof NullPointerException npe
                    && npe.getStackTrace().length > 0
                    && "getUpdateConditionFields".equals(npe.getStackTrace()[0].getMethodName());
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#143/ENG-DEF-TBD-6C-07",
                    "HazelcastTargetPdkDataNode#createTable 在判空 tapTable==null 之前调用 getUpdateConditionFields(node, tapTable)，导致 DatabaseNode 下直接抛 NPE 而无法抛出 15002",
                    "NPE_AT_getUpdateConditionFields",
                    () -> {
                        if (isExactNpe) {
                            throw new AssertionError("NPE_AT_getUpdateConditionFields", cause);
                        }
                        if (!(cause instanceof TapCodeException nullTblEx)) {
                            throw new RuntimeException("15002 出现非预期异常（非目标缺陷首帧）: " + cause, cause);
                        }
                        assertEquals(TaskTargetProcessorExCode_15.INIT_TARGET_TABLE_TAP_TABLE_NULL, nullTblEx.getCode());
                        assertArrayEquals(new String[]{"non_existent_table_xyz"}, nullTblEx.getDynamicDescriptionParameters());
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64), ts TIMESTAMP(6))");
            // 目标表列序倒置且物理类型不同：name=TEXT、ts=TIMESTAMP(0)
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (ts TIMESTAMP(0), name TEXT, id INT PRIMARY KEY)");

            List<Field> logicalFields = Arrays.asList(
                    pkField("id", 1),
                    TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2),
                    TaskFixture.field("ts", "timestamp(6) without time zone", "{\"type\":1,\"fraction\":6}", false, 3));
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, logicalFields, "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            @SuppressWarnings("unchecked")
            Map<String, Map<String, TapField>> discovered =
                    (Map<String, Map<String, TapField>>) ReflectionTestUtils.getField(targetNode, "discoveredTargetFieldMaps");
            assertNotNull(discovered);
            assertTrue(discovered.containsKey(table), "init 后 discoveredTargetFieldMaps 必须缓存目标物理表字段");
            Map<String, TapField> physicalMap = discovered.get(table);
            assertEquals("text", physicalMap.get("name").getDataType().toLowerCase(Locale.ROOT));
            assertTrue(physicalMap.get("ts").getDataType().toLowerCase(Locale.ROOT).contains("timestamp(0)"),
                    "物理缓存必须反映 ts 的 timestamp(0) 类型，实际=" + physicalMap.get("ts").getDataType());

            // 逻辑模型未原地篡改
            TapTable logicalTable = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            assertEquals("character varying(128)", logicalTable.getNameFieldMap().get("name").getDataType());
            assertEquals("timestamp(6) without time zone", logicalTable.getNameFieldMap().get("ts").getDataType());

            Method targetFieldMapMethod = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "targetFieldMapForFromTapValue", String.class, Map.class);
            targetFieldMapMethod.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<String, TapField> merged = (Map<String, TapField>) targetFieldMapMethod.invoke(
                    targetNode, table, logicalTable.getNameFieldMap());
            assertEquals("text", merged.get("name").getDataType().toLowerCase(Locale.ROOT));

            // 真实 CDC 写入并回读验证物理编解码链路正常落库（timestamp(6) -> 物理 timestamp(0)）
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'phy_ok', TIMESTAMP '2026-05-01 12:30:45.123456')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "phy_ok"), Duration.ofSeconds(30));
            Timestamp actualTs = (Timestamp) pair.targetJdbc().queryRowByPk(table, "id", 1).get("ts");
            assertNotNull(actualTs);
            assertEquals(0, actualTs.getNanos(), "目标物理列为 timestamp(0)，小数秒应被物理精度约束为 0，实际=" + actualTs);
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.2-05 目标 writeDDL 成功后按字段或按表精确失效 discoveredTargetFieldMaps 缓存")
    void shouldInvalidateDiscoveredTargetFieldsCacheOnWriteDdl() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("inv_ddl_pg");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(16))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(16))");

            List<Field> initFields = Arrays.asList(
                    pkField("id", 1),
                    TaskFixture.field("name", "character varying(16)", "{\"type\":10,\"bytes\":16}", false, 2));
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-05",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, initFields, "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            @SuppressWarnings("unchecked")
            Map<String, Map<String, TapField>> discovered =
                    (Map<String, Map<String, TapField>>) ReflectionTestUtils.getField(targetNode, "discoveredTargetFieldMaps");
            assertTrue(discovered.containsKey(table));
            Method writeDdl = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeDDL", List.class);
            writeDdl.setAccessible(true);
            TapTable model = targetNode.getDataProcessorContext().getTapTableMap().get(table);

            // 1) TapNewFieldEvent：真实在 PG 加列 col_new，仅失效 col_new
            discovered.get(table).put("col_new", new TapField("col_new", "character varying(16)"));
            TapField colNewField = new TapField("col_new", "character varying(64)");
            model.add(colNewField);
            TapNewFieldEvent newFieldEv = new TapNewFieldEvent();
            newFieldEv.setTableId(table);
            newFieldEv.setNewFields(List.of(colNewField));
            writeDdl.invoke(targetNode, List.of(newFieldEv));
            assertFalse(discovered.get(table).containsKey("col_new"));
            assertTrue(discovered.get(table).containsKey("name"));

            // 2) TapAlterFieldAttributesEvent：同步更新内存模型并真实将 PG 列 name 从 varchar(16) 扩至 varchar(128)，失效后写入长文本成功
            model.getNameFieldMap().get("name").setDataType("character varying(128)");
            TapAlterFieldAttributesEvent attrEv = new TapAlterFieldAttributesEvent();
            attrEv.setTableId(table);
            attrEv.setFieldName("name");
            attrEv.setDataTypeChange(new ValueChange<>("character varying(16)", "character varying(128)"));
            writeDdl.invoke(targetNode, List.of(attrEv));
            assertFalse(discovered.get(table).containsKey("name"), "属性变更后必须失效 name 物理缓存");
            assertTrue(discovered.get(table).containsKey("id"));
            String longName = "expanded_value_over_sixteen_chars_ok";
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            try {
                cn.getConnectorFunctions().getWriteRecordFunction().writeRecord(
                        cn.getConnectorContext(),
                        List.of(TapInsertRecordEvent.create().table(table).after(
                                Stage6CWriteSupport.row("id", 1, "name", longName, "col_new", "new_ok"))),
                        model, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("物理缓存失效并扩列后写入长文本失败", t);
            }
            assertEquals(longName, pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"),
                    "物理缓存失效并真实扩列后，超原 16 字节文本 DML 必须成功落库");
            assertEquals("new_ok", pair.targetJdbc().queryRowByPk(table, "id", 1).get("col_new"));

            // 3) TapAlterFieldNameEvent：真实改名 col_new -> col_renamed，前后双列名均失效
            discovered.get(table).put("col_new", new TapField("col_new", "character varying(64)"));
            discovered.get(table).put("col_renamed", new TapField("col_renamed", "character varying(64)"));
            TapAlterFieldNameEvent renameEv = new TapAlterFieldNameEvent();
            renameEv.setTableId(table);
            renameEv.setNameChange(new ValueChange<>("col_new", "col_renamed"));
            writeDdl.invoke(targetNode, List.of(renameEv));
            assertFalse(discovered.get(table).containsKey("col_new"));
            assertFalse(discovered.get(table).containsKey("col_renamed"));
            assertTrue(discovered.get(table).containsKey("id"));

            // 4) TapDropFieldEvent：真实删列 col_renamed 并失效
            discovered.get(table).put("col_renamed", new TapField("col_renamed", "character varying(64)"));
            TapDropFieldEvent dropEv = new TapDropFieldEvent();
            dropEv.setTableId(table);
            dropEv.setFieldName("col_renamed");
            writeDdl.invoke(targetNode, List.of(dropEv));
            assertFalse(discovered.get(table).containsKey("col_renamed"));
            assertTrue(discovered.get(table).containsKey("id"));

            // 5) 跳过建表不失效整表缓存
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
        try (CleanupScope cleanup = new CleanupScope()) {
            // 参考 DdlForeignKeyAndIndexSyncPostgresIT：真实 PG 目标表验证 pg_indexes
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("idx06");
            String tblOver16 = pair.table() + "_o16";
            String tblNonUniq = pair.table() + "_nu";
            String tblPkSkip = pair.table() + "_pk";
            String tblAppend = pair.table() + "_app";
            String taskA = h.newObjectIdHex();
            String taskB = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.sourceJdbc(), tblOver16, tblNonUniq, tblPkSkip, tblAppend));
            cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), tblOver16, tblNonUniq, tblPkSkip, tblAppend));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskA));
            cleanup.register(() -> h.stopIfRunning(taskA));
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskB));
            cleanup.register(() -> h.stopIfRunning(taskB));

            List<String> cols17 = new ArrayList<>();
            StringBuilder colDdl = new StringBuilder("id INT PRIMARY KEY");
            List<Field> fields18 = new ArrayList<>();
            fields18.add(pkField("id", 1));
            for (int i = 1; i <= 17; i++) {
                String cn = "c" + i;
                cols17.add(cn);
                colDdl.append(", ").append(cn).append(" VARCHAR(32)");
                fields18.add(TaskFixture.field(cn, "character varying(32)", "{\"type\":10,\"bytes\":32}", false, i + 1));
            }
            pair.sourceJdbc().execute("CREATE TABLE \"" + tblOver16 + "\" (" + colDdl + ")");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tblNonUniq + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tblPkSkip + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + tblAppend + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto dtoA = TaskDtoBuilder.buildMigrateTask(taskA, "s6c-072-06-a",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tblOver16, tblNonUniq, tblPkSkip));
            Stage6CWriteSupport.initTaskMetrics(dtoA, h);
            Stage6CWriteSupport.isolateSourceNodeId(dtoA, "src-" + pair.table() + "_a");
            DatabaseNode tgtA = (DatabaseNode) TaskDtoBuilder.findNode(dtoA, TaskDtoBuilder.TARGET_NODE_ID);
            tgtA.setUniqueIndexEnable(false);
            tgtA.setUpdateConditionFieldMap(new LinkedHashMap<>(Map.of(
                    tblOver16, cols17,
                    tblNonUniq, List.of("name"),
                    tblPkSkip, List.of("id"))));

            TaskFixture.prepareCustom(h.runtime(), dtoA, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + pair.table() + "_a", List.of(
                            TaskFixture.TableModelSpec.table(tblOver16, fields18),
                            TaskFixture.TableModelSpec.table(tblNonUniq, Stage6CWriteSupport.pgIdNameFields()),
                            TaskFixture.TableModelSpec.table(tblPkSkip, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(dtoA);
            h.trackTask(taskA);
            h.runtime().awaitTaskStatus(taskA, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskA, "CDC", 120);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskA, Duration.ofSeconds(30));

            // 17 列超 16 上限：无业务索引，且 obsLogger（MonitoringLogs）真实打出超限警告
            Map<String, String> over16Defs = pair.targetJdbc().pgIndexDefs(tblOver16);
            assertTrue(over16Defs.isEmpty(), "更新条件超 16 列不应在 PG 自动建索引，实际=" + over16Defs);
            List<String> taskALogs = Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), taskA);
            assertTrue(taskALogs.stream().anyMatch(m -> m.contains(tblOver16) && m.contains("16")),
                    "超 16 列必须在 MonitoringLogs 记录 warn 告警");

            // uniqueIndexEnable=false：PG 实际创建非唯一索引 (name)
            Map<String, String> nonUniqDefs = pair.targetJdbc().pgIndexDefs(tblNonUniq);
            assertTrue(nonUniqDefs.values().stream()
                    .anyMatch(d -> d.toLowerCase(Locale.ROOT).contains("(name)") && !d.toUpperCase(Locale.ROOT).contains("UNIQUE")),
                    "uniqueIndexEnable=false 应在 PG 创建非唯一索引，实际=" + nonUniqDefs);

            // 新建表且 updateConditionFields==主键集合：仅主键索引，无额外冗余索引
            Map<String, String> pkSkipDefs = pair.targetJdbc().pgIndexDefs(tblPkSkip);
            assertEquals(1, pkSkipDefs.size(), "新建表且 updateConditionFields==PK 应跳过重复建索引，实际=" + pkSkipDefs);
            h.stopCleanly(taskA);

            // appendWrite：跳过建索引（即使配置了非主键 updateConditionFields=[name]）
            TaskDto dtoB = TaskDtoBuilder.buildMigrateTask(taskB, "s6c-072-06-b",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(tblAppend));
            Stage6CWriteSupport.initTaskMetrics(dtoB, h);
            Stage6CWriteSupport.isolateSourceNodeId(dtoB, "src-" + pair.table() + "_b");
            DatabaseNode tgtB = (DatabaseNode) TaskDtoBuilder.findNode(dtoB, TaskDtoBuilder.TARGET_NODE_ID);
            tgtB.setWriteStrategy("appendWrite");
            tgtB.setUpdateConditionFieldMap(new LinkedHashMap<>(Map.of(tblAppend, List.of("name"))));
            TaskFixture.prepareCustom(h.runtime(), dtoB, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + pair.table() + "_b", List.of(
                            TaskFixture.TableModelSpec.table(tblAppend, Stage6CWriteSupport.pgIdNameFields()))));
            h.runtime().submitTask(dtoB);
            h.trackTask(taskB);
            h.runtime().awaitTaskStatus(taskB, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskB, "CDC", 120);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskB, Duration.ofSeconds(30));

            Map<String, String> appendDefs = pair.targetJdbc().pgIndexDefs(tblAppend);
            assertTrue(appendDefs.values().stream().noneMatch(d -> d.toLowerCase(Locale.ROOT).contains("(name)")),
                    "appendWrite 不得在 PG name 列建索引，实际=" + appendDefs);
            h.stopCleanly(taskB);
        }
    }

    @Test
    @DisplayName("ENG-07.2-07 syncIndex 跳过阈值与物理索引去重：已存在表、未知行数、超 500 万行与同名/同序去重")
    void shouldSkipSyncIndexByThresholdsAndDeduplicateExistingIndexes() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("idx07");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128), note VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128), note VARCHAR(128))");
            // 目标预置同名索引（定义不同：name DESC）与异名同序索引（note ASC）
            pair.targetJdbc().execute("CREATE INDEX idx_same_name_" + table + " ON \"" + table + "\" (name DESC)");
            pair.targetJdbc().execute("CREATE INDEX idx_existing_other_" + table + " ON \"" + table + "\" (note ASC)");

            List<Field> fields = Arrays.asList(
                    pkField("id", 1),
                    TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2),
                    TaskFixture.field("note", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3));
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            Stage6CWriteSupport.setSyncIndexEnable(task, true);
            h.prepareAndStartCdc(pair, task, fields, "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode);
            TapTable tapTable = targetNode.getDataProcessorContext().getTapTableMap().get(table);
            Method syncIdx = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "syncIndex", String.class, TapTable.class, List.class, boolean.class);
            syncIdx.setAccessible(true);

            String sameName = "idx_same_name_" + table;
            String sameOrderNewName = "idx_new_note_asc_" + table;
            String oppDirName = "idx_opp_name_asc_" + table;
            String physNewName = "idx_phys_note_id_" + table;
            TapIndex physNewIdx = new TapIndex().name(physNewName).unique(false).primary(false);
            physNewIdx.setIndexFields(List.of(
                    new TapIndexField().name("note").fieldAsc(true),
                    new TapIndexField().name("id").fieldAsc(true)));
            List<TapIndex> sourceIndexes = List.of(
                    tapIndex(sameName, true, "id", true),
                    tapIndex(sameOrderNewName, false, "note", true),
                    tapIndex(oppDirName, false, "name", true),
                    physNewIdx);

            // 1) autoCreateTable=false -> 跳过（PG 不新增物理索引）
            syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, false);
            assertFalse(pair.targetJdbc().pgIndexDefs(table).containsKey(physNewName));

            // 2) 通过 CreateIndexFuncAspect 捕获引擎 syncIndex 下发索引列表，结合真实 PG pg_indexes 验证
            List<String> dispatchedIndexes = new ArrayList<>();
            io.tapdata.entity.aspect.AspectManager am = io.tapdata.entity.utils.InstanceFactory.instance(io.tapdata.entity.aspect.AspectManager.class);
            io.tapdata.entity.aspect.AspectObserver<io.tapdata.aspect.CreateIndexFuncAspect> idxObs = aspect -> {
                if (aspect != null && aspect.getState() == io.tapdata.aspect.CreateIndexFuncAspect.STATE_START
                        && aspect.getDataProcessorContext() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getCreateIndexEvent() != null
                        && aspect.getCreateIndexEvent().getIndexList() != null) {
                    aspect.getCreateIndexEvent().getIndexList().forEach(i -> dispatchedIndexes.add(i.getName()));
                }
            };
            am.registerAspectObserver(io.tapdata.aspect.CreateIndexFuncAspect.class, 1, idxObs);

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            var origTableInfoFn = cn.getConnectorFunctions().getGetTableInfoFunction();
            try {
                cn.getConnectorFunctions().supportGetTableInfoFunction((ctx, t) -> TableInfo.create().numOfRows(null));
                syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, true);
                assertTrue(dispatchedIndexes.isEmpty(), "numOfRows=null 必须跳过");

                // 固定字面量 5_000_001L（严禁用 CREATE_INDEX_THRESHOLD + 1 自证）
                cn.getConnectorFunctions().supportGetTableInfoFunction((ctx, t) -> TableInfo.create().numOfRows(5_000_001L));
                syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, true);
                assertTrue(dispatchedIndexes.isEmpty(), "numOfRows=5000001 必须跳过");

                // 固定字面量 5_000_000L（恰等于上限不跳过）
                cn.getConnectorFunctions().supportGetTableInfoFunction((ctx, t) -> TableInfo.create().numOfRows(5_000_000L));
                syncIdx.invoke(targetNode, table, tapTable, sourceIndexes, true);
            } finally {
                cn.getConnectorFunctions().supportGetTableInfoFunction(origTableInfoFn);
                am.unregisterAspectObserver(io.tapdata.aspect.CreateIndexFuncAspect.class, idxObs);
            }

            // 引擎侧 tapIndexEquals 精确去重：拦截 sameName 与 sameOrderNewName，放行相反方向 oppDirName 与新索引 physNewName
            assertEquals(List.of(oppDirName, physNewName), dispatchedIndexes,
                    "tapIndexEquals 必须拦截同名与同序索引，并放行相反排序方向(name ASC vs DESC)与全新复合索引");
            // 注：postgres-connector-2.12.0 DbKit.ignoreCreateIndex 仅比对列名忽略 fieldAsc，因此连接器层跳过 oppDirName，而新索引 physNewName 真实落入 PG
            Map<String, String> afterDefs = pair.targetJdbc().pgIndexDefs(table);
            assertFalse(afterDefs.containsKey(sameOrderNewName), "PG 已存在同字段同升序索引，不得重复创建");
            assertTrue(afterDefs.containsKey(physNewName), "PG 必须真实创建全新物理索引 " + physNewName + "，实际=" + afterDefs);
            assertFalse(afterDefs.get(sameName).toUpperCase(Locale.ROOT).contains("UNIQUE"),
                    "同名索引已存在时不得重建覆盖原定义，实际=" + afterDefs.get(sameName));
            h.stopCleanly(taskId);
        }
    }

    private static void verifyRestartWithoutResetKeepsSentinel(CleanupScope cleanup, String prefix, String mode) throws Exception {
        EngineFeatureHarness.DbPair restartPair = h.postgresToPostgres(prefix);
        String table = restartPair.table();
        String taskId = h.newObjectIdHex();
        cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(restartPair.sourceJdbc(), h.tm(), taskId));
        cleanup.register(() -> h.stopIfRunning(taskId));
        restartPair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        restartPair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'init')");
        TaskDto dto = TaskDtoBuilder.buildMigrateTask(taskId, "s6c-04-04-" + prefix,
                restartPair.sourceSpec().id, restartPair.targetSpec().id, List.of(table));
        Stage6CWriteSupport.initTaskMetrics(dto, h);
        TaskDtoBuilder.configureTargetWrite(dto, mode, "updateOrInsert", null, false, 1, false);
        h.prepareAndStartCdc(restartPair, dto, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
        Set<String> slots = Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));
        String slot = slots.iterator().next();
        EngineFeatureHarness.awaitRowEquals(restartPair.targetJdbc(), table, "id", 1, Map.of("name", "init"), Duration.ofSeconds(30));

        h.stopCleanly(taskId);
        restartPair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (-1, 'sentinel_" + mode + "')");
        Map<String, Object> savedTask = h.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
        assertNotNull(savedTask.get("syncProgress"), "停机后必须存在 syncProgress 以模拟无重置重启");
        long prevReuseCount = Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), taskId).stream()
                .filter(s -> s.contains("Using an existing logical replication slot"))
                .count();
        h.runtime().resubmitExistingTask(taskId);
        h.trackTask(taskId);
        h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(250), () -> {
            boolean logSeen = Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), taskId).stream()
                    .filter(s -> s.contains("Using an existing logical replication slot"))
                    .count() > prevReuseCount;
            if (!logSeen) {
                return false;
            }
            try {
                List<Map<String, Object>> rows = restartPair.sourceJdbc().queryRows(
                        "SELECT active FROM pg_replication_slots WHERE slot_name = ?", slot);
                return !rows.isEmpty() && Boolean.TRUE.equals(rows.get(0).get("active"));
            } catch (java.sql.SQLException e) {
                return false;
            }
        }, "等待无重置重启(" + mode + ")复用复制槽 " + slot + " 并变为 active");
        restartPair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (2, 'after_restart_" + mode + "')");
        EngineFeatureHarness.awaitRowEquals(restartPair.targetJdbc(), table, "id", 2,
                Map.of("name", "after_restart_" + mode), Duration.ofSeconds(60));
        assertEquals("sentinel_" + mode, restartPair.targetJdbc().queryRowByPk(table, "id", -1).get("name"),
                "无重置重启配置 " + mode + " 绝不能误删哨兵行");
        h.stopCleanly(taskId);
    }

    private static void runBlankExistModeCase(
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
        Stage6CWriteSupport.initTaskMetrics(task, h);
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

        // 反射调用真实私有方法 getExistsDataProcess 直接校验返回 KEEP_DATE
        if (mode == null || mode.isBlank()) {
            Method m = HazelcastTargetPdkDataNode.class.getDeclaredMethod("getExistsDataProcess", Node.class);
            m.setAccessible(true);
            String probeTaskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), probeTaskId));
            cleanup.register(() -> h.stopIfRunning(probeTaskId));
            TaskDto probeDto = TaskDtoBuilder.buildPureCdcTask(probeTaskId, "s6c-072-01-probe-" + prefix,
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(probeDto, h);
            h.prepareAndStartCdc(pair, probeDto, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), probeTaskId, Duration.ofSeconds(30));
            HazelcastTargetPdkDataNode dn = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), probeTaskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(dn);
            assertEquals(ExistsDataProcessEnum.KEEP_DATE, m.invoke(dn, tgt),
                    prefix + " getExistsDataProcess 返回值必须精确为 KEEP_DATE");
            h.stopCleanly(probeTaskId);
        }
    }

    private static TaskFixture.ConnSpec clonePgSpecWithCreds(
            TaskFixture.ConnSpec base, String newId, String user, String pass) {
        Map<String, Object> cfg = new LinkedHashMap<>(base.config);
        cfg.put("user", user);
        cfg.put("password", pass);
        return new TaskFixture.ConnSpec()
                .id(newId)
                .name("pg-limited-" + newId)
                .connectionType("source_target")
                .databaseType(base.databaseType)
                .pdkHash(base.pdkHash)
                .pdkType(base.pdkType)
                .config(cfg);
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
}
