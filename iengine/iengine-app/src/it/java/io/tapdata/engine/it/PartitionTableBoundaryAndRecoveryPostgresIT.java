package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage7BPartTableSupport.CleanupScope;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.PartitionTableMonitor;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.partition.PartitionTableOffset;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ReleaseOnly
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@DisplayName("Stage 7B [ENG-05.4] 分区表停机窗口数据变更+新子分区与中断重启断点边界（PostgreSQL，release-only）")
class PartitionTableBoundaryAndRecoveryPostgresIT {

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
    @DisplayName("ENG-06-11 分区表边界：停机窗口改数据+建新子分区重启续跑 & 无子分区起步运行中建子表写入")
    void shouldRecoverDowntimeChangesAndNewSubAndSupportEmptyMasterStart() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p611");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String emptyMaster = master + "_emp";
            String empSub = emptyMaster + "_p1";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, emptyMaster, empSub));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, emptyMaster, empSub));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'init_1'), (2, 20, 'to_del')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + emptyMaster + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-06-11",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, emptyMaster));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.masterModelSpec(emptyMaster, fields, null)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 2L, Duration.ofSeconds(30));
            // 停机窗口：I/U/D 旧分区 + 新建 sub2 并写数据
            h.stopCleanly(taskId);
            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'upd_down' WHERE id = 1 AND pkey = 10");
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 2 AND pkey = 20");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 30, 'ins_down')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (4, 140, 'sub2_down')");

            Stage7BPartTableSupport.copyPersistedAttrs(h.tm(), taskId, task);
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "upd_down"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("name", "ins_down"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 4, Map.of("name", "sub2_down"), Duration.ofSeconds(45));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 2));
            assertEquals(3L, pair.targetJdbc().count(master));

            // 空父表运行期建首子表自动发现同步
            pair.sourceJdbc().execute("CREATE TABLE \"" + empSub + "\" PARTITION OF \"" + emptyMaster + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + emptyMaster + "\" VALUES (10, 10, 'emp_1')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), emptyMaster, "id", 10, Map.of("name", "emp_1"), Duration.ofSeconds(45));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-01 停机窗口仅新增子分区并写入数据重启补齐")
    void shouldBackfillNewSubPartitionCreatedDuringDowntimeWithoutOldDataChange() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05401");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'old_keep')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-01",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 1L, Duration.ofSeconds(30));
            // 写 1 条 CDC 探针并等待非空 streamOffset 持久化到 MockTM，防止重启退化为重新全量读
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (90, 90, 'probe_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 90, Map.of("name", "probe_cdc"), Duration.ofSeconds(30));
            Stage7BPartTableSupport.awaitPersistedStreamOffset(h.tm(), taskId, "src-" + master, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(30));
            h.stopCleanly(taskId);

            // 停机期不改旧分区，仅挂新子分区并写入数据
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 'new_only_1'), (3, 180, 'new_only_2')");

            Stage7BPartTableSupport.copyPersistedAttrs(h.tm(), taskId, task);
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 4L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "old_keep"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("name", "new_only_2"), Duration.ofSeconds(30));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-02 停机窗口旧分区大批量 I/U/D + 删旧子分区 + 挂新子分区复合重启")
    void shouldHandleCompositeDowntimeDmlDropSubAndCreateSubOnRestart() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05402");
            String master = pair.table();
            String keepSub = master + "_keep";
            String dropSub = master + "_drop";
            String newSub = master + "_new";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, keepSub, dropSub, newSub));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, keepSub, dropSub, newSub));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + keepSub + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + dropSub + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            for (int i = 1; i <= 5; i++) {
                pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (" + i + ", " + (i * 10) + ", 'k_" + i + "')");
            }
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (10, 120, 'gone')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-02",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, keepSub, dropSub));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(keepSub, dropSub)),
                    Stage7BPartTableSupport.subModelSpec(keepSub, fields, master),
                    Stage7BPartTableSupport.subModelSpec(dropSub, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 6L, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (90, 90, 'probe_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 90, Map.of("name", "probe_cdc"), Duration.ofSeconds(30));
            Stage7BPartTableSupport.awaitPersistedStreamOffset(h.tm(), taskId, "src-" + master, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(30));
            h.stopCleanly(taskId);

            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'k_1_upd' WHERE id = 1 AND pkey = 10");
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 2 AND pkey = 20");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (6, 60, 'k_6_new')");
            pair.sourceJdbc().execute("DROP TABLE \"" + dropSub + "\"");
            pair.sourceJdbc().execute("CREATE TABLE \"" + newSub + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (20, 220, 'new_sub_row')");

            Stage7BPartTableSupport.copyPersistedAttrs(h.tm(), taskId, task);
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "k_1_upd"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 6, Map.of("name", "k_6_new"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 20, Map.of("name", "new_sub_row"), Duration.ofSeconds(45));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 2), "停机期 DELETE (id=2) 必须在重启重放后从目标库删除");
            // 存活旧分区 rows: 1,3,4,5,6,90 + dropSub 原先已同步的 10 + newSub 的 20 = 8 行（不含已删 id=2）
            assertEquals(8L, pair.targetJdbc().count(master));
            assertEquals(TaskDto.STATUS_RUNNING, h.runtime().getTaskStatus(taskId));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-03 全量阶段分区表已完成但其他普通表未完时新增子分区并中断重启")
    void shouldCatchNotOverSubPartitionWhenOtherNormalTableStillInSnapshot() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05403");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String slowNormal = h.uniqueTable("p05403_slow");
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, slowNormal));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, slowNormal));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + slowNormal + "\" (id INT PRIMARY KEY, pkey INT NOT NULL, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + slowNormal + "\" VALUES (1, 1, 'slow_1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-03",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, slowNormal));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureSourceDdl(task, com.tapdata.tm.commons.dag.DDLConfiguration.SYNCHRONIZATION, java.util.Collections.emptyList());
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    TaskFixture.TableModelSpec.table(slowNormal, fields)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 1L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), slowNormal, 1L, Duration.ofSeconds(30));
            h.stopCleanly(taskId);

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 's2_todo')");

            Stage7BPartTableSupport.patchPersistedBatchOffset(h.tm(), taskId, "src-" + master, TaskDtoBuilder.TARGET_NODE_ID, task,
                    Map.of(master, TableBatchReadStatus.OVER.name(),
                            slowNormal, TableBatchReadStatus.RUNNING.name(),
                            sub2, TableBatchReadStatus.RUNNING.name()));
            // 模拟强停前 sub2 模型已入任务元数据（避免外仓 postgres-connector-2.12.0 单独 discoverSchema([sub2]) 缺失 partitionMasterTableId 抛 11014）
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + master, List.of(
                            Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                            Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                            Stage7BPartTableSupport.subModelSpec(sub2, fields, master),
                            TaskFixture.TableModelSpec.table(slowNormal, fields))));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            // 不手工调 triggerMonitorAndHandle，直接验证重启经 filterSubTableIfMasterExists(277-290) 补齐 sub2 与 slowNormal
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("pkey", 120, "name", "s2_todo"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), slowNormal, "id", 1, Map.of("name", "slow_1"), Duration.ofSeconds(30));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-04 CDC 期新增子分区补全量中途强停重启续读")
    void shouldResumeRunningNewSubPartitionSnapshotAfterRestart() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05404");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'base_1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            for (int i = 100; i < 120; i++) {
                pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (" + i + ", " + i + ", 'sub2_" + i + "')");
            }
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            SyncProgress sp = (SyncProgress) ReflectionTestUtils.getField(srcNode, "syncProgress");
            assertNotNull(sp);
            BatchOffsetUtil.updateBatchOffset(sp, sub2, null, TableBatchReadStatus.RUNNING.name());
            ReflectionTestUtils.setField(srcNode, "newTables", new CopyOnWriteArrayList<>());

            Throwable captured = null;
            try {
                srcNode.filterSubTableIfMasterExists();
            } catch (Throwable t) {
                captured = t;
            }
            Throwable finalErr = captured;
            boolean hitHandleNewTables = finalErr != null && java.util.Arrays.stream(finalErr.getStackTrace())
                    .anyMatch(f -> f.getClassName().endsWith("HazelcastSourcePdkBaseNode")
                            && "handleNewTables".equals(f.getMethodName()));
            assertTrue(finalErr == null || hitHandleNewTables,
                    "异常必须源自 HazelcastSourcePdkBaseNode#handleNewTables，实际=" + finalErr);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#136/ENG-DEF-TBD-7B-01",
                    "ENG-DEF-TBD-7B-01 filterSubTableIfMasterExists 仅传入 [sub2] 被过滤后 handleNewTables L1326 抛 NPE",
                    "Cannot invoke \"com.tapdata.entity.TapdataEvent.setBatchOffset(Object)\" because \"tapdataEvent\" is null",
                    () -> {
                        if (finalErr != null) {
                            throw new AssertionError(finalErr.getMessage(), finalErr);
                        }
                    });

            h.stopCleanly(taskId);

            // 使用开启 DDLConfiguration.SYNCHRONIZATION 的任务并持久化 sub2=RUNNING 真实重启（不调 triggerMonitorAndHandle）
            com.tapdata.tm.commons.dag.nodes.DatabaseNode srcDbNode =
                    (com.tapdata.tm.commons.dag.nodes.DatabaseNode) TaskDtoBuilder.findNode(task, "src-" + master);
            srcDbNode.setDdlConfiguration(com.tapdata.tm.commons.dag.DDLConfiguration.SYNCHRONIZATION);
            srcDbNode.setDisabledEvents(java.util.Collections.emptyList());
            srcDbNode.setTableNames(new ArrayList<>(List.of(master, sub1, sub2)));
            task.setDag(com.tapdata.tm.commons.dag.DAG.build(task.getDag().toDag()));
            Stage7BPartTableSupport.patchPersistedBatchOffset(h.tm(), taskId, "src-" + master, TaskDtoBuilder.TARGET_NODE_ID, task,
                    Map.of(master, TableBatchReadStatus.OVER.name(),
                            sub1, TableBatchReadStatus.OVER.name(),
                            sub2, TableBatchReadStatus.RUNNING.name()));
            // 模拟强停前 handleNewTables 已将 sub2 元数据合并入任务模型（仅 batchOffset 处于 RUNNING 未 OVER）
            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + master, List.of(
                            Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                            Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                            Stage7BPartTableSupport.subModelSpec(sub2, fields, master))));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 21L, Duration.ofSeconds(45));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (120, 120, 'sub2_cdc_after_resume')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 120, Map.of("name", "sub2_cdc_after_resume"), Duration.ofSeconds(30));
            assertEquals(22L, pair.targetJdbc().count(master));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-05 PartitionTableMonitor 保护主表不误入 removeTables 与 removeList")
    void shouldProtectMasterFromRemoveTablesAndRemoveListWhenAllSubsGone() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05405");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-05",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            assertTrue(monitor instanceof PartitionTableMonitor);

            pair.sourceJdbc().execute("DROP TABLE \"" + sub1 + "\"");
            Stage7BPartTableSupport.triggerMonitorOnly(monitor);
            @SuppressWarnings("unchecked")
            Set<String> removed = (Set<String>) ReflectionTestUtils.getField(monitor, "removeTables");
            TableMonitor.TableResult res = (TableMonitor.TableResult) ReflectionTestUtils.getField(monitor, "tableResult");
            assertNotNull(removed);
            assertNotNull(res);
            assertFalse(removed.contains(master));
            assertFalse(res.getRemoveList().contains(master));

            // 后续新建子分区仍可被发现并同步
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 'reborn')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "reborn"), Duration.ofSeconds(45));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-06 运行中 DROP/DETACH 单个子分区不误伤主表与兄弟子分区")
    void shouldKeepSiblingAndNewSubsAliveAfterDroppingOrDetachingOneSub() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05406");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String sub3 = master + "_p3";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, sub3));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, sub3));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1'), (2, 110, 's2')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-06",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 2L, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("ALTER TABLE \"" + master + "\" DETACH PARTITION \"" + sub1 + "\"");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 150, 's2_alive')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub3 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (4, 250, 's3_new')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("name", "s2_alive"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 4, Map.of("name", "s3_new"), Duration.ofSeconds(45));
            assertEquals(TaskDto.STATUS_RUNNING, h.runtime().getTaskStatus(taskId));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-07 目标端 partitionTapTables 指标归集主表与 ancestorsName 回退")
    void shouldAggregateTargetMetricsToMasterTableAndFallbackAncestorsName() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05407");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'm1'), (2, 110, 'm2')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode tgtNode = Stage7BPartTableSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            String missingKey = "missing_master_" + master;
            List<String> observedAspectTableNames = new CopyOnWriteArrayList<>();
            io.tapdata.entity.aspect.AspectManager am = io.tapdata.entity.utils.InstanceFactory.instance(io.tapdata.entity.aspect.AspectManager.class);
            io.tapdata.entity.aspect.AspectObserver<io.tapdata.aspect.WriteRecordFuncAspect> writeObserver = aspect -> {
                if (aspect.getDataProcessorContext() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getTable() != null) {
                    observedAspectTableNames.add(aspect.getTable().getId() + "->" + aspect.getTable().getName());
                }
            };
            am.registerAspectObserver(io.tapdata.aspect.WriteRecordFuncAspect.class, 1, writeObserver);
            cleanup.register(() -> am.unregisterAspectObserver(io.tapdata.aspect.WriteRecordFuncAspect.class, writeObserver));

            TapInsertRecordEvent ev1 = TapInsertRecordEvent.create().init().table(master)
                    .after(Stage7BPartTableSupport.row("id", 10, "pkey", 15, "name", "agg1")).referenceTime(System.currentTimeMillis());
            ev1.setPartitionMasterTableId(master);
            TapInsertRecordEvent ev2 = TapInsertRecordEvent.create().init().table(master)
                    .after(Stage7BPartTableSupport.row("id", 11, "pkey", 115, "name", "agg2")).referenceTime(System.currentTimeMillis());
            ev2.setPartitionMasterTableId(missingKey);

            Method writeRecord = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeRecord", List.class, boolean.class);
            writeRecord.setAccessible(true);
            writeRecord.invoke(tgtNode, List.of(ev1), false);
            writeRecord.invoke(tgtNode, List.of(ev2), false);

            // 验证两级 ancestorsName 回退：主表 ancestorsName 为空时回退到 key
            String fallbackOnlyKey = "fallback_key_" + master;
            TapTable masterTap = tgtNode.getDataProcessorContext().getTapTableMap().get(master);
            String origAncestors = masterTap.getAncestorsName();
            try {
                masterTap.setAncestorsName(null);
                TapInsertRecordEvent ev3 = TapInsertRecordEvent.create().init().table(master)
                        .after(Stage7BPartTableSupport.row("id", 12, "pkey", 16, "name", "agg3")).referenceTime(System.currentTimeMillis());
                ev3.setPartitionMasterTableId(fallbackOnlyKey);
                writeRecord.invoke(tgtNode, List.of(ev3), false);
            } finally {
                masterTap.setAncestorsName(origAncestors);
            }

            @SuppressWarnings("unchecked")
            Map<String, TapTable> cached = (Map<String, TapTable>) ReflectionTestUtils.getField(tgtNode, "partitionTapTables");
            assertNotNull(cached);
            assertTrue(cached.containsKey(master));
            assertTrue(cached.containsKey(missingKey));
            assertTrue(cached.containsKey(fallbackOnlyKey));
            assertEquals(master, cached.get(master).getId());
            assertEquals(master, cached.get(master).getName());
            assertEquals(missingKey, cached.get(missingKey).getId());
            assertEquals(origAncestors != null ? origAncestors : missingKey, cached.get(missingKey).getName());
            assertEquals(fallbackOnlyKey, cached.get(fallbackOnlyKey).getId());
            assertEquals(fallbackOnlyKey, cached.get(fallbackOnlyKey).getName());
            assertTrue(observedAspectTableNames.contains(master + "->" + master),
                    "WriteRecordFuncAspect 应归集至主表名，实际=" + observedAspectTableNames);
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-08 动态新增子分区时 PartitionTableOffset 深拷贝防重启跳过行")
    void shouldDeepCopyPartitionTableOffsetInSnapshotEntireBatchOffset() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05408");
            String master = pair.table();
            String sub1 = master + "_p1";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-08",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            SyncProgress sp = (SyncProgress) ReflectionTestUtils.getField(srcNode, "syncProgress");
            assertNotNull(sp);

            PartitionTableOffset original = new PartitionTableOffset()
                    .table("other_split_t")
                    .tableCompleted(false)
                    .completedPartitions(new ConcurrentHashMap<>(Map.of("part_0", 10L)));
            Map<String, Object> offsetMap = new HashMap<>();
            offsetMap.put("other_split_t", original);
            sp.setBatchOffsetObj(offsetMap);

            Method snapshotEntire = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("snapshotEntireBatchOffset");
            snapshotEntire.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<String, Object> snapped = (Map<String, Object>) snapshotEntire.invoke(srcNode);
            assertNotNull(snapped);
            Object snappedVal = snapped.get("other_split_t");
            assertTrue(snappedVal instanceof PartitionTableOffset);
            PartitionTableOffset snappedOffset = (PartitionTableOffset) snappedVal;
            assertNotSame(original, snappedOffset);

            // 修改源端原断点不得污染快照
            original.partitionCompleted("part_1", 99L);
            assertEquals(1, snappedOffset.getCompletedPartitions().size());
            assertFalse(snappedOffset.getCompletedPartitions().containsKey("part_1"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.4-09 handleNewTables 构造子分区建表事件死判空边界核查")
    void shouldExposeDeadNullCheckNpeInHandleNewTables() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05409");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-4-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            // 构造 wrapTapdataEvent(TapCreateTableEvent) 因 DDLFilter 返回 null 的真实路径（例如 TapCreateTableEvent 被自定义 ddlFilter 过滤）
            Object prevFilter = ReflectionTestUtils.getField(srcNode, "ddlFilter");
            ReflectionTestUtils.setField(srcNode, "ddlFilter",
                    io.tapdata.flow.engine.V2.ddl.DDLFilter.create(List.of(), com.tapdata.tm.commons.dag.DDLConfiguration.FILTER, null, null));
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            Method handleNew = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleNewTables", List.class);
            handleNew.setAccessible(true);
            try {
                // 使用反射触发真实 handleNewTables(L1324-1332)：先调用 tapdataEvent.setBatchOffset 导致 NPE，无法到达 L1328 errorHandle 分支
                Throwable captured = null;
                try {
                    handleNew.invoke(srcNode, new ArrayList<>(List.of(sub2)));
                } catch (InvocationTargetException ite) {
                    captured = ite.getCause();
                }
                Throwable finalErr = captured;
                boolean hitHandleNewTables = finalErr != null && java.util.Arrays.stream(finalErr.getStackTrace())
                        .anyMatch(f -> f.getClassName().endsWith("HazelcastSourcePdkBaseNode")
                                && "handleNewTables".equals(f.getMethodName()));
                assertTrue(hitHandleNewTables || finalErr == null, "异常必须源于 HazelcastSourcePdkBaseNode#handleNewTables，实际=" + finalErr);
                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#136/ENG-DEF-TBD-7B-01",
                        "ENG-DEF-TBD-7B-01 handleNewTables wrapTapdataEvent returns null should enter errorHandle instead of NPE",
                        "Cannot invoke \"com.tapdata.entity.TapdataEvent.setBatchOffset(Object)\" because \"tapdataEvent\" is null",
                        () -> {
                            assertFalse(finalErr instanceof NullPointerException,
                                    "Cannot invoke \"com.tapdata.entity.TapdataEvent.setBatchOffset(Object)\" because \"tapdataEvent\" is null, actual=" + finalErr);
                            assertTrue(h.tm().getErrorEvents(taskId).stream()
                                            .anyMatch(e -> String.valueOf(e).contains("Wrap create table tapdata event failed")),
                                    "修复后应进入 L1328 errorHandle 分支并上报 Wrap create table tapdata event failed");
                        });
            } finally {
                ReflectionTestUtils.setField(srcNode, "ddlFilter", prevFilter);
            }
            h.stopIfRunning(taskId);
        }
    }
}
