package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.SourceDynamicTableAspect;
import io.tapdata.engine.it.Stage7BPartTableSupport.CleanupScope;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapSubPartitionTableInfo;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.ddl.DDLFilter;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.PartitionTableMonitor;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ReleaseOnly
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@DisplayName("Stage 7B [ENG-05.2] 运行中动态新增子分区监控与空父表起步自动同步（PostgreSQL，release-only）")
class PartitionTableDynamicMonitorPostgresIT {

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
    @DisplayName("ENG-06-09 分区表→分区表全量+增量同步及运行中动态新增子分区自动同步")
    void shouldSyncPartitionTableAndAutoCaptureRuntimeNewSubPartition() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p609");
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
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'init_1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-06-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "init_1"), Duration.ofSeconds(30));
            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'upd_1' WHERE id = 1 AND pkey = 10");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "upd_1"), Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 'new_sub_snap'), (3, 150, 'new_sub_2')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 3L, Duration.ofSeconds(45));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (4, 180, 'new_sub_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 4, Map.of("pkey", 180, "name", "new_sub_cdc"), Duration.ofSeconds(30));
            assertEquals(4L, pair.targetJdbc().count(master));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-01 普通选表模式启用 PartitionTableMonitor 动态挂载新子分区")
    void shouldStartPartitionTableMonitorForNormalSelectionAndSyncNewSub() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05201");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-01",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            Method needPart = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("needDynamicPartitionTable");
            needPart.setAccessible(true);
            assertTrue((boolean) needPart.invoke(srcNode));
            assertNull(Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.TABLE_MONITOR));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertInstanceOf(PartitionTableMonitor.class, monitor);

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 130, 'dyn_sub2')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "dyn_sub2"), Duration.ofSeconds(45));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 140, 'dyn_sub2_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("name", "dyn_sub2_cdc"), Duration.ofSeconds(30));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-02 正则选表模式启用 TableMonitor 并发新增普通表与新子分区")
    void shouldUseTableMonitorInExpressionModeAndCaptureNormalAndSubPartition() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05202");
            String prefix = pair.table();
            String master = prefix + "_ord";
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String newNormal = prefix + "_new";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, newNormal));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, newNormal));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'ord_init')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-02",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + ".*", true, "All");
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + prefix);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + prefix, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.TABLE_MONITOR);
            assertNotNull(monitor);
            assertFalse(monitor instanceof PartitionTableMonitor);

            pair.sourceJdbc().execute("CREATE TABLE \"" + newNormal + "\" (id INT PRIMARY KEY, pkey INT NOT NULL, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + newNormal + "\" VALUES (10, 1, 'nn_init')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 110, 'sub2_init')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newNormal, "id", 10, Map.of("name", "nn_init"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "sub2_init"), Duration.ofSeconds(45));
            pair.sourceJdbc().execute("INSERT INTO \"" + newNormal + "\" VALUES (11, 2, 'nn_cdc')");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 150, 'sub2_cdc')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), newNormal, "id", 11, Map.of("name", "nn_cdc"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("name", "sub2_cdc"), Duration.ofSeconds(30));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-03 loadSubTableByPartitionTable 重复扫描去重不重复重启")
    void shouldDeduplicateRepeatedMonitorScansWithoutRestarting() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05203");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-03",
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 's2')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "s2"), Duration.ofSeconds(45));

            // 连续触发 3 轮扫描，校验 addList 为空且不重复重启连接器
            Object runnerBefore = ReflectionTestUtils.getField(srcNode, "associateId");
            for (int i = 0; i < 3; i++) {
                Stage7BPartTableSupport.triggerMonitorOnly(monitor);
                TableMonitor.TableResult res = (TableMonitor.TableResult) ReflectionTestUtils.getField(monitor, "tableResult");
                assertNotNull(res);
                assertTrue(res.getAddList().isEmpty(), "第 " + (i + 1) + " 轮重复扫描 addList 应为空，实际=" + res.getAddList());
            }
            assertEquals(runnerBefore, ReflectionTestUtils.getField(srcNode, "associateId"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-04 运行中连续挂多子分区合并主表定义与主表元数据同步")
    void shouldMergeMultipleNewSubsIntoMasterDefinitionAndMetadata() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05204");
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
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-04",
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub3 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 's2'), (3, 220, 's3')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 3L, Duration.ofSeconds(45));
            TapTable masterTap = srcNode.getConnectorNode().getConnectorContext().getTableMap().get(master);
            List<String> subNames = masterTap.getPartitionInfo().getSubPartitionTableInfo().stream()
                    .map(TapSubPartitionTableInfo::getTableName).collect(Collectors.toList());
            assertTrue(subNames.containsAll(List.of(sub1, sub2, sub3)));
            assertEquals(subNames.size(), subNames.stream().distinct().count());

            Object wsObj = ReflectionTestUtils.getField(srcNode, "transformerWsMessageDto");
            assertNotNull(wsObj);
            @SuppressWarnings("unchecked")
            List<MetadataInstancesDto> metas = (List<MetadataInstancesDto>) ReflectionTestUtils.getField(wsObj, "metadataInstancesDtoList");
            assertNotNull(metas);
            MetadataInstancesDto masterMeta = metas.stream()
                    .filter(m -> master.equals(m.getName()) && m.getPartitionInfo() != null)
                    .findFirst().orElse(null);
            assertNotNull(masterMeta);
            List<String> metaSubs = masterMeta.getPartitionInfo().getSubPartitionTableInfo().stream()
                    .map(TapSubPartitionTableInfo::getTableName).collect(Collectors.toList());
            assertTrue(metaSubs.containsAll(List.of(sub1, sub2, sub3)));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-05 checkSubPartitionTableHasBeCreated 幂等去重边界")
    void shouldDeduplicateAlreadyCreatedSubPartitionInHandleNewTables() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05205");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-05",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TapTable existingSub = Stage7BPartTableSupport.tapRangeTable(
                    sub1, Stage7BPartTableSupport.subRangePartition(sub1), master);
            Method checkCreated = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("checkSubPartitionTableHasBeCreated", TapTable.class);
            checkCreated.setAccessible(true);
            assertTrue((boolean) checkCreated.invoke(srcNode, existingSub));

            @SuppressWarnings("unchecked")
            List<String> newTablesBefore = new ArrayList<>((List<String>) ReflectionTestUtils.getField(srcNode, "newTables"));
            Method handleNew = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleNewTables", List.class);
            handleNew.setAccessible(true);
            handleNew.invoke(srcNode, new ArrayList<>(List.of(sub1)));
            @SuppressWarnings("unchecked")
            List<String> newTablesAfter = (List<String>) ReflectionTestUtils.getField(srcNode, "newTables");
            assertEquals(newTablesBefore, newTablesAfter);
            assertEquals(1L, pair.targetJdbc().count(master));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-06 DDLConfiguration=FILTER 下子分区建表绕过 DDLFilter 放行")
    void shouldBypassDdlFilterForSubPartitionCreateButFilterNormalAlter() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05206");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            Stage7BPartTableSupport.enablePgDdlTrigger(pair.sourceSpec(), pair.sourceJdbc(), cleanup);
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-06",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.FILTER, Collections.emptyList());
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            DDLFilter ddlFilter = (DDLFilter) ReflectionTestUtils.getField(srcNode, "ddlFilter");
            assertNotNull(ddlFilter);
            TapTable sub2Tap = Stage7BPartTableSupport.tapRangeTable(sub2, Stage7BPartTableSupport.subRangePartition(sub2), master);
            TapCreateTableEvent sub2Ev = new TapCreateTableEvent().table(sub2Tap);
            sub2Ev.setTableId(sub2);
            assertTrue(ddlFilter.test(sub2Ev));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 130, 'flt_sub2')");
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "flt_sub2"), Duration.ofSeconds(45));

            // 普通加列 DDL 在 FILTER 下必须被过滤，目标表不应出现 extra_flt 列
            pair.sourceJdbc().execute("ALTER TABLE \"" + master + "\" ADD COLUMN extra_flt VARCHAR(32)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 140, 'after_alter', 'x')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("name", "after_alter"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().columnOrder(master).contains("extra_flt"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-07 DDLConfiguration=ERROR 下子分区建表不误抛 ENCOUNTERED_DDL_EVENT_REPORT_ERROR")
    void shouldNotThrowEncounteredDdlErrorForSubPartitionCreate() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05207");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.ERROR, Collections.emptyList());
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 130, 'err_mode_ok')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "err_mode_ok"), Duration.ofSeconds(45));
            assertEquals(TaskDto.STATUS_RUNNING, h.runtime().getTaskStatus(taskId));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-08 无子分区空父表起步（普通选表）运行中建首子表自动发现")
    void shouldStartMonitorForEmptyMasterAndDiscoverFirstSubInNormalMode() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05208");
            String master = pair.table();
            String sub1 = master + "_first";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-08",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, null)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            Method containsMaster = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("containsMasterPartitionTable");
            containsMaster.setAccessible(true);
            assertTrue((boolean) containsMaster.invoke(srcNode));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertInstanceOf(PartitionTableMonitor.class, monitor);

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'first_i')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "first_i"), Duration.ofSeconds(45));

            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'first_u' WHERE id = 1 AND pkey = 10");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "first_u"), Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 1 AND pkey = 10");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 0L, Duration.ofSeconds(30));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-09 无子分区空父表起步（正则选表）首子表合并空 subPartitionTableInfo 安全")
    void shouldSafelyMergeFirstSubWhenMasterSubListIsNullInExpressionMode() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05209");
            String master = pair.table();
            String sub1 = master + "_first";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + master + ".*", true, "All");
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, null)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TapTable masterTap = srcNode.getConnectorNode().getConnectorContext().getTableMap().get(master);
            assertNull(masterTap.getPartitionInfo().getSubPartitionTableInfo());
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.TABLE_MONITOR);
            assertNotNull(monitor);

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 15, 'expr_first')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "expr_first"), Duration.ofSeconds(45));
            List<TapSubPartitionTableInfo> merged = srcNode.getConnectorNode().getConnectorContext().getTableMap()
                    .get(master).getPartitionInfo().getSubPartitionTableInfo();
            assertNotNull(merged);
            assertTrue(merged.stream().anyMatch(i -> sub1.equals(i.getTableName())));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-10 PartitionTableMonitor 添加 masterTableName 时排除 missingTableNames 误报")
    void shouldExcludeMasterTableIdFromMissingTableNamesLog() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05210");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-10",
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

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 's2')");
            Stage7BPartTableSupport.triggerMonitorOnly(monitor);
            TableMonitor.TableResult res = (TableMonitor.TableResult) ReflectionTestUtils.getField(monitor, "tableResult");
            assertNotNull(res);
            assertTrue(res.getAddList().contains(master));

            Method handleMethod = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleTableMonitorResult");
            handleMethod.setAccessible(true);
            handleMethod.invoke(srcNode);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "s2"), Duration.ofSeconds(45));
            boolean misreported = h.tm().getMonitoringLogs(taskId).stream()
                    .map(String::valueOf)
                    .anyMatch(msg -> msg.contains("no longer exist and will be ignored") && msg.contains(master));
            assertFalse(misreported, "日志不应误报主表 " + master + " 不存在");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-11 子分区建表事件在 Aspect 过滤但仍入 newTables 与目标 updateMetadata")
    void shouldFilterSubCreateEventFromAspectWhileKeepingNewTablesAndUpdatingMasterMetadata() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05211");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-11",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode tgtNode =
                    Stage7BPartTableSupport.awaitRunningTargetDataNode(
                            h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            List<MetadataInstancesDto> recordedUpdates = new CopyOnWriteArrayList<>();
            List<MetadataInstancesDto> recordedInserts = new CopyOnWriteArrayList<>();
            @SuppressWarnings("unchecked")
            Map<String, MetadataInstancesDto> origUpdates =
                    (Map<String, MetadataInstancesDto>) ReflectionTestUtils.getField(tgtNode, "updateMetadata");
            @SuppressWarnings("unchecked")
            List<MetadataInstancesDto> origInserts =
                    (List<MetadataInstancesDto>) ReflectionTestUtils.getField(tgtNode, "insertMetadata");
            Map<String, MetadataInstancesDto> trackingUpdates = new java.util.concurrent.ConcurrentHashMap<>() {
                @Override
                public MetadataInstancesDto put(String key, MetadataInstancesDto value) {
                    if (value != null) {
                        recordedUpdates.add(value);
                    }
                    return super.put(key, value);
                }

                @Override
                public void putAll(Map<? extends String, ? extends MetadataInstancesDto> m) {
                    if (m != null) {
                        recordedUpdates.addAll(m.values());
                    }
                    super.putAll(m);
                }
            };
            if (origUpdates != null) {
                trackingUpdates.putAll(origUpdates);
            }
            List<MetadataInstancesDto> trackingInserts = new CopyOnWriteArrayList<>() {
                @Override
                public boolean add(MetadataInstancesDto dto) {
                    if (dto != null) {
                        recordedInserts.add(dto);
                    }
                    return super.add(dto);
                }

                @Override
                public boolean addAll(java.util.Collection<? extends MetadataInstancesDto> c) {
                    if (c != null) {
                        recordedInserts.addAll(c);
                    }
                    return super.addAll(c);
                }
            };
            if (origInserts != null) {
                trackingInserts.addAll(origInserts);
            }
            ReflectionTestUtils.setField(tgtNode, "updateMetadata", trackingUpdates);
            ReflectionTestUtils.setField(tgtNode, "insertMetadata", trackingInserts);

            AtomicReference<SourceDynamicTableAspect> captured = new AtomicReference<>();
            AtomicReference<List<String>> capturedNewTables = new AtomicReference<>(List.of());
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<SourceDynamicTableAspect> observer = aspect -> {
                if (aspect.getDataProcessorContext() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && SourceDynamicTableAspect.DYNAMIC_TABLE_TYPE_ADD == aspect.getType()) {
                    captured.set(aspect);
                    @SuppressWarnings("unchecked")
                    List<String> nt = (List<String>) ReflectionTestUtils.getField(srcNode, "newTables");
                    capturedNewTables.set(nt == null ? List.of() : new ArrayList<>(nt));
                }
            };
            am.registerAspectObserver(SourceDynamicTableAspect.class, 1, observer);
            cleanup.register(() -> am.unregisterAspectObserver(SourceDynamicTableAspect.class, observer));

            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 's2')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("name", "s2"), Duration.ofSeconds(45));
            SourceDynamicTableAspect aspect = captured.get();
            assertNotNull(aspect);
            assertTrue(aspect.getTapdataEvents() == null || aspect.getTapdataEvents().isEmpty(),
                    "SourceDynamicTableAspect.normalDDLEvents 应剔除子分区建表事件");
            assertFalse(aspect.getTables().contains(sub2));
            assertTrue(capturedNewTables.get().contains(sub2),
                    "触发 Aspect 瞬间 newTables 应保留 sub2 以触发补全量，实际=" + capturedNewTables.get());
            assertTrue(recordedUpdates.stream().anyMatch(m -> master.equals(m.getName()) || master.equals(m.getOriginalName())),
                    "目标端 updateMetadata 应写入主表 " + master + "，实际=" + recordedUpdates.stream().map(MetadataInstancesDto::getName).toList());
            assertFalse(recordedInserts.stream().anyMatch(m -> sub2.equals(m.getName()) || master.equals(m.getName())),
                    "目标端 insertMetadata 不得写入 sub2 或 master，实际=" + recordedInserts.stream().map(MetadataInstancesDto::getName).toList());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.2-12 纯全量或关闭 syncSourcePartitionTableEnable 时不启动 PartitionTableMonitor")
    void shouldNotStartPartitionTableMonitorForFullSyncOrDisabledSourceSwitch() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05212");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskDisabled = h.newObjectIdHex();
            String taskFull = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskDisabled));
            cleanup.register(() -> h.stopIfRunning(taskDisabled));
            cleanup.register(() -> h.stopIfRunning(taskFull));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            List<TaskFixture.TableModelSpec> models = List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master));

            // (a) syncSourcePartitionTableEnable=false -> 不启动 PartitionTableMonitor
            TaskDto dtoDisabled = TaskDtoBuilder.buildMigrateTask(taskDisabled, "eng-05-2-12a",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(dtoDisabled, h);
            Stage7BPartTableSupport.setPartitionSync(dtoDisabled, false, false);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), dtoDisabled, models, "src-dis-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskDisabled, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNodeDis = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskDisabled, "src-dis-" + master, Duration.ofSeconds(20));
            Method needPart = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("needDynamicPartitionTable");
            needPart.setAccessible(true);
            assertFalse((boolean) needPart.invoke(srcNodeDis));
            assertNull(Stage7BPartTableSupport.findRunningTableMonitor(srcNodeDis, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR));
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 'should_not_sync_dis')");
            io.tapdata.testsupport.util.ItAssertions.assertRemainsTrue(Duration.ofSeconds(3), () -> {
                try {
                    return pair.targetJdbc().count(master) == 1L;
                } catch (Exception e) {
                    return false;
                }
            }, "关闭 syncSourcePartitionTableEnable 时新建子分区 sub2 不得自动同步");
            h.stopCleanly(taskDisabled);

            // (b) syncType=INITIAL_SYNC -> 不启动 PartitionTableMonitor，运行期新建子分区不会同步
            String fullMaster = master + "_full";
            String fullSub1 = fullMaster + "_p1";
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), fullMaster, fullSub1));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), fullMaster, fullSub1));
            pair.sourceJdbc().execute("CREATE TABLE \"" + fullMaster + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + fullSub1 + "\" PARTITION OF \"" + fullMaster + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + fullMaster + "\" VALUES (1, 10, 'full_s1')");
            List<TaskFixture.TableModelSpec> fullModels = List.of(
                    Stage7BPartTableSupport.masterModelSpec(fullMaster, fields, List.of(fullSub1)),
                    Stage7BPartTableSupport.subModelSpec(fullSub1, fields, fullMaster));

            TaskDto dtoFull = TaskDtoBuilder.buildFullSyncTask(taskFull, "eng-05-2-12b",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(fullMaster, fullSub1));
            dtoFull.setType(ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage7BPartTableSupport.initTaskMetrics(dtoFull, h);
            Stage7BPartTableSupport.setPartitionSync(dtoFull, true, true);
            TaskFixture.prepareCustom(h.runtime(), dtoFull, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, fullModels));
            h.runtime().submitTask(dtoFull);
            h.trackTask(taskFull);
            h.runtime().awaitTaskStatus(taskFull, 90, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, pair.targetJdbc().count(fullMaster));
            // 校验纯全量模式下 needDynamicPartitionTable 必为 false
            TaskDto probeFull = TaskDtoBuilder.buildFullSyncTask(h.newObjectIdHex(), "eng-05-2-12-probe",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(probeFull, h);
            Stage7BPartTableSupport.setPartitionSync(probeFull, true, true);
            Object savedSyncType = ReflectionTestUtils.getField(srcNodeDis, "syncType");
            Object savedEnable = ReflectionTestUtils.getField(srcNodeDis, "syncSourcePartitionTableEnable");
            try {
                ReflectionTestUtils.setField(srcNodeDis, "syncType", io.tapdata.flow.engine.V2.util.SyncTypeEnum.INITIAL_SYNC);
                ReflectionTestUtils.setField(srcNodeDis, "syncSourcePartitionTableEnable", Boolean.TRUE);
                assertFalse((boolean) needPart.invoke(srcNodeDis));
            } finally {
                ReflectionTestUtils.setField(srcNodeDis, "syncType", savedSyncType);
                ReflectionTestUtils.setField(srcNodeDis, "syncSourcePartitionTableEnable", savedEnable);
            }
        }
    }

    @Test
    @DisplayName("ENG-05.2-13 handleNewTables 主表已存在分支 masterAndNewMasterTable 未消费边界核查")
    void shouldExposeMasterOnlyCallbackUnconsumedByMasterAndNewMasterTable() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05213");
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
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-2-13",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            Method handleNew = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleNewTables", List.class);
            handleNew.setAccessible(true);

            // 临时移除 sub1->master 映射（等价空父表起步），使 table.contains(master)==false 真正命中 L1268 masterAndNewMasterTable.put(...)
            @SuppressWarnings("unchecked")
            Map<String, TapTable> subMasterMap = (Map<String, TapTable>) ReflectionTestUtils.getField(srcNode, "partitionTableSubMasterMap");
            assertNotNull(subMasterMap);
            TapTable savedSub1 = subMasterMap.remove(sub1);
            try {
                List<String> masterOnly = new ArrayList<>(List.of(master));
                boolean res = (boolean) handleNew.invoke(srcNode, masterOnly);
                assertFalse(res);
                assertFalse(masterOnly.contains(master));
                TapTable masterAfterMasterOnly = srcNode.getConnectorNode().getConnectorContext().getTableMap().get(master);
                assertFalse(masterAfterMasterOnly.getPartitionInfo().getSubPartitionTableInfo().stream()
                        .anyMatch(i -> sub2.equals(i.getTableName())));
            } finally {
                if (savedSub1 != null) {
                    subMasterMap.put(sub1, savedSub1);
                }
            }

            // 传入新子表名时才能经 mergeSubInfoIntoMasterTableIfNeed 更新主表分区定义
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 's2_ok')");
            List<String> withSub = new ArrayList<>(List.of(master, sub2));
            handleNew.invoke(srcNode, withSub);
            TapTable masterAfterSub = srcNode.getConnectorNode().getConnectorContext().getTableMap().get(master);
            assertTrue(masterAfterSub.getPartitionInfo().getSubPartitionTableInfo().stream()
                    .anyMatch(i -> sub2.equals(i.getTableName())));
            h.stopCleanly(taskId);
        }
    }
}
