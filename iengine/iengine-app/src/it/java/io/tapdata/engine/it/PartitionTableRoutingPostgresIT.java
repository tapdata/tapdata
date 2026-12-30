package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage7BPartTableSupport.CleanupScope;
import io.tapdata.engine.it.Stage7BPartTableSupport.PartEndpoint;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.testsupport.ItAwait;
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

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ReleaseOnly
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@DisplayName("Stage 7B [ENG-05.1] 主子分区识别、双开关组合与多种分区类型路由（PostgreSQL，release-only）")
class PartitionTableRoutingPostgresIT {

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.open();
        Stage7BPartTableSupport.registerStage7BSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-06-10 分区表→普通表合一、分区表与普通表混跑、分区表叠加加工节点同步")
    void shouldMergeIntoNormalTableMixWithNormalTableAndWorkWithRenameProcessor() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p610");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String sub3 = master + "_p3";
            String normal = h.uniqueTable("p610_norm");
            String renamedMaster = "ods_" + master;
            String renamedNormal = "ods_" + normal;
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, sub3, normal, renamedMaster, renamedNormal));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, sub3, normal));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'r1'), (2, 110, 'r2')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + normal + "\" (id INT PRIMARY KEY, pkey INT NOT NULL, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + normal + "\" VALUES (10, 1, 'norm_1')");

            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "eng-06-10",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(master, normal))
                    .addTableRename("rename-ods", "ods_", "", "", null)
                    .build();
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, false);
            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master),
                    TaskFixture.TableModelSpec.table(normal, fields)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), renamedMaster, 2L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), renamedNormal, 1L, Duration.ofSeconds(30));
            assertNull(Stage7BPartTableSupport.queryPgPartitionStrategy(pair.targetJdbc(), renamedMaster));
            assertFalse(pair.targetJdbc().tableExists(master));
            assertFalse(pair.targetJdbc().tableExists(sub1));
            assertFalse(pair.targetJdbc().tableExists(sub2));

            // 运行期新增子分区并向分区表和普通表同时写 CDC
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub3 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 210, 'r3')");
            pair.sourceJdbc().execute("INSERT INTO \"" + normal + "\" VALUES (11, 2, 'norm_2')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            if (monitor != null) {
                Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            }

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), renamedMaster, "id", 3, Map.of("pkey", 210, "name", "r3"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), renamedNormal, "id", 11, Map.of("name", "norm_2"), Duration.ofSeconds(30));
            assertEquals(3L, pair.targetJdbc().count(renamedMaster));
            assertEquals(2L, pair.targetJdbc().count(renamedNormal));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-03 syncSource=true × syncTarget=true（分区→分区）建主表滤子表")
    void shouldCreateMasterAndFilterSubsWhenBothPartitionSwitchesEnabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint tgtEp = PartEndpoint.create("s7b_051_03_tgt")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05103");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskPartTarget = h.newObjectIdHex();
            String taskPgTarget = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskPartTarget));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskPgTarget));
            cleanup.register(() -> h.stopIfRunning(taskPartTarget));
            cleanup.register(() -> h.stopIfRunning(taskPgTarget));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'a'), (2, 110, 'b')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            List<TaskFixture.TableModelSpec> models = List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master));

            // (a) 真实 PG 源 → 支持 CreatePartitionTableFunction 的目标：验证 Engine 过滤子表仅建主表且仅从主表读全量
            TaskFixture.ConnSpec tgtSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtEp.hubKey());
            TaskDto dtoA = TaskDtoBuilder.buildMigrateTask(taskPartTarget, "eng-05-1-03a", pair.sourceSpec().id, tgtSpec.id, List.of(master, sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(dtoA, h);
            Stage7BPartTableSupport.setPartitionSync(dtoA, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), tgtSpec, dtoA, models, "src-a-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskPartTarget, Duration.ofSeconds(30));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCalls().size() == 2,
                    "Engine 应通过主表全量读取恰好 2 行");
            assertTrue(tgtEp.createMasterCalls().contains(master));
            assertFalse(tgtEp.createdTables().contains(sub1));
            assertFalse(tgtEp.createdTables().contains(sub2));
            assertTrue(tgtEp.createNormalCalls().isEmpty());
            h.stopCleanly(taskPartTarget);

            // (b) 真实 PG 源 → 真实 PG 目标：校验源过滤子表仅读主表、数据逐行一致及目标物理 pg_inherits 状态
            TaskDto dtoB = TaskDtoBuilder.buildMigrateTask(taskPgTarget, "eng-05-1-03b", pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(dtoB, h);
            Stage7BPartTableSupport.setPartitionSync(dtoB, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), dtoB, models, "src-b-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskPgTarget, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 2L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("pkey", 10, "name", "a"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("pkey", 110, "name", "b"), Duration.ofSeconds(30));
            assertEquals(List.of(sub1, sub2), Stage7BPartTableSupport.queryPgInherits(pair.sourceJdbc(), master));
            // 校验目标端不会建出孤立子表（PG connector 2.12.0 未实现 CreatePartitionTableFunction，目标端落普通表无 pg_inherits）
            assertFalse(pair.targetJdbc().tableExists(sub1));
            assertFalse(pair.targetJdbc().tableExists(sub2));
            h.stopCleanly(taskPgTarget);
        }
    }

    @Test
    @DisplayName("ENG-05.1-04 syncSource=false × syncTarget=false（仅同步子表去分区化）")
    void shouldDeparitionSubsWhenBothSwitchesDisabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05104");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String dynMaster = master + "_dm";
            String dynSub = dynMaster + "_p1";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, dynMaster, dynSub));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, dynMaster, dynSub));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1'), (2, 120, 's2')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-04",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + master + ".*", true, "All");
            Stage7BPartTableSupport.setPartitionSync(task, false, false);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), sub1, "id", 1, Map.of("name", "s1"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), sub2, "id", 2, Map.of("name", "s2"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().tableExists(master));
            assertNull(Stage7BPartTableSupport.queryPgPartitionStrategy(pair.targetJdbc(), sub1));
            assertNull(Stage7BPartTableSupport.queryPgPartitionStrategy(pair.targetJdbc(), sub2));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            Method filterMethod = HazelcastSourcePdkDataNode.class.getDeclaredMethod("filterSubTableIfMasterExists");
            filterMethod.setAccessible(true);
            @SuppressWarnings("unchecked")
            java.util.Set<String> kept = (java.util.Set<String>) filterMethod.invoke(srcNode);
            assertTrue(kept.contains(sub1) && kept.contains(sub2));

            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.TABLE_MONITOR);
            assertNotNull(monitor);
            pair.sourceJdbc().execute("CREATE TABLE \"" + dynMaster + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + dynSub + "\" PARTITION OF \"" + dynMaster + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + dynMaster + "\" VALUES (3, 30, 'dyn_s1')");
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), dynSub, "id", 3, Map.of("name", "dyn_s1"), Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(dynMaster));
            assertNull(Stage7BPartTableSupport.queryPgPartitionStrategy(pair.targetJdbc(), dynSub));
            TapTable dynSubTable = srcNode.getDataProcessorContext().getTapTableMap().get(dynSub);
            assertNotNull(dynSubTable);
            assertNull(dynSubTable.getPartitionMasterTableId());
            assertNull(dynSubTable.getPartitionInfo());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-05 syncSource=false × syncTarget=true 组合行为核验")
    void shouldSyncSubsAsIndependentTablesWhenSourceDisabledAndTargetEnabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05105");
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
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 's1'), (2, 120, 's2')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-05",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, false, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            @SuppressWarnings("unchecked")
            Map<String, TapTable> subMasterMap = (Map<String, TapTable>) ReflectionTestUtils.getField(srcNode, "partitionTableSubMasterMap");
            assertNotNull(subMasterMap);
            assertTrue(subMasterMap.isEmpty());

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 25, 'cdc_s1')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), sub1, "id", 1, Map.of("name", "s1"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), sub1, "id", 3, Map.of("name", "cdc_s1"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), sub2, "id", 2, Map.of("name", "s2"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().tableExists(master));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-06 syncSource=true × syncTarget=false 组合跳过子表建表与元数据")
    void shouldSkipSubTableCreationAndMetadataWhenTargetDisabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05106");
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
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 15, 'i1'), (2, 150, 'i2')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-06",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, sub2));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, false);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 180, 'cdc_i3')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 3L, Duration.ofSeconds(30));
            assertNull(Stage7BPartTableSupport.queryPgPartitionStrategy(pair.targetJdbc(), master));
            boolean sub1Exists = pair.targetJdbc().tableExists(sub1);
            boolean sub2Exists = pair.targetJdbc().tableExists(sub2);
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub3 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (4, 220, 'cdc_sub3')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 4L, Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(sub3), "目标关闭分区同步时 CDC 新增子分区 sub3 不得建表");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#133/ENG-DEF-TBD-7B-02",
                    "ENG-DEF-TBD-7B-02 DatabaseNode.java:190-192 清空 partitionMasterTableId 穿透目标 createTable(810-814) 跳过守卫",
                    "ENG-DEF-TBD-7B-02 target sub tables must not be created, sub1Exists=true, sub2Exists=true",
                    () -> assertFalse(sub1Exists || sub2Exists,
                            "ENG-DEF-TBD-7B-02 target sub tables must not be created, sub1Exists=" + sub1Exists + ", sub2Exists=" + sub2Exists));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-07 PostgreSQL RANGE 分区表全量+增量及跨分区键 UPDATE 迁移")
    void shouldSyncRangePartitionTableAndCrossPartitionUpdate() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05107");
            String master = pair.table();
            String sub1 = master + "_r1";
            String sub2 = master + "_r2";
            String sub3 = master + "_r3";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, sub3));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, sub3));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub3 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'p1_init'), (2, 120, 'p2_init')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, sub2, sub3));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2, sub3)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub3, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 2L, Duration.ofSeconds(30));
            // 跨分区 UPDATE（pkey 10 -> 250），PG 内部执行 delete(sub1) + insert(sub3)
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 50, 'p1_cdc'), (4, 210, 'p3_cdc')");
            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET pkey = 250, name = 'moved_to_p3' WHERE id = 1 AND pkey = 10");
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 2 AND pkey = 120");

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 3L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("pkey", 250, "name", "moved_to_p3"), Duration.ofSeconds(30));
            assertEquals(0L, ((Number) pair.targetJdbc().queryRows(
                    "SELECT COUNT(*) AS cnt FROM \"" + master + "\" WHERE id = 1 AND pkey = 10").get(0).get("cnt")).longValue());
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 2));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-08 PostgreSQL LIST 分区表（含 DEFAULT 分区）全量+增量同步")
    void shouldSyncListPartitionTableIncludingDefaultPartition() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05108");
            String master = pair.table();
            String pEast = master + "_east";
            String pWest = master + "_west";
            String pDef = master + "_def";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, pEast, pWest, pDef));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, pEast, pWest, pDef));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, region VARCHAR(32) NOT NULL, name VARCHAR(64), PRIMARY KEY (id, region)) PARTITION BY LIST (region)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + pEast + "\" PARTITION OF \"" + master + "\" FOR VALUES IN ('east')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + pWest + "\" PARTITION OF \"" + master + "\" FOR VALUES IN ('west')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + pDef + "\" PARTITION OF \"" + master + "\" DEFAULT");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 'east', 'e1'), (2, 'west', 'w1'), (3, 'north', 'd1')");

            List<Field> fields = Stage7BPartTableSupport.pgListFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-08",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, pEast, pWest, pDef));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(pEast, pWest, pDef)),
                    Stage7BPartTableSupport.subModelSpec(pEast, fields, master),
                    Stage7BPartTableSupport.subModelSpec(pWest, fields, master),
                    Stage7BPartTableSupport.subModelSpec(pDef, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 3L, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (4, 'east', 'e2'), (5, 'south', 'd2')");
            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'd1_upd' WHERE id = 3 AND region = 'north'");
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 2 AND region = 'west'");

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 4L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("region", "north", "name", "d1_upd"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 5, Map.of("region", "south", "name", "d2"), Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 2));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-09 PostgreSQL HASH 分区表多子分区路由与全量+增量一致性")
    void shouldSyncHashPartitionTableWithFourModulusPartitions() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05109");
            String master = pair.table();
            List<String> subs = List.of(master + "_h0", master + "_h1", master + "_h2", master + "_h3");
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, subs.get(0), subs.get(1), subs.get(2), subs.get(3)));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, subs.get(0), subs.get(1), subs.get(2), subs.get(3)));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY HASH (id)");
            for (int i = 0; i < 4; i++) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + subs.get(i) + "\" PARTITION OF \"" + master + "\" FOR VALUES WITH (MODULUS 4, REMAINDER " + i + ")");
            }
            for (int i = 1; i <= 12; i++) {
                pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (" + i + ", " + i + ", 'h_init_" + i + "')");
            }

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            List<TaskFixture.TableModelSpec> models = new ArrayList<>();
            models.add(Stage7BPartTableSupport.masterModelSpec(master, fields, subs));
            for (String s : subs) {
                models.add(Stage7BPartTableSupport.subModelSpec(s, fields, master));
            }
            List<String> allTables = new ArrayList<>();
            allTables.add(master);
            allTables.addAll(subs);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-09",
                    pair.sourceSpec().id, pair.targetSpec().id, allTables);
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, models, "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            @SuppressWarnings("unchecked")
            Map<String, TapTable> subMasterMap = (Map<String, TapTable>) ReflectionTestUtils.getField(srcNode, "partitionTableSubMasterMap");
            assertNotNull(subMasterMap);
            for (String s : subs) {
                assertEquals(master, subMasterMap.get(s).getId());
            }

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 12L, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (13, 13, 'h_cdc_13'), (14, 14, 'h_cdc_14')");
            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'h_upd_5' WHERE id = 5");
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 1");

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 13L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 5, Map.of("name", "h_upd_5"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 14, Map.of("name", "h_cdc_14"), Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 1));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-10 PostgreSQL 多级复合分区（RANGE 下挂 LIST/HASH）同步")
    void shouldSyncMultiLevelCompositePartitionTable() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05110");
            String master = pair.table();
            String l1A = master + "_l1a";
            String l1B = master + "_l1b";
            String l2AE = master + "_l2ae";
            String l2AW = master + "_l2aw";
            String l2BE = master + "_l2be";
            String l2BW = master + "_l2bw";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, l1A, l1B, l2AE, l2AW, l2BE, l2BW));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, l1A, l1B, l2AE, l2AW, l2BE, l2BW));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, region VARCHAR(16) NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey, region)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + l1A + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100) PARTITION BY LIST (region)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + l1B + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200) PARTITION BY LIST (region)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + l2AE + "\" PARTITION OF \"" + l1A + "\" FOR VALUES IN ('east')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + l2AW + "\" PARTITION OF \"" + l1A + "\" FOR VALUES IN ('west')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + l2BE + "\" PARTITION OF \"" + l1B + "\" FOR VALUES IN ('east')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + l2BW + "\" PARTITION OF \"" + l1B + "\" FOR VALUES IN ('west')");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'east', 'ae'), (2, 20, 'west', 'aw'), (3, 120, 'east', 'be'), (4, 150, 'west', 'bw')");

            Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
            id.setPrimaryKeyPosition(1);
            Field pkey = TaskFixture.field("pkey", "integer", "{\"type\":8}", true, 2);
            pkey.setPrimaryKeyPosition(2);
            Field region = TaskFixture.field("region", "character varying(16)", "{\"type\":10,\"bytes\":16}", true, 3);
            region.setPrimaryKeyPosition(3);
            Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 4);
            List<Field> fields = Arrays.asList(id, pkey, region, name);

            List<String> allSubs = List.of(l1A, l1B, l2AE, l2AW, l2BE, l2BW);
            List<TaskFixture.TableModelSpec> models = new ArrayList<>();
            models.add(Stage7BPartTableSupport.masterModelSpec(master, fields, allSubs));
            for (String s : allSubs) {
                models.add(Stage7BPartTableSupport.subModelSpec(s, fields, master));
            }
            List<String> tables = new ArrayList<>();
            tables.add(master);
            tables.addAll(allSubs);

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-10",
                    pair.sourceSpec().id, pair.targetSpec().id, tables);
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, models, "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 4L, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (5, 110, 'west', 'bw_cdc')");
            pair.sourceJdbc().execute("UPDATE \"" + master + "\" SET name = 'ae_upd' WHERE id = 1 AND pkey = 10 AND region = 'east'");
            pair.sourceJdbc().execute("DELETE FROM \"" + master + "\" WHERE id = 3 AND pkey = 120 AND region = 'east'");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "ae_upd"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 5, Map.of("pkey", 110, "region", "west", "name", "bw_cdc"), Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    return pair.targetJdbc().queryRowByPk(master, "id", 3) == null;
                } catch (Exception e) {
                    return false;
                }
            }, "目标多级分区表 id=3 应被 CDC 删除");
            assertEquals(4L, pair.targetJdbc().count(master));
            assertEquals(List.of(l1A, l1B), Stage7BPartTableSupport.queryPgInherits(pair.sourceJdbc(), master));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-11 DROP_TABLE 重跑分区表走 dropPartitionTableFunction 清理")
    void shouldUseDropPartitionTableFunctionOnDropTableMode() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint tgtEp = PartEndpoint.create("s7b_051_11_tgt")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05111");
            String master = pair.table();
            String sub1 = master + "_p1";
            String taskA = h.newObjectIdHex();
            String taskB = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskA));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskB));
            cleanup.register(() -> h.stopIfRunning(taskA));
            cleanup.register(() -> h.stopIfRunning(taskB));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'fresh_1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            List<TaskFixture.TableModelSpec> models = List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master));

            // (a) 真实 PG 源 → 支持 DropPartitionTableFunction 的目标：验证命中 DROP_PARTITION_TABLE_FUNCTION 而非普通删表
            TaskFixture.ConnSpec tgtSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtEp.hubKey());
            TaskDto dtoA = TaskDtoBuilder.buildMigrateTask(taskA, "eng-05-1-11a", pair.sourceSpec().id, tgtSpec.id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(dtoA, h);
            Stage7BPartTableSupport.setPartitionSync(dtoA, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoA, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("dropTable");
            h.prepareAndStartCdc(pair.sourceSpec(), tgtSpec, dtoA, models, "src-a-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskA, Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCalls().size() == 1,
                    "目标端应写入 1 行新数据");
            assertEquals(List.of(master), tgtEp.dropPartitionCalls());
            assertTrue(tgtEp.dropNormalCalls().isEmpty());
            h.stopCleanly(taskA);

            // (b) 真实 PG 目标预置同名主表与子分区脏数据，DROP_TABLE 重跑清零
            pair.targetJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.targetJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.targetJdbc().execute("INSERT INTO \"" + master + "\" VALUES (999, 50, 'dirty')");

            TaskDto dtoB = TaskDtoBuilder.buildMigrateTask(taskB, "eng-05-1-11b", pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(dtoB, h);
            Stage7BPartTableSupport.setPartitionSync(dtoB, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoB, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("dropTable");
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), dtoB, models, "src-b-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskB, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 1L, Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 999));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "fresh_1"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().tableExists(sub1));
            h.stopCleanly(taskB);
        }
    }

    @Test
    @DisplayName("ENG-05.1-12 分区表经表改名节点同步改写 tableId 与 partitionMasterTableId")
    void shouldRewriteTableIdAndMasterTableIdThroughRenameNode() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05112");
            String master = pair.table();
            String sub1 = master + "_p1";
            String renamed = "rn_" + master;
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, renamed));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'init_rn')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "eng-05-1-12",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1))
                    .addTableRename("rn-node", "rn_", "", "",
                            List.of(new com.tapdata.tm.commons.dag.vo.TableRenameTableInfo(master, master, renamed)))
                    .build();
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 20, 'cdc_rn')");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), renamed, 2L, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), renamed, "id", 2, Map.of("name", "cdc_rn"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().tableExists(master));

            io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastRenameTableProcessorNode renameNode =
                    ItAwait.awaitValue(Duration.ofSeconds(20), Duration.ofMillis(200),
                            () -> {
                                for (Object p : Stage7BPartTableSupport.findRunningProcessors(h.runtime(), taskId)) {
                                    if (p instanceof io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastRenameTableProcessorNode rn) {
                                        return rn;
                                    }
                                }
                                return null;
                            },
                            java.util.Objects::nonNull,
                            "等待 HazelcastRenameTableProcessorNode 就绪");
            TapInsertRecordEvent subEv = TapInsertRecordEvent.create().init().table(sub1)
                    .after(Stage7BPartTableSupport.row("id", 9, "pkey", 15, "name", "rn_sub")).referenceTime(System.currentTimeMillis());
            subEv.setPartitionMasterTableId(master);
            com.tapdata.entity.TapdataEvent te = new com.tapdata.entity.TapdataEvent();
            te.setTapEvent(subEv);
            Method tryProcess = io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastRenameTableProcessorNode.class
                    .getDeclaredMethod("tryProcess", com.tapdata.entity.TapdataEvent.class, java.util.function.BiConsumer.class);
            tryProcess.setAccessible(true);
            tryProcess.invoke(renameNode, te, (java.util.function.BiConsumer<com.tapdata.entity.TapdataEvent, Object>) (e, r) -> {
            });
            assertEquals("rn_" + sub1, subEv.getTableId());
            assertEquals(renamed, subEv.getPartitionMasterTableId());

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            com.tapdata.tm.commons.schema.TransformerWsMessageDto wsDto =
                    (com.tapdata.tm.commons.schema.TransformerWsMessageDto) ReflectionTestUtils.getField(srcNode, "transformerWsMessageDto");
            if (wsDto == null) {
                com.tapdata.mongo.ClientMongoOperator cmo =
                        (com.tapdata.mongo.ClientMongoOperator) ReflectionTestUtils.getField(srcNode, "clientMongoOperator");
                wsDto = cmo.findOne(new org.springframework.data.mongodb.core.query.Query(),
                        com.tapdata.constant.ConnectorConstant.TASK_COLLECTION + "/transformAllParam/" + taskId,
                        com.tapdata.tm.commons.schema.TransformerWsMessageDto.class);
            }
            assertNotNull(wsDto);
            com.tapdata.tm.commons.dag.DAGDataServiceImpl dagDataService = new com.tapdata.tm.commons.dag.DAGDataServiceImpl(wsDto);
            HazelcastTargetPdkDataNode tgtNode = Stage7BPartTableSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(20));
            TapTable t = new TapTable(sub1);
            t.setPartitionMasterTableId(master);
            TapInsertRecordEvent infoEv = TapInsertRecordEvent.create().init().table(sub1);
            infoEv.addInfo("DAG_DATA_SERVICE", dagDataService);
            tgtNode.masterTableId(infoEv, t);
            assertEquals(renamed, t.getPartitionMasterTableId());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.1-13 CDC 子表未命中 partitionTableSubMasterMap 的 else 分支边界验证")
    void shouldOnlyFillMasterIdWithoutSwappingWhenSubTableMissingFromSubMasterMap() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05113");
            String master = pair.table();
            String mappedSub = master + "_mapped";
            String unmappedSub = master + "_unmapped";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, mappedSub, unmappedSub));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, mappedSub, unmappedSub));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + mappedSub + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + unmappedSub + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'seed')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-1-13",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, mappedSub, unmappedSub));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(mappedSub, unmappedSub)),
                    Stage7BPartTableSupport.subModelSpec(mappedSub, fields, master),
                    Stage7BPartTableSupport.subModelSpec(unmappedSub, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            @SuppressWarnings("unchecked")
            Map<String, TapTable> subMasterMap = (Map<String, TapTable>) ReflectionTestUtils.getField(srcNode, "partitionTableSubMasterMap");
            assertNotNull(subMasterMap);
            TapTable removed = subMasterMap.remove(unmappedSub);
            try {
                TapInsertRecordEvent mappedEv = TapInsertRecordEvent.create().init().table(mappedSub)
                        .after(Stage7BPartTableSupport.row("id", 10, "pkey", 20, "name", "m")).referenceTime(System.currentTimeMillis());
                mappedEv.setNamespaces(new ArrayList<>(List.of("public", mappedSub)));

                TapInsertRecordEvent unmappedEv = TapInsertRecordEvent.create().init().table(unmappedSub)
                        .after(Stage7BPartTableSupport.row("id", 11, "pkey", 120, "name", "u")).referenceTime(System.currentTimeMillis());
                unmappedEv.setNamespaces(new ArrayList<>(List.of(unmappedSub)));

                Method setMasterMethod = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("setPartitionMasterTableId", List.class);
                setMasterMethod.setAccessible(true);
                setMasterMethod.invoke(srcNode, List.of(mappedEv, unmappedEv));

                assertAll(
                        () -> assertEquals(master, mappedEv.getTableId()),
                        () -> assertEquals(mappedSub, mappedEv.getPartitionMasterTableId()),
                        () -> assertEquals(List.of("public", master), mappedEv.getNamespaces()),
                        () -> assertEquals(unmappedSub, unmappedEv.getTableId()),
                        () -> assertEquals(master, unmappedEv.getPartitionMasterTableId()),
                        () -> assertEquals(List.of(unmappedSub), unmappedEv.getNamespaces())
                );
            } finally {
                if (removed != null) {
                    subMasterMap.put(unmappedSub, removed);
                }
            }
            h.stopCleanly(taskId);
        }
    }
}
