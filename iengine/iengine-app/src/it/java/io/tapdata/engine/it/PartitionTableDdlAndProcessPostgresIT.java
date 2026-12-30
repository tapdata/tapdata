package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.vo.FieldInfo;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.error.TapDynamicTableNameExCode_35;
import io.tapdata.engine.it.Stage7BPartTableSupport.CleanupScope;
import io.tapdata.engine.it.Stage7BPartTableSupport.PartEndpoint;
import io.tapdata.entity.event.ddl.table.TapRenameTableEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastRenameTableProcessorNode;
import io.tapdata.testsupport.ItAwait;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ReleaseOnly
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@DisplayName("Stage 7B [ENG-05.3] 分区表 DDL、截断、DROP/DETACH 与叠加加工节点协同（PostgreSQL，release-only）")
class PartitionTableDdlAndProcessPostgresIT {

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
    @DisplayName("ENG-05.3-01 分区表叠加 TableRename 联动改写 tableId 与 partitionMasterTableId")
    void shouldRewriteTableAndMasterIdThroughTableRenameIncludingDynamicSub() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05301");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_2026";
            String renamed = "ods_" + master;
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, renamed));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'init_ord')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "eng-05-3-01",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1))
                    .addTableRename("rn-ods", "ods_", "", "", null)
                    .build();
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), renamed, "id", 1, Map.of("name", "init_ord"), Duration.ofSeconds(30));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 20, 'cdc_ord')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), renamed, "id", 2, Map.of("name", "cdc_ord"), Duration.ofSeconds(30));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 120, 'dyn_2026')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), renamed, "id", 3, Map.of("pkey", 120, "name", "dyn_2026"), Duration.ofSeconds(45));
            assertFalse(pair.targetJdbc().tableExists(master));
            assertEquals(3L, pair.targetJdbc().count(renamed));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.3-02 分区表自定义表名映射与源端表改名 DDL 冲突抛 35006")
    void shouldThrow35006WhenRenameDdlConflictsWithCustomTableName() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05302");
            String master = pair.table();
            String sub1 = master + "_p1";
            String customName = "custom_" + master;
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, customName));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'seed')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TableRenameTableInfo mapping = new TableRenameTableInfo(master, master, customName);
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "eng-05-3-02",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1))
                    .addTableRename("rn-custom", "", "", "", List.of(mapping))
                    .build();
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), customName, "id", 1, Map.of("name", "seed"), Duration.ofSeconds(30));

            HazelcastRenameTableProcessorNode renameNode = ItAwait.awaitValue(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> {
                        for (Object p : Stage7BPartTableSupport.findRunningProcessors(h.runtime(), taskId)) {
                            if (p instanceof HazelcastRenameTableProcessorNode rn) {
                                return rn;
                            }
                        }
                        return null;
                    },
                    java.util.Objects::nonNull,
                    "等待 HazelcastRenameTableProcessorNode 就绪");
            TapRenameTableEvent renameEv = new TapRenameTableEvent();
            renameEv.setTableId(master);
            renameEv.setPartitionMasterTableId(master);
            renameEv.change(new ValueChange<>(master, master + "_renamed"));
            TapdataEvent te = new TapdataEvent();
            te.setTapEvent(renameEv);

            Method tryProcess = HazelcastRenameTableProcessorNode.class.getDeclaredMethod(
                    "tryProcess", TapdataEvent.class, BiConsumer.class);
            tryProcess.setAccessible(true);
            java.lang.reflect.InvocationTargetException ite = assertThrows(
                    java.lang.reflect.InvocationTargetException.class,
                    () -> tryProcess.invoke(renameNode, te, (BiConsumer<TapdataEvent, Object>) (e, r) -> {
                    }));
            TapCodeException ex = assertInstanceOf(TapCodeException.class, ite.getCause());
            assertEquals(TapDynamicTableNameExCode_35.RENAME_DDL_CONFLICTS_WITH_CUSTOM_TABLE_NAME, ex.getCode());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.3-03 分区表叠加字段改名加工节点后运行期新增子分区持续生效")
    void shouldPreserveFieldRenameAndDropOnRuntimeNewSubPartition() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05303");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), legacy VARCHAR(32), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'alice', 'old1')");

            Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
            id.setPrimaryKeyPosition(1);
            Field pkey = TaskFixture.field("pkey", "integer", "{\"type\":8}", true, 2);
            pkey.setPrimaryKeyPosition(2);
            Field name = TaskFixture.field("name", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 3);
            Field legacy = TaskFixture.field("legacy", "character varying(32)", "{\"type\":10,\"bytes\":32}", false, 4);
            List<Field> fields = Arrays.asList(id, pkey, name, legacy);

            LinkedList<FieldInfo> fiList = new LinkedList<>();
            fiList.add(new FieldInfo("name", "full_name", true, "rename"));
            fiList.add(new FieldInfo("legacy", "legacy", false, "delete"));
            TableFieldInfo tfi = new TableFieldInfo(null, master, master, new Operation("", "", ""), fiList);

            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "eng-05-3-03",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1))
                    .addMigrateFieldRename("fr-node", new Operation("", "", ""), List.of(tfi))
                    .build();
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("full_name", "alice"), Duration.ofSeconds(30));
            List<String> cols = pair.targetJdbc().columnOrder(master);
            assertTrue(cols.contains("full_name"));
            assertFalse(cols.contains("name"));
            assertFalse(cols.contains("legacy"));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 'bob', 'old2')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("full_name", "bob"), Duration.ofSeconds(45));
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 140, 'carol', 'old3')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("full_name", "carol"), Duration.ofSeconds(30));
            assertFalse(pair.targetJdbc().columnOrder(master).contains("legacy"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.3-04 分区表叠加 JS 加工节点后运行期新增子分区全量补扫与 CDC 均持续生效")
    void shouldApplyJsDerivationAndFilteringOnRuntimeNewSubPartition() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05304");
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
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'keep_1'), (99, 20, 'drop_me')");

            String js = "if (record.id === 99 || record.id === 199) { return null; }\n"
                    + "record.biz_tag = 'tag_' + record.id;\n"
                    + "return record;";
            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.migratePipeline(taskId, "eng-05-3-04",
                            pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1))
                    .addStandardJs("js-biz-tag", js)
                    .build();
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("biz_tag", "tag_1"), Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 99));

            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 120, 'keep_2'), (199, 130, 'drop_2')");
            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("biz_tag", "tag_2"), Duration.ofSeconds(45));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 199));

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (3, 150, 'keep_3')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 3, Map.of("biz_tag", "tag_3"), Duration.ofSeconds(30));
            assertEquals(3L, pair.targetJdbc().count(master));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.3-05 existDataProcessMode=dropTable 开启目标分区同步时优先调用 DropPartitionTableFunction")
    void shouldPreferDropPartitionTableFunctionWhenTargetPartitionEnabled() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             PartEndpoint tgtEp = PartEndpoint.create("s7b_053_05_tgt")) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05305");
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
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'clean_1')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            List<TaskFixture.TableModelSpec> models = List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master));

            // (a) 验证 Engine 优先调用 DROP_PARTITION_TABLE_FUNCTION 而非普通删表
            TaskFixture.ConnSpec tgtSpec = Stage7BPartTableSupport.partConnSpec(h.newObjectIdHex(), tgtEp.hubKey());
            TaskDto dtoA = TaskDtoBuilder.buildMigrateTask(taskA, "eng-05-3-05a", pair.sourceSpec().id, tgtSpec.id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(dtoA, h);
            Stage7BPartTableSupport.setPartitionSync(dtoA, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoA, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("dropTable");
            h.prepareAndStartCdc(pair.sourceSpec(), tgtSpec, dtoA, models, "src-a-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskA, Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCalls().size() == 1,
                    "目标端应写入新数据");
            assertEquals(List.of(master), tgtEp.dropPartitionCalls());
            assertTrue(tgtEp.dropNormalCalls().isEmpty());
            assertEquals(List.of(master), tgtEp.createMasterCalls());
            h.stopCleanly(taskA);

            // (b) 真实 PG 目标预置同名旧分区表脏数据，重跑后旧脏数据清零
            pair.targetJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.targetJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.targetJdbc().execute("INSERT INTO \"" + master + "\" VALUES (888, 25, 'stale_dirty')");
            TaskDto dtoB = TaskDtoBuilder.buildMigrateTask(taskB, "eng-05-3-05b", pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(dtoB, h);
            Stage7BPartTableSupport.setPartitionSync(dtoB, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(dtoB, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("dropTable");
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), dtoB, models, "src-b-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskB, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 1L, Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(master, "id", 888));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "clean_1"), Duration.ofSeconds(30));
            h.stopCleanly(taskB);
        }
    }

    @Test
    @DisplayName("ENG-05.3-07 分区主表列 DDL（加列/改列名/删列）经 writeDDL 同步目标并刷新目标物理字段缓存")
    void shouldPropagateAddRenameDropColumnDdlOnPartitionMasterAndRefreshTargetSchema() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05307");
            String master = pair.table();
            String sub1 = master + "_p1";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            Stage7BPartTableSupport.enablePgDdlTrigger(pair.sourceSpec(), pair.sourceJdbc(), cleanup);
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'before_ddl')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-3-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 1, Map.of("name", "before_ddl"), Duration.ofSeconds(30));

            pair.sourceJdbc().execute("ALTER TABLE \"" + master + "\" ADD COLUMN note_v1 VARCHAR(64)");
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> {
                        try {
                            return pair.targetJdbc().columnOrder(master).contains("note_v1");
                        } catch (Exception e) {
                            return false;
                        }
                    }, "目标分区主表应新增列 note_v1");

            pair.sourceJdbc().execute("ALTER TABLE \"" + master + "\" RENAME COLUMN note_v1 TO note_v2");
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> {
                        try {
                            List<String> cols = pair.targetJdbc().columnOrder(master);
                            return cols.contains("note_v2") && !cols.contains("note_v1");
                        } catch (Exception e) {
                            return false;
                        }
                    }, "目标分区主表应将列改名为 note_v2");

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (2, 20, 'with_v2', 'hello_v2')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 2, Map.of("note_v2", "hello_v2"), Duration.ofSeconds(30));

            pair.sourceJdbc().execute("ALTER TABLE \"" + master + "\" DROP COLUMN note_v2");
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300),
                    () -> {
                        try {
                            return !pair.targetJdbc().columnOrder(master).contains("note_v2");
                        } catch (Exception e) {
                            return false;
                        }
                    }, "目标分区主表应删除列 note_v2");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.3-08 分区表及指定子分区 TRUNCATE（TapClearTableEvent）同步清空且源端不破坏模型")
    void shouldTruncatePartitionTableAndPreserveModelAndSyncSubsequentRows() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 注：postgres-connector-2.12.0.jar 默认 pgoutput CDC 未将 TRUNCATE 捕获为 TapClearTableEvent（仅物理 WAL 引用），
            // 故使用 Fake-PDK 源发射真实 TapClearTableEvent 到真实 PG 物理分区表目标，验证 Engine handleSchemaChange 与 executeTruncateFunction。
            EngineFeatureHarness.DbPair pgPair = h.postgresToPostgres("p05308");
            String master = pgPair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            io.tapdata.entity.schema.TapTable fakeTable = Stage7BPartTableSupport.tapRangeTable(master, null, null);
            io.tapdata.engine.it.fakepdk.FakePdkHub.Endpoint fakeSrc =
                    io.tapdata.engine.it.fakepdk.FakePdkHub.createEndpoint("s7b_05308_src").withTable(fakeTable);
            cleanup.register(fakeSrc::close);
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pgPair.targetJdbc(), master, sub1, sub2));

            pgPair.targetJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pgPair.targetJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pgPair.targetJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            fakeSrc.seedBatchRow(master, Stage7BPartTableSupport.row("id", 1, "pkey", 10, "name", "old_1"));
            fakeSrc.seedBatchRow(master, Stage7BPartTableSupport.row("id", 2, "pkey", 120, "name", "old_2"));

            Field fId = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
            fId.setPrimaryKeyPosition(1);
            Field fPkey = TaskFixture.field("pkey", "INT", "{\"type\":8}", true, 2);
            fPkey.setPrimaryKeyPosition(2);
            Field fName = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":128}", false, 3);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), fakeSrc.hubKey()).name("fake-src-" + master);
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-3-08",
                    srcSpec.id, pgPair.targetSpec().id, List.of(master));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            ((DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)).setExistDataProcessMode("keepData");
            h.prepareAndStartCdc(srcSpec, pgPair.targetSpec(), task, List.of(
                    TaskFixture.TableModelSpec.table(master, List.of(fId, fPkey, fName))));

            EngineFeatureHarness.awaitRowCount(pgPair.targetJdbc(), master, 2L, Duration.ofSeconds(30));
            assertEquals(1L, pgPair.targetJdbc().count(sub1));
            assertEquals(1L, pgPair.targetJdbc().count(sub2));
            fakeSrc.emitClearTable(master);
            EngineFeatureHarness.awaitRowCount(pgPair.targetJdbc(), master, 0L, Duration.ofSeconds(45));
            assertEquals(0L, pgPair.targetJdbc().count(sub1));
            assertEquals(0L, pgPair.targetJdbc().count(sub2));

            fakeSrc.emitInsert(master, Stage7BPartTableSupport.row("id", 3, "pkey", 150, "name", "after_trunc"));
            EngineFeatureHarness.awaitRowEquals(pgPair.targetJdbc(), master, "id", 3, Map.of("pkey", 150, "name", "after_trunc"), Duration.ofSeconds(30));
            assertEquals(1L, pgPair.targetJdbc().count(master));
            assertEquals(1L, pgPair.targetJdbc().count(sub2));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-05.3-09 运行期源 PG 子分区 DROP 与 DETACH PARTITION 不误移分区主表且其余子分区不断流")
    void shouldNotDropMasterWhenSubPartitionDroppedOrDetached() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("p05309");
            String master = pair.table();
            String sub1 = master + "_p1";
            String sub2 = master + "_p2";
            String sub3 = master + "_p3";
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.targetJdbc(), master, sub1, sub2, sub3));
            cleanup.register(() -> Stage7BPartTableSupport.dropPgTablesStrict(pair.sourceJdbc(), master, sub1, sub2, sub3));
            cleanup.register(() -> Stage7BPartTableSupport.cleanupPgSlotsStrict(pair.sourceSpec(), h.tm(), taskId));
            Stage7BPartTableSupport.enablePgDdlTrigger(pair.sourceSpec(), pair.sourceJdbc(), cleanup);
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + master + "\" (id INT NOT NULL, pkey INT NOT NULL, name VARCHAR(64), PRIMARY KEY (id, pkey)) PARTITION BY RANGE (pkey)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub1 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (0) TO (100)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub2 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (100) TO (200)");
            pair.sourceJdbc().execute("CREATE TABLE \"" + sub3 + "\" PARTITION OF \"" + master + "\" FOR VALUES FROM (200) TO (300)");
            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (1, 10, 'p1'), (2, 110, 'p2'), (3, 210, 'p3')");

            List<Field> fields = Stage7BPartTableSupport.pgRangeFields();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "eng-05-3-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(master, sub1, sub2, sub3));
            Stage7BPartTableSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
            Stage7BPartTableSupport.setPartitionSync(task, true, true);
            h.prepareAndStartCdc(pair.sourceSpec(), pair.targetSpec(), task, List.of(
                    Stage7BPartTableSupport.masterModelSpec(master, fields, List.of(sub1, sub2, sub3)),
                    Stage7BPartTableSupport.subModelSpec(sub1, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub2, fields, master),
                    Stage7BPartTableSupport.subModelSpec(sub3, fields, master)), "src-" + master);
            Stage7BPartTableSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), master, 3L, Duration.ofSeconds(30));
            pair.sourceJdbc().execute("DROP TABLE \"" + sub1 + "\"");
            pair.sourceJdbc().execute("ALTER TABLE \"" + master + "\" DETACH PARTITION \"" + sub2 + "\"");

            HazelcastSourcePdkDataNode srcNode = Stage7BPartTableSupport.awaitRunningSourceDataNode(
                    h.runtime(), taskId, "src-" + master, Duration.ofSeconds(20));
            TableMonitor monitor = Stage7BPartTableSupport.findRunningTableMonitor(srcNode, MonitorManager.MonitorType.PARTITION_TABLE_MONITOR);
            assertNotNull(monitor);
            Stage7BPartTableSupport.triggerMonitorAndHandle(srcNode, monitor);

            @SuppressWarnings("unchecked")
            Set<String> removed = (Set<String>) ReflectionTestUtils.getField(monitor, "removeTables");
            assertNotNull(removed);
            assertFalse(removed.contains(master), "主表绝不能被加入 removeTables");

            pair.sourceJdbc().execute("INSERT INTO \"" + master + "\" VALUES (4, 250, 'p3_alive')");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), master, "id", 4, Map.of("name", "p3_alive"), Duration.ofSeconds(30));
            assertTrue(pair.targetJdbc().tableExists(master));
            h.stopCleanly(taskId);
        }
    }
}
