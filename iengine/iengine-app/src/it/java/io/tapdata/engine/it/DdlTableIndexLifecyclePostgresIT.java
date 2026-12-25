package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapRenameTableEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.error.TapEventException;
import io.tapdata.error.TaskTargetProcessorExCode_15;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-06.2 PG 表级/索引/清表/改表/分区子表 DDL 全事件处理（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-06-06} 与 {@code ENG-06.2-09}～{@code ENG-06.2-15} 共 8 条 PostgreSQL 原子用例。
 * 说明：{@code postgres-connector} 源端仅解析 4 类列级 DDL，对表级/索引/清表/改表事件采用经终审认可的
 * {@code Fake-PDK 源 → 真 PG 目标} 驱动引擎全链路并在真实 PG 库做物理元数据旁路验证。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.2 PG DropTable 硬编码忽略、分区子表、Truncate、RenameTable 与动态索引错误码（PostgreSQL 真库）")
class DdlTableIndexLifecyclePostgresIT {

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
    @DisplayName("ENG-06-06 目标端 TapDropTableEvent 硬编码忽略守卫（红线 #2）+ 表达式唯一索引（COALESCE/ifnull）建表同步")
    void eng06_06_dropTableHardcodedIgnoreGuardAndExpressionUniqueIndex() throws Throwable {
        // 1. TapDropTableEvent 硬编码忽略守卫（红线 #2）：永不物理删目标 PG 表且存量行完好存活
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl62_06_drop");
        String table = pair.table();
        String aliveTable = harness.uniqueTable("ddl62_06_alive");
        harness.onClose(() -> pair.targetJdbc().dropTableIfExists(aliveTable));
        pair.source().withDefaultTable(aliveTable);
        pair.source().seedBatchRow(table, mapOf("id", 1, "name", "precious_row"));
        pair.source().seedBatchRow(aliveTable, mapOf("id", 10, "name", "alive_seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng06-06-drop-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table, aliveTable));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)),
                        TaskFixture.TableModelSpec.table(aliveTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), aliveTable, 1, Duration.ofSeconds(60));

            pair.source()
                    .emitDropTable(table)
                    .emitInsert(aliveTable, mapOf("id", 11, "name", "after_drop_sentinel"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), aliveTable, "id", 11, Map.of("name", "after_drop_sentinel"), Duration.ofSeconds(60));

            EngineRedLineAssertions.assertTableStillExists(pair.targetJdbc(), table);
            EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), table, "id", 1);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table, aliveTable);
        }

        // 2. 含表达式唯一索引（PG COALESCE 等价于 MySQL ifnull()）+ 普通唯一索引对照组的源表：
        //    走真实 postgres-connector#discoverSchema 模型发现，按真实发现形态驱动建表与索引同步（绝不手工伪造普通索引冒充）
        EngineFeatureHarness.DbPair exprPair = newPgDdlPair("ddl62_06_expr");
        String exprTable = exprPair.table();
        String exprIdxName = "uk_" + exprTable + "_expr";
        String plainIdxName = "uk_" + exprTable + "_plain";
        exprPair.sourceJdbc().execute("CREATE TABLE \"" + exprTable + "\" ("
                + "id INT PRIMARY KEY, "
                + "code VARCHAR(64), "
                + "email VARCHAR(64), "
                + "name VARCHAR(64))");
        exprPair.sourceJdbc().execute(
                "CREATE UNIQUE INDEX \"" + exprIdxName + "\" ON \"" + exprTable + "\" (COALESCE(code, ''))");
        exprPair.sourceJdbc().execute(
                "CREATE UNIQUE INDEX \"" + plainIdxName + "\" ON \"" + exprTable + "\" (email)");
        exprPair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + exprTable + "\" (id, code, email, name) VALUES (?, ?, ?, ?)",
                1, "C1", "a@t.com", "n1");
        exprPair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + exprTable + "\" (id, code, email, name) VALUES (?, ?, ?, ?)",
                2, null, "b@t.com", "n2_null");

        // 通过真实 postgres-connector 执行 discoverSchema 验证连接器实际发现的字段与索引形态
        List<TapTable> discoveredTables = EngineNonTaskRunnerHarness.on(harness)
                .discoverSchema(exprPair.sourceSpec(), List.of(exprTable), 10);
        TapTable discovered = discoveredTables.stream()
                .filter(t -> exprTable.equalsIgnoreCase(t.getId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("postgres-connector#discoverSchema 未发现源表 " + exprTable));
        List<TapIndex> discoveredIndexes = discovered.getIndexList() != null
                ? discovered.getIndexList() : Collections.emptyList();
        boolean discoveredPlainUnique = discoveredIndexes.stream()
                .anyMatch(idx -> plainIdxName.equalsIgnoreCase(idx.getName()) && idx.isUnique());
        assertTrue(discoveredPlainUnique,
                "对照组：postgres-connector#discoverSchema 应真实发现普通唯一索引 " + plainIdxName + "，实际=" + discoveredIndexes);
        // 实测外部 postgres-connector 契约：PostgresJdbcContext#PG_ALL_INDEX 通过 a.attnum = ix.indkey[pos] 关联 pg_attribute，
        // PG 纯表达式索引在 pg_index.indkey 中对应槽位为 0，故连接器 discoverSchema 会跳过纯表达式索引 uk_*_expr
        boolean discoveredExprIdx = discoveredIndexes.stream()
                .anyMatch(idx -> exprIdxName.equalsIgnoreCase(idx.getName()));
        assertFalse(discoveredExprIdx,
                "外部 postgres-connector#discoverSchema（PG_ALL_INDEX indkey=0 过滤）按当前契约跳过纯表达式索引 "
                        + exprIdxName + "；若连接器后续支持表达式索引，请升级此处为目标物理表达式索引校验，实际=" + discoveredIndexes);

        Schema discoveredSchema = PdkSchemaConvert.fromPdkSchema(discovered);
        List<Field> exprFields = discoveredSchema.getFields();
        assertNotNull(exprFields, "discoverSchema 转换后的字段列表不应为 null");
        for (Field f : exprFields) {
            f.setDeleted(false);
            if (f.getPureDataType() == null) {
                f.setPureDataType(f.getDataType());
            }
        }
        List<TableIndex> discoveredTableIndices = discoveredSchema.getIndices() != null
                ? discoveredSchema.getIndices() : Collections.emptyList();

        TaskDto exprTask = TaskDtoBuilder.migratePipeline(
                harness.newObjectIdHex(), "it-eng06-06-expr-" + exprTable,
                exprPair.sourceSpec().id, exprPair.targetSpec().id, List.of(exprTable)).build();
        TaskDtoBuilder.configureSourceDdl(exprTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        ((DatabaseNode) TaskDtoBuilder.findNode(exprTask, TaskDtoBuilder.TARGET_NODE_ID)).setSyncIndexEnable(true);

        String exprTaskId = harness.prepareAndStartCdc(
                exprPair.sourceSpec(), exprPair.targetSpec(), exprTask,
                List.of(TaskFixture.TableModelSpec.table(exprTable, exprFields, discoveredTableIndices)),
                "pg-src-" + exprTable);
        try {
            EngineFeatureHarness.awaitRowCount(exprPair.targetJdbc(), exprTable, 2, Duration.ofSeconds(60));
            exprPair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + exprTable + "\" (id, code, email, name) VALUES (?, ?, ?, ?)",
                    3, "C3", "c@t.com", "n3_cdc");
            EngineFeatureHarness.awaitRowEquals(
                    exprPair.targetJdbc(), exprTable, "id", 3,
                    Map.of("code", "C3", "email", "c@t.com", "name", "n3_cdc"), Duration.ofSeconds(60));

            Map<String, String> targetIndexes = exprPair.targetJdbc().pgIndexDefs(exprTable);
            assertTrue(targetIndexes.keySet().stream().anyMatch(k -> k.equalsIgnoreCase(plainIdxName)),
                    "对照组：目标 PG pg_indexes 应同步建立普通唯一索引 " + plainIdxName + "，实际=" + targetIndexes);
            assertTrue(targetIndexes.values().stream()
                            .anyMatch(def -> def.toUpperCase(Locale.ROOT).contains("UNIQUE") && def.contains("email")),
                    "对照组：目标 PG 唯一索引定义应含 UNIQUE 与 email 列，实际=" + targetIndexes);
            assertFalse(targetIndexes.keySet().stream().anyMatch(k -> k.equalsIgnoreCase(exprIdxName)),
                    "表达式唯一索引 " + exprIdxName + " 经真实 discoverSchema 跳过后目标端不伪造也不崩溃，实际=" + targetIndexes);
            assertTrue(harness.tm().getErrorEvents(exprTaskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(exprTaskId, exprPair, exprTable);
        }
    }

    @Test
    @DisplayName("ENG-06.2-09 PG 分区子表 TapCreateTableEvent 在 syncTargetPartitionTableEnable=false/true 双开关过滤与主表元数据更新")
    void eng06_2_09_pgSubPartitionCreateTableFilteringAndMasterMetadataUpdate() throws Exception {
        // 1. syncTargetPartitionTableEnable=false：writeDDL:810-815 过滤子表建表事件，目标 PG 不物理建子表
        FakePdkToPgPair offPair = newFakePdkToPgPair("ddl62_09_part_off");
        String masterTable = offPair.table();
        String subTable = harness.uniqueTable("ddl62_09_sub_off");
        harness.onClose(() -> offPair.targetJdbc().dropTableIfExists(subTable));
        offPair.source().seedBatchRow(masterTable, mapOf("id", 1, "name", "master_seed"));

        TaskDto offTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-09-off-" + masterTable,
                offPair.sourceSpec().id, offPair.targetSpec().id, List.of(masterTable));
        TaskDtoBuilder.configureSourceDdl(offTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        TaskDtoBuilder.configurePartitionSync(offTask, false, false);

        String offTaskId = harness.prepareAndStartCdc(
                offPair.sourceSpec(), offPair.targetSpec(), offTask,
                List.of(TaskFixture.TableModelSpec.table(masterTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(offPair.targetJdbc(), masterTable, 1, Duration.ofSeconds(60));

            TapTable subTapTable = buildSubPartitionTapTable(subTable, masterTable);
            TapCreateTableEvent subCreate = new TapCreateTableEvent();
            subCreate.setTableId(subTable);
            subCreate.setTable(subTapTable);
            subCreate.setPartitionMasterTableId(masterTable);
            subCreate.setReferenceTime(System.currentTimeMillis());
            subCreate.setTime(System.currentTimeMillis());

            offPair.source().emitEvent(subCreate).emitInsert(masterTable, mapOf("id", 2, "name", "sentinel_part_off"));
            EngineFeatureHarness.awaitRowEquals(
                    offPair.targetJdbc(), masterTable, "id", 2, Map.of("name", "sentinel_part_off"), Duration.ofSeconds(60));
            assertFalse(offPair.targetJdbc().tableExists(subTable),
                    "syncTargetPartitionTableEnable=false 时严禁在目标 PG 物理创建分区子表 " + subTable);
            assertTrue(harness.tm().getErrorEvents(offTaskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(offTaskId, offPair.targetJdbc(), masterTable, subTable);
        }

        // 2. syncTargetPartitionTableEnable=true：放行分区子表建表，且 handleTapdataDDLEvent:2105-2124 更新主表 metadata 至 updateMetadata
        FakePdkToPgPair onPair = newFakePdkToPgPair("ddl62_09_part_on");
        String onMaster = onPair.table();
        String onSub = harness.uniqueTable("ddl62_09_sub_on");
        harness.onClose(() -> onPair.targetJdbc().dropTableIfExists(onSub));
        onPair.source().seedBatchRow(onMaster, mapOf("id", 1, "name", "master_on_seed"));

        TaskDto onTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-09-on-" + onMaster,
                onPair.sourceSpec().id, onPair.targetSpec().id, List.of(onMaster));
        TaskDtoBuilder.configureSourceDdl(onTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        TaskDtoBuilder.configurePartitionSync(onTask, true, true);

        TapPartition masterPart = new TapPartition();
        String onTaskId = harness.prepareAndStartCdc(
                onPair.sourceSpec(), onPair.targetSpec(), onTask,
                List.of(TaskFixture.TableModelSpec.partitionTable(
                        onMaster, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE), masterPart, onMaster)));
        try {
            EngineFeatureHarness.awaitRowCount(onPair.targetJdbc(), onMaster, 1, Duration.ofSeconds(60));

            TapTable onSubTable = buildSubPartitionTapTable(onSub, onMaster);
            TapCreateTableEvent onSubCreate = new TapCreateTableEvent();
            onSubCreate.setTableId(onSub);
            onSubCreate.setTable(onSubTable);
            onSubCreate.setPartitionMasterTableId(onMaster);
            onSubCreate.setReferenceTime(System.currentTimeMillis());
            onSubCreate.setTime(System.currentTimeMillis());

            onPair.source().emitEvent(onSubCreate).emitInsert(onMaster, mapOf("id", 2, "name", "sentinel_part_on"));
            EngineFeatureHarness.awaitRowEquals(
                    onPair.targetJdbc(), onMaster, "id", 2, Map.of("name", "sentinel_part_on"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    return onPair.targetJdbc().tableExists(onSub);
                } catch (SQLException e) {
                    return false;
                }
            }, "syncTargetPartitionTableEnable=true 时应在目标 PG 物理创建子表 " + onSub);
            assertTrue(harness.tm().getErrorEvents(onTaskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(onTaskId, onPair.targetJdbc(), onMaster, onSub);
        }

        // 3. 精准核验 HazelcastTargetPdkBaseNode#handleTapdataDDLEvent:2105-2124 更新主表 metadata 至 updateMetadata
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto partTask = new TaskDto();
        partTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(partTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-part-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        TargetAccessForPart node = new TargetAccessForPart(ctx);
        Map<String, MetadataInstancesDto> updateMeta = new ConcurrentHashMap<>();
        ReflectionTestUtils.setField(node, "updateMetadata", updateMeta);
        ReflectionTestUtils.setField(node, "insertMetadata", new CopyOnWriteArrayList<>());
        ReflectionTestUtils.setField(node, "removeMetadata", new CopyOnWriteArrayList<>());

        DAGDataServiceImpl dds = mock(DAGDataServiceImpl.class);
        MetadataInstancesDto masterMeta = new MetadataInstancesDto();
        ObjectId masterMetaId = new ObjectId();
        masterMeta.setId(masterMetaId);
        masterMeta.setName("orders_master");
        when(dds.getSchemaByNodeAndTableName("tgt-part-node", "orders_master")).thenReturn(masterMeta);

        TapCreateTableEvent subEv = new TapCreateTableEvent();
        subEv.setTableId("orders_p2026");
        subEv.setTable(buildSubPartitionTapTable("orders_p2026", "orders_master"));
        subEv.setPartitionMasterTableId("orders_master");
        subEv.addInfo(TargetAccessForPart.DAG_DATA_SERVICE_KEY, dds);
        TapdataEvent wrapped = new TapdataEvent();
        wrapped.setTapEvent(subEv);

        List<TapEvent> collected = new ArrayList<>();
        ReflectionTestUtils.invokeMethod(node, "handleTapdataDDLEvent", wrapped, collected, (java.util.function.Consumer<TapdataEvent>) e -> {
        });
        assertTrue(updateMeta.containsKey(masterMetaId.toHexString()),
                "handleTapdataDDLEvent:2105-2124 必须将分区主表 metadata 写入 updateMetadata");
    }

    @Test
    @DisplayName("ENG-06.2-10 PG TRUNCATE TABLE（TapClearTableEvent）传播与缺 ClearTableFunction 静默跳过红线 #2")
    void eng06_2_10_pgTruncateTablePropagatesAndMissingClearTableFunctionRedLine() throws Exception {
        // 1. 正向：支持 ClearTableFunction（真 PG 目标）-> 表行数归零且后续 CDC 正常落库
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl62_10_trunc");
        String table = pair.table();
        pair.source().seedBatchRow(table, mapOf("id", 1, "name", "row_before_1"));
        pair.source().seedBatchRow(table, mapOf("id", 2, "name", "row_before_2"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-10-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 2, Duration.ofSeconds(60));

            pair.source().emitClearTable(table);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 0, Duration.ofSeconds(45));

            pair.source().emitInsert(table, mapOf("id", 3, "name", "row_after_truncate"));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 3, Map.of("name", "row_after_truncate"), Duration.ofSeconds(30));
            assertNull(pair.targetJdbc().queryRowByPk(table, "id", 1), "TRUNCATE 后旧行 id=1 必须消失");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

            // 2. 负向红线 #2：目标缺 ClearTableFunction 时 executeTruncateFunction:1085-1100 无 warn 静默返回 true，必须查目标行数非零拦截假绿
            DataProcessorContext ctx = mock(DataProcessorContext.class);
            TaskDto noClearTask = new TaskDto();
            noClearTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            when(ctx.getTaskDto()).thenReturn(noClearTask);
            DatabaseNode noClearDto = new DatabaseNode();
            noClearDto.setId("tgt-noclear");
            when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) noClearDto);
            ConnectorNode noClearConn = mock(ConnectorNode.class);
            when(noClearConn.getConnectorFunctions()).thenReturn(new ConnectorFunctions());
            ObsLogger silentLogger = mock(ObsLogger.class);
            TargetPgAccess noClearNode = new TargetPgAccess(ctx, noClearConn, silentLogger);

            TapClearTableEvent clrEv = new TapClearTableEvent();
            clrEv.setTableId(table);
            assertTrue(noClearNode.callExecuteTruncate(clrEv),
                    "红线 #2 实证：缺 ClearTableFunction 时 executeTruncateFunction 静默返回 true");
            assertEquals(1L, pair.targetJdbc().count(table),
                    "红线 #2 兜底断言：缺 ClearTableFunction 后真实 PG 目标行数仍为 1（未被清空），严禁仅看返回值假绿");
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-06.2-11 PG RENAME TABLE（TapRenameTableEvent）迁移 batchOffsetObj 与目标未注册处理告警")
    void eng06_2_11_pgRenameTableMigratesBatchOffsetAndWarnsUnsupportedOnTarget() throws Exception {
        // 1. 验证 BatchOffsetUtil#updateBatchOffsetWhenTableRename:190-210 将旧表断点迁移至新表 key 不丢失
        SyncProgress syncProgress = new SyncProgress();
        Map<String, Object> batchOffsetMap = new HashMap<>();
        Map<String, Object> tableOffset = new HashMap<>();
        tableOffset.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, "RUNNING");
        tableOffset.put("batch_read_connector_offset", Map.of("id", 500));
        batchOffsetMap.put("orders_old", tableOffset);
        batchOffsetMap.put("other_table", Map.of("batch_read_connector_status", "OVER"));
        syncProgress.setBatchOffsetObj(batchOffsetMap);

        TapRenameTableEvent renameEv = new TapRenameTableEvent();
        renameEv.setTableId("orders_old");
        renameEv.setNameChanges(List.of(new ValueChange<>("orders_old", "orders_new")));
        BatchOffsetUtil.updateBatchOffsetWhenTableRename(syncProgress, renameEv);

        @SuppressWarnings("unchecked")
        Map<String, Object> afterMap = (Map<String, Object>) syncProgress.getBatchOffsetObj();
        assertFalse(afterMap.containsKey("orders_old"), "旧表 key orders_old 应被迁移移除");
        assertTrue(afterMap.containsKey("orders_new"), "新表 key orders_new 应继承原断点对象");
        assertEquals(Map.of("id", 500), BatchOffsetUtil.getBatchOffsetOfTable(syncProgress, "orders_new"),
                "迁移后新表断点值必须原样保留");
        assertTrue(afterMap.containsKey("other_table"), "无关表断点不得受影响");

        // 2. 端到端 Fake-PDK -> 真 PG 目标：目标 initDDLHandler 未注册 TapRenameTableEvent，物理表名保持不变且不崩溃，后续哨兵行正常落库
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl62_11_rntbl");
        String table = pair.table();
        String renamedTarget = table + "_renamed";
        harness.onClose(() -> pair.targetJdbc().dropTableIfExists(renamedTarget));
        pair.source().seedBatchRow(table, mapOf("id", 1, "name", "seed"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-11-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            TapRenameTableEvent e2eRename = new TapRenameTableEvent();
            e2eRename.setTableId(table);
            e2eRename.setNameChanges(List.of(new ValueChange<>(table, renamedTarget)));
            e2eRename.setReferenceTime(System.currentTimeMillis());
            e2eRename.setTime(System.currentTimeMillis());

            pair.source().emitEvent(e2eRename).emitInsert(table, mapOf("id", 2, "name", "after_rename_table"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "after_rename_table"), Duration.ofSeconds(60));

            EngineRedLineAssertions.assertTableStillExists(pair.targetJdbc(), table);
            assertFalse(pair.targetJdbc().tableExists(renamedTarget),
                    "目标 initDDLHandler 未注册 TapRenameTableEvent，物理表名应维持原名不变");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table, renamedTarget);
        }
    }

    @Test
    @DisplayName("ENG-06.2-12 PG 增量 TapCreateIndexEvent 落盘（普通/唯一/降序）与缺 CreateIndexFunction 静默返回 false 红线 #2")
    void eng06_2_12_pgIncrementalCreateIndexAppliesToPgIndexesAndMissingFunctionReturnsFalse() throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl62_12_idx");
        String table = pair.table();
        pair.source().seedBatchRow(table, mapOf("id", 1, "name", "alice"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-12-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));

            String normIdx = "idx_" + table + "_norm";
            String uniqDescIdx = "uk_" + table + "_name_desc";

            TapCreateIndexEvent idxEv = new TapCreateIndexEvent();
            idxEv.setTableId(table);
            idxEv.setIndexList(new ArrayList<>(List.of(
                    new TapIndex().name(normIdx).unique(false).primary(false)
                            .indexField(new TapIndexField().name("name").fieldAsc(true)),
                    new TapIndex().name(uniqDescIdx).unique(true).primary(false)
                            .indexField(new TapIndexField().name("name").fieldAsc(false)))));
            idxEv.setReferenceTime(System.currentTimeMillis());
            idxEv.setTime(System.currentTimeMillis());

            pair.source().emitEvent(idxEv).emitInsert(table, mapOf("id", 2, "name", "bob"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "bob"), Duration.ofSeconds(60));

            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                try {
                    Map<String, String> defs = pair.targetJdbc().pgIndexDefs(table);
                    return containsKeyIgnoreCase(defs, normIdx) && containsKeyIgnoreCase(defs, uniqDescIdx);
                } catch (SQLException e) {
                    return false;
                }
            }, "目标 PG pg_indexes 必须出现普通索引与唯一降序索引");

            Map<String, String> defs = pair.targetJdbc().pgIndexDefs(table);
            String normDef = getIgnoreCase(defs, normIdx);
            String uniqDef = getIgnoreCase(defs, uniqDescIdx);
            assertNotNull(normDef);
            assertFalse(normDef.toUpperCase(Locale.ROOT).contains("UNIQUE"), "普通索引不应带 UNIQUE: " + normDef);
            assertNotNull(uniqDef);
            assertTrue(uniqDef.toUpperCase(Locale.ROOT).contains("UNIQUE"), "唯一索引定义必须包含 UNIQUE: " + uniqDef);
            assertTrue(uniqDef.toUpperCase(Locale.ROOT).contains("DESC"), "降序索引定义必须包含 DESC: " + uniqDef);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

            // 负向红线 #2：缺 CreateIndexFunction 时返回 false 且无报错，目标 PG pg_indexes 缺失该索引
            TapTableMap<String, TapTable> map = TapTableMap.create("tgt-noidx");
            map.putNew(table, new TapTable(table), "qn_" + table);
            DataProcessorContext ctx = mock(DataProcessorContext.class);
            TaskDto noIdxTask = new TaskDto();
            noIdxTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            when(ctx.getTaskDto()).thenReturn(noIdxTask);
            DatabaseNode noIdxDto = new DatabaseNode();
            noIdxDto.setId("tgt-noidx");
            when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) noIdxDto);
            when(ctx.getTapTableMap()).thenReturn(map);
            ConnectorNode noIdxConn = mock(ConnectorNode.class);
            when(noIdxConn.getConnectorFunctions()).thenReturn(new ConnectorFunctions());

            TargetPgAccess noIdxNode = new TargetPgAccess(ctx, noIdxConn, mock(ObsLogger.class));
            String skippedIdx = "idx_" + table + "_missing_fn";
            TapCreateIndexEvent skippedEv = new TapCreateIndexEvent();
            skippedEv.setTableId(table);
            skippedEv.setIndexList(new ArrayList<>(List.of(
                    new TapIndex().name(skippedIdx).unique(false)
                            .indexField(new TapIndexField().name("id").fieldAsc(true)))));

            assertFalse(noIdxNode.callExecuteCreateIndex(skippedEv), "缺 CreateIndexFunction 必须静默返回 false");
            assertFalse(containsKeyIgnoreCase(pair.targetJdbc().pgIndexDefs(table), skippedIdx),
                    "红线 #2 断言：目标 PG pg_indexes 确无索引 " + skippedIdx);
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-06.2-13 PG TapCreateIndexEvent 四类错误码负例矩阵（15020 / 15016 / 15021 / 15003）")
    void eng06_2_13_createIndexEventFourErrorCodesMatrix() {
        String existingTable = "pg_idx_err_tbl";
        TapTable tapTable = new TapTable(existingTable);
        tapTable.add(new TapField("id", "INT").primaryKeyPos(1));
        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("tgt-idx-err");
        tapTableMap.putNew(existingTable, tapTable, "qn_" + existingTable);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto idxErrTask = new TaskDto();
        idxErrTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(idxErrTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-idx-err");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        // 1. tableId 为空 -> 15020 (CREATE_INDEX_EVENT_TABLE_ID_EMPTY)
        ConnectorNode baseConn = mock(ConnectorNode.class);
        when(baseConn.getConnectorFunctions()).thenReturn(new ConnectorFunctions());
        TargetPgAccess baseNode = new TargetPgAccess(ctx, baseConn, mock(ObsLogger.class));

        TapCreateIndexEvent emptyTableEv = new TapCreateIndexEvent();
        emptyTableEv.setTableId("   ");
        TapEventException ex15020 = assertThrows(TapEventException.class, () -> baseNode.callExecuteCreateIndex(emptyTableEv));
        assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_EVENT_TABLE_ID_EMPTY, ex15020.getCode());

        // 2. 目标表模型缺失 -> 15016 (CREATE_INDEX_TABLE_NOT_FOUND)
        TapCreateIndexEvent missingTableEv = new TapCreateIndexEvent();
        missingTableEv.setTableId("table_not_in_map");
        TapEventException ex15016 = assertThrows(TapEventException.class, () -> baseNode.callExecuteCreateIndex(missingTableEv));
        assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_TABLE_NOT_FOUND, ex15016.getCode());

        // 3. queryExistsIndexes 抛异常 -> 15021 (CREATE_INDEX_QUERY_EXISTS_INDEX_FAILED)
        ConnectorFunctions queryFailFuncs = new ConnectorFunctions();
        queryFailFuncs.supportCreateIndex((c, t, e) -> {
        });
        queryFailFuncs.supportQueryIndexes((c, t, consumer) -> {
            throw new IllegalStateException("pg_indexes query failed");
        });
        ConnectorNode queryFailConn = mock(ConnectorNode.class);
        when(queryFailConn.getConnectorFunctions()).thenReturn(queryFailFuncs);
        when(queryFailConn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        TargetPgAccess queryFailNode = new TargetPgAccess(ctx, queryFailConn, mock(ObsLogger.class));

        TapCreateIndexEvent qFailEv = new TapCreateIndexEvent();
        qFailEv.setTableId(existingTable);
        qFailEv.setIndexList(new ArrayList<>(List.of(new TapIndex().name("i1")
                .indexField(new TapIndexField().name("id").fieldAsc(true)))));
        TapEventException ex15021 = assertThrows(TapEventException.class, () -> queryFailNode.callExecuteCreateIndex(qFailEv));
        assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_QUERY_EXISTS_INDEX_FAILED, ex15021.getCode());

        // 4a. createIndexFunction 经 PDKInvocationMonitor 抛 TapCodeException（TapPdkRunnerUnknownException）时原样透传
        ConnectorFunctions createFailFuncs = new ConnectorFunctions();
        createFailFuncs.supportQueryIndexes((c, t, consumer) -> consumer.accept(Collections.emptyList()));
        createFailFuncs.supportCreateIndex((c, t, e) -> {
            throw new RuntimeException("simulated pg permission denied on CREATE INDEX");
        });
        ConnectorNode createFailConn = mock(ConnectorNode.class);
        when(createFailConn.getConnectorFunctions()).thenReturn(createFailFuncs);
        when(createFailConn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(createFailConn).applyClassLoaderContext(any(Runnable.class));
        TargetPgAccess createFailNode = new TargetPgAccess(ctx, createFailConn, mock(ObsLogger.class));

        TapCreateIndexEvent cFailEv = new TapCreateIndexEvent();
        cFailEv.setTableId(existingTable);
        cFailEv.setIndexList(new ArrayList<>(List.of(new TapIndex().name("i2")
                .indexField(new TapIndexField().name("id").fieldAsc(true)))));
        assertThrows(io.tapdata.exception.TapCodeException.class, () -> createFailNode.callExecuteCreateIndex(cFailEv));

        // 4b. 非 TapCodeException 异常包装为 15003 (CREATE_INDEX_FAILED)
        ConnectorNode nonTapCodeConn = mock(ConnectorNode.class);
        ConnectorFunctions okFuncs = new ConnectorFunctions();
        okFuncs.supportQueryIndexes((c, t, consumer) -> consumer.accept(Collections.emptyList()));
        okFuncs.supportCreateIndex((c, t, e) -> {
        });
        when(nonTapCodeConn.getConnectorFunctions()).thenReturn(okFuncs);
        when(nonTapCodeConn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        TargetPgAccess nonTapCodeNode = new TargetPgAccess(ctx, nonTapCodeConn, mock(ObsLogger.class)) {
            @Override
            public <T extends io.tapdata.aspect.DataFunctionAspect<T>> io.tapdata.entity.aspect.AspectInterceptResult executeDataFuncAspect(
                    Class<T> aspectClass,
                    java.util.concurrent.Callable<T> callable,
                    io.tapdata.pdk.core.utils.CommonUtils.AnyErrorConsumer<T> consumer) {
                throw new RuntimeException("simulated non-TapCode failure");
            }
        };
        TapCreateIndexEvent cFailEv2 = new TapCreateIndexEvent();
        cFailEv2.setTableId(existingTable);
        cFailEv2.setIndexList(new ArrayList<>(List.of(new TapIndex().name("i3")
                .indexField(new TapIndexField().name("id").fieldAsc(true)))));
        TapEventException ex15003 = assertThrows(TapEventException.class, () -> nonTapCodeNode.callExecuteCreateIndex(cFailEv2));
        assertEquals(TaskTargetProcessorExCode_15.CREATE_INDEX_FAILED, ex15003.getCode());
    }

    @Test
    @DisplayName("ENG-06.2-14 PG 增量/初始化目标表已存在时 succeed=false 的 syncIndex 跳过与 createTargetIndex 补建差异分支")
    void eng06_2_14_pgExistingTableAutoCreateFalseSkipsSyncIndexButBuildsMissingUpdateConditionIndex() throws Exception {
        // 1. 真 PG 目标预建已有表（无源端普通索引、无非主键更新条件索引）：
        //    初始化 createTable(init=true) 收到 CreateTableOptions.tableExists=true -> succeed=false ->
        //    syncIndex(autoCreateTable=false) 跳过源端普通索引 idx_src_only；
        //    而 createTargetIndex 因非主键更新条件 biz_key（usePkAsUpdateConditions=false）仍补建缺失索引（且 createUnique=false 建普通索引）！
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl62_14_exist");
        String table = pair.table();
        String srcOnlyIdx = "idx_" + table + "_src_only";
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, biz_key VARCHAR(64), name VARCHAR(64))");

        List<Field> fields = Arrays.asList(
                TaskFixture.field("id", "INT", "{\"type\":8}", true, 1),
                TaskFixture.field("biz_key", "STRING", "{\"type\":10}", false, 2),
                TaskFixture.field("name", "STRING", "{\"type\":10}", false, 3));
        fields.get(0).setPrimaryKeyPosition(1);
        TableIndexColumn srcIdxCol = new TableIndexColumn();
        srcIdxCol.setColumnName("name");
        srcIdxCol.setColumnPosition(1);
        srcIdxCol.setColumnIsAsc(true);
        TableIndex srcIdx = new TableIndex();
        srcIdx.setIndexName(srcOnlyIdx);
        srcIdx.setUnique(false);
        srcIdx.setColumns(List.of(srcIdxCol));

        pair.source().seedBatchRow(table, mapOf("id", 1, "biz_key", "BK1", "name", "alice"));
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-14-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        DatabaseNode tgtNode = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        tgtNode.setExistDataProcessMode("keepData");
        tgtNode.setSyncIndexEnable(true);
        tgtNode.setUpdateConditionFieldMap(new LinkedHashMap<>(Map.of(table, new ArrayList<>(List.of("biz_key")))));

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(table, fields, List.of(srcIdx))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 1, Duration.ofSeconds(60));
            Map<String, String> defs = pair.targetJdbc().pgIndexDefs(table);
            // syncIndex:519-522 因 tableExists=true (autoCreateTable=false) 跳过同步源端索引 idx_src_only
            assertFalse(containsKeyIgnoreCase(defs, srcOnlyIdx),
                    "目标表已存在时 syncIndex(autoCreateTable=false) 必须跳过同步源端索引 " + srcOnlyIdx + "，实际=" + defs);
            // createTargetIndex 仍按更新条件字段 biz_key 补建非唯一索引（createUnique=succeed.get()=false）
            boolean hasBizKeyIdx = defs.values().stream()
                    .anyMatch(d -> d.toLowerCase(Locale.ROOT).contains("(biz_key)")
                            && !d.toUpperCase(Locale.ROOT).contains("UNIQUE"));
            assertTrue(hasBizKeyIdx,
                    "目标表已存在时 createTargetIndex 仍应按更新条件列 biz_key 补建非唯一索引，实际 pg_indexes=" + defs);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), table);
        }
    }

    @Test
    @DisplayName("ENG-06.2-15 PG 源端 TapDropTableEvent 放行后源元数据移除与目标物理/内存表保留一致性核验")
    void eng06_2_15_pgDropTableRemovesSourceMetadataWhilePreservingTargetPhysicalAndMemoryTable() throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl62_15_dropm");
        String droppedTable = pair.table();
        String keepTable = harness.uniqueTable("ddl62_15_keep");
        harness.onClose(() -> pair.targetJdbc().dropTableIfExists(keepTable));
        pair.source().withDefaultTable(keepTable);
        pair.source().seedBatchRow(droppedTable, mapOf("id", 1, "name", "must_survive_drop"));
        pair.source().seedBatchRow(keepTable, mapOf("id", 1, "name", "keep_1"));

        String taskIdHex = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskIdHex, "it-eng062-15-" + droppedTable,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(droppedTable, keepTable));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(droppedTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)),
                        TaskFixture.TableModelSpec.table(keepTable, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), droppedTable, 1, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), keepTable, 1, Duration.ofSeconds(60));

            pair.source()
                    .emitDropTable(droppedTable)
                    .emitInsert(keepTable, mapOf("id", 2, "name", "after_drop_ok"));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), keepTable, "id", 2, Map.of("name", "after_drop_ok"), Duration.ofSeconds(60));

            // 目标 PG 物理表与存量行完好存活（红线 #2）
            EngineRedLineAssertions.assertTableStillExists(pair.targetJdbc(), droppedTable);
            EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), droppedTable, "id", 1);
            assertEquals("must_survive_drop",
                    String.valueOf(pair.targetJdbc().queryRowByPk(droppedTable, "id", 1).get("name")));

            // 核验 HazelcastBaseNode:993-994 目标内存模型遇 TapDropTableEvent 执行 do nothing（保留目标 TapTable）
            TapTableMap<String, TapTable> tgtMap = TapTableMap.create("tgt-mem-drop");
            TapTable tgtTable = new TapTable(droppedTable);
            tgtTable.add(new TapField("id", "INT").primaryKeyPos(1));
            tgtMap.putNew(droppedTable, tgtTable, "qn_" + droppedTable);
            DataProcessorContext tgtCtx = mock(DataProcessorContext.class);
            TaskDto memDropTask = new TaskDto();
            memDropTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            when(tgtCtx.getTaskDto()).thenReturn(memDropTask);
            DatabaseNode memDropDto = new DatabaseNode();
            memDropDto.setId("tgt-mem-drop");
            when(tgtCtx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) memDropDto);
            when(tgtCtx.getTapTableMap()).thenReturn(tgtMap);
            TargetAccessForPart memNode = new TargetAccessForPart(tgtCtx);

            TapDropTableEvent dropEv = new TapDropTableEvent();
            dropEv.setTableId(droppedTable);
            dropEv.addInfo(TargetAccessForPart.DAG_DATA_SERVICE_KEY, mock(DAGDataServiceImpl.class));
            TapdataEvent wrappedDrop = new TapdataEvent();
            wrappedDrop.setTapEvent(dropEv);
            ReflectionTestUtils.invokeMethod(memNode, "updateTapTable", wrappedDrop, droppedTable);
            assertNotNull(tgtMap.get(droppedTable),
                    "HazelcastBaseNode:993-994 目标节点收到 TapDropTableEvent 后必须保留内存 TapTable (do nothing)");

            // 停机后目标物理表与存量行依然完好，重启任务无报错且 keepTable 增量恢复正常
            harness.stopCleanly(taskId);
            EngineRedLineAssertions.assertTableStillExists(pair.targetJdbc(), droppedTable);
            EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), droppedTable, "id", 1);

            String resumedTaskId = harness.runtime().submitTask(task);
            try {
                harness.runtime().awaitTaskStatus(resumedTaskId, 60, TaskDto.STATUS_RUNNING);
                harness.runtime().awaitSyncStage(resumedTaskId, "CDC", 90);
                pair.source().emitInsert(keepTable, mapOf("id", 3, "name", "after_restart_ok"));
                EngineFeatureHarness.awaitRowEquals(
                        pair.targetJdbc(), keepTable, "id", 3, Map.of("name", "after_restart_ok"), Duration.ofSeconds(60));
                EngineRedLineAssertions.assertSentinelRowIntact(pair.targetJdbc(), droppedTable, "id", 1);
                assertTrue(harness.tm().getErrorEvents(resumedTaskId).isEmpty());
            } finally {
                harness.stopCleanly(resumedTaskId);
            }
        } finally {
            try {
                harness.stopIfRunning(taskId);
            } finally {
                pair.targetJdbc().dropTableIfExists(droppedTable);
                pair.targetJdbc().dropTableIfExists(keepTable);
            }
        }
    }

    private static TapTable buildSubPartitionTapTable(String subTableId, String masterTableId) {
        TapTable sub = new TapTable(subTableId);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        TapField name = new TapField("name", "STRING").tapType(new TapString().bytes(64L)).nullable(true);
        sub.add(id);
        sub.add(name);
        sub.setPartitionInfo(new TapPartition());
        sub.setPartitionMasterTableId(masterTableId);
        return sub;
    }

    private static EngineFeatureHarness.DbPair newPgDdlPair(String tablePrefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(tablePrefix);
        pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        pair.sourceSpec().config.put("ddlTriggerEnable", true);
        pair.sourceSpec().config.put("ddlTriggerSchema", "public");
        return pair;
    }

    private static FakePdkToPgPair newFakePdkToPgPair(String tablePrefix) {
        RealConnectorGate.require("postgresql");
        String table = harness.uniqueTable(tablePrefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + tablePrefix).withDefaultTable(table);
        harness.onClose(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), srcEp.hubKey())
                .name("fake-src-" + table);

        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String schema = (tgt.schema() != null && !tgt.schema().isBlank()) ? tgt.schema() : "public";
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                harness.newObjectIdHex(), tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database(), schema)
                .name("pg-tgt-" + table);
        String jdbcUrl = "jdbc:postgresql://" + tgt.host() + ":" + tgt.port() + "/" + tgt.database();
        DirectDbVerifiers.DirectJdbcVerifier tgtJdbc = DirectDbVerifiers.jdbc(jdbcUrl, tgt.username(), tgt.password());
        harness.onClose(() -> tgtJdbc.dropTableIfExists(table));
        return new FakePdkToPgPair(table, srcSpec, tgtSpec, srcEp, tgtJdbc);
    }

    private static void stopCleanlyAndCleanupPgDdl(String taskId, EngineFeatureHarness.DbPair pair, String table) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceJdbc().dropTableIfExists(table);
            pair.targetJdbc().dropTableIfExists(table);
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
        }
    }

    private static void stopCleanlyAndDropTargetTables(
            String taskId, DirectDbVerifiers.DirectJdbcVerifier targetJdbc, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            for (String t : tables) {
                targetJdbc.dropTableIfExists(t);
            }
        }
    }

    private static boolean containsKeyIgnoreCase(Map<String, String> map, String key) {
        return getIgnoreCase(map, key) != null;
    }

    private static String getIgnoreCase(Map<String, String> map, String key) {
        for (Map.Entry<String, String> e : map.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(key)) {
                return e.getValue();
            }
        }
        return null;
    }

    private static Field pkIntField(String name, int pos) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8}", true, pos);
        f.setPrimaryKeyPosition(1);
        f.setIsNullable(false);
        return f;
    }

    private static Field varcharField(String name, int len, int pos, boolean nullable) {
        Field f = TaskFixture.field(name, "character varying(" + len + ")", "{\"type\":10}", false, pos);
        f.setIsNullable(nullable);
        return f;
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private record FakePdkToPgPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
    }

    private static class TargetPgAccess extends HazelcastTargetPdkDataNode {
        private final ConnectorNode connectorNode;

        TargetPgAccess(DataProcessorContext ctx, ConnectorNode connectorNode, ObsLogger obsLogger) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.obsLogger = obsLogger;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        boolean callExecuteTruncate(TapClearTableEvent ev) {
            return executeTruncateFunction(ev);
        }

        boolean callExecuteCreateIndex(TapCreateIndexEvent ev) {
            return executeCreateIndexFunction(ev);
        }
    }

    private static final class TargetAccessForPart extends HazelcastTargetPdkDataNode {
        static final String DAG_DATA_SERVICE_KEY = DAG_DATA_SERVICE_INFO_KEY;

        TargetAccessForPart(DataProcessorContext ctx) {
            super(ctx);
            this.obsLogger = mock(ObsLogger.class);
        }
    }
}
