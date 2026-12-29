package io.tapdata.engine.it;

import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * ENG-01.3 进程级重启同外存恢复（PG→PG）、{@code tableId != tableName} 写 {@code OVER} 键名错位缺陷回归、
 * 旧版遗留裸标记空值恢复回退重扫，以及嵌套 {@code LinkedHashMap} 断点编解码保序验证（PostgreSQL 真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#113} 4 条 PostgreSQL 用例：
 * {@code ENG-01-14}、{@code ENG-01.3-05}、{@code ENG-01.3-06}、{@code ENG-01.3-07}。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("ENG-01.3 进程级同外存恢复与 BatchOffset 断点契约（PostgreSQL 真库）")
class TaskRestartBatchOffsetPostgresIT {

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
    @Order(4)
    @DisplayName("ENG-01-14 D1.9 进程级重启 EngineRuntime 挂载同外存完整恢复位点，停机窗口 PG 变更零丢失")
    void eng01_14_processLevelRestartWithSameExternalStorageRecoversPgCdcZeroLoss() throws Exception {
        DbForgeLeasePool.LeaseEndpoint srcEp = DbForgeProvisioner.acquireSlot("pg_src", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint tgtEp = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        DbForgeLeasePool.LeaseEndpoint extMongo = DbForgeProvisioner.acquireSlot("ext_mongo", DbType.MONGODB);

        String srcJdbcUrl = "jdbc:postgresql://" + srcEp.host() + ":" + srcEp.port() + "/" + srcEp.database();
        String tgtJdbcUrl = "jdbc:postgresql://" + tgtEp.host() + ":" + tgtEp.port() + "/" + tgtEp.database();
        DirectDbVerifiers.DirectJdbcVerifier srcDb = DirectDbVerifiers.jdbc(srcJdbcUrl, srcEp.username(), srcEp.password());
        DirectDbVerifiers.DirectJdbcVerifier tgtDb = DirectDbVerifiers.jdbc(tgtJdbcUrl, tgtEp.username(), tgtEp.password());

        String table = "it_eng0114_" + new ObjectId().toHexString().substring(16);
        String srcNodeId = "pg-src-" + table;
        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(srcJdbcUrl, srcEp.username(), srcEp.password());

        // 释放类级 harness 以便在单 JVM 内做干净的独立 EngineRuntime 同外存重启，finally 必恢复
        harness.close();
        harness = null;

        EngineRuntime rt = null;
        String taskId = null;
        try {
            srcDb.execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pg_init_1");
            srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "pg_init_2");

            String srcSchema = (srcEp.schema() != null && !srcEp.schema().isBlank()) ? srcEp.schema() : "public";
            String tgtSchema = (tgtEp.schema() != null && !tgtEp.schema().isBlank()) ? tgtEp.schema() : "public";
            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.postgresql(
                    new ObjectId().toHexString(), srcEp.host(), srcEp.port(), srcEp.username(), srcEp.password(), srcEp.database(), srcSchema);
            TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                    new ObjectId().toHexString(), tgtEp.host(), tgtEp.port(), tgtEp.username(), tgtEp.password(), tgtEp.database(), tgtSchema);

            EngineRuntime.EngineRuntimeConfig cfg = new EngineRuntime.EngineRuntimeConfig();
            cfg.connectorJarDir = RealConnectorGate.resolvePreferredJarDir().toFile();
            cfg.externalStorageType = "mongodb";
            cfg.externalStorageUri = TaskFixture.mongoUri(
                    extMongo.host(), extMongo.port(), extMongo.username(), extMongo.password(), extMongo.database());
            cfg.port = 0;

            rt = EngineRuntime.start(cfg);
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    new ObjectId().toHexString(), "it-eng01-14-pg-restart",
                    srcSpec.id, tgtSpec.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);
            Stage6ALifecycleSupport.isolateSourceNodeId(task, srcNodeId);
            TaskFixture.prepareCustom(rt, task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));

            taskId = rt.submitTask(task);
            rt.awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);
            rt.awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitRowEquals(tgtDb, table, "id", 1, Map.of("name", "pg_init_1"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(tgtDb, table, "id", 2, Map.of("name", "pg_init_2"), Duration.ofSeconds(60));
            Stage6ALifecycleSupport.awaitMilestoneStatus(rt.tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 目标写入哨兵行，验证重启后不重扫全量/不 dropTable
            tgtDb.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", -1, "pg_sentinel_keep");

            // 停机 + 停机窗口写入 I/U/D + 进程级重启挂载同一 MongoDB 外存
            rt.requestStopTask(taskId);
            rt.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");

            srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "pg_window_ins_3");
            srcDb.executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "pg_window_upd_1", 1);
            srcDb.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            rt = rt.restartWithSameStorage();
            rt.resubmitExistingTask(taskId);
            rt.awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);
            Stage6ALifecycleSupport.awaitMilestoneStatus(rt.tm(), taskId, "SNAPSHOT", "SKIP", Duration.ofSeconds(45));

            EngineFeatureHarness.awaitRowEquals(tgtDb, table, "id", 1, Map.of("name", "pg_window_upd_1"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(tgtDb, table, "id", 3, Map.of("name", "pg_window_ins_3"), Duration.ofSeconds(60));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                try {
                    return tgtDb.queryRowByPk(table, "id", 2) == null;
                } catch (Exception e) {
                    return false;
                }
            }, "停机窗口 DELETE id=2 必须落目标");
            EngineRedLineAssertions.assertSentinelRowIntact(tgtDb, table, "id", -1);

            rt.requestStopTask(taskId);
            rt.awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
        } finally {
            if (rt != null) {
                rt.close();
            }
            Stage6ALifecycleSupport.dropPgTablesQuietly(srcDb, table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(tgtDb, table);
            List<String> slotsAfter = Stage6ALifecycleSupport.listPgLogicalSlots(srcJdbcUrl, srcEp.username(), srcEp.password());
            for (String s : slotsAfter) {
                if (!slotsBefore.contains(s)) {
                    Stage6ALifecycleSupport.dropPgSlotQuietly(srcJdbcUrl, srcEp.username(), srcEp.password(), s);
                }
            }
            harness = EngineFeatureHarness.open();
        }
    }

    @Test
    @Order(1)
    @DisplayName("ENG-01.3-05 tableId != tableName 时 syncProgress 写 OVER 键名不一致（L774 vs L501/L656）缺陷回归")
    void eng01_3_05_tableIdVsTableNameOverKeyMismatchDefectRegression() throws Throwable {
        // 真实复现 HazelcastSourcePdkDataNode#doSnapshot / #doSnapshotInvoke 的键名不一致：
        // L500-501 读取与 L656 写 RUNNING 均用 tableId (= tapTable.getId())，但 L774 写 OVER 却用 tableName！
        String tableName = "orders_physical";
        String tableId = "public.orders_logical_id";
        TapTable tapTable = new TapTable(tableId, tableName);

        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("it-eng013-05-key-mismatch");
        task.setType(TaskDto.TYPE_INITIAL_SYNC);
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        task.setDynamicAdjustMemoryUsage(false);

        TapTableMap<String, TapTable> tableMap = TapTableMap.create("node-013-05");
        tableMap.putNew(tableName, tapTable, tableName);

        com.tapdata.tm.commons.dag.nodes.DatabaseNode srcDbNode = new com.tapdata.tm.commons.dag.nodes.DatabaseNode();
        srcDbNode.setId("node-013-05");
        srcDbNode.setName("pg_src_013_05");

        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(srcDbNode)
                .withTapTableMap(tableMap)
                .withTaskConfig(com.tapdata.entity.task.config.TaskConfig.create()
                        .taskRetryConfig(com.tapdata.entity.task.config.TaskRetryConfig.create()
                                .retryIntervalSecond(1L).maxRetryTimeSecond(0L)))
                .build();

        HazelcastSourcePdkDataNode node = spy(new HazelcastSourcePdkDataNode(ctx) {
            @Override
            protected io.tapdata.flow.engine.V2.task.TerminalMode getTerminatedMode() {
                return null;
            }
        });
        SyncProgress syncProgress = new SyncProgress();
        syncProgress.setBatchOffsetObj(new ConcurrentHashMap<String, Object>());
        ReflectionTestUtils.setField(node, "syncProgress", syncProgress);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "sourceRunnerFirstTime", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "sourceStateAspect",
                new io.tapdata.aspect.SourceStateAspect().dataProcessorContext(ctx));
        ReflectionTestUtils.setField(node, "cdcDelayCalculation",
                new com.tapdata.tm.commons.cdcdelay.CdcDelayDisable());
        ReflectionTestUtils.setField(node, "skipErrorTable",
                io.tapdata.task.skiperrortable.ISkipErrorTable.EMPTY);
        com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField npvf =
                mock(com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField.class);
        when(npvf.addHashValue(any())).thenReturn(true);
        ReflectionTestUtils.setField(node, "noPrimaryKeyVirtualField", npvf);
        ReflectionTestUtils.setField(node, "eventsLock", new ReentrantLock());
        ReflectionTestUtils.setField(node, "readBatchSize", 10);

        ConnectorNode connectorNode = mock(ConnectorNode.class);
        ConnectorFunctions functions = new ConnectorFunctions();
        BatchReadFunction batchReadFn = (connectorCtx, t, offset, batchSize, consumer) -> {
            TapInsertRecordEvent ev = TapInsertRecordEvent.create().table(tableId).after(Map.of("id", 1));
            ev.setTime(System.currentTimeMillis());
            consumer.accept(Collections.singletonList(ev), Map.of("cursor", 1));
        };
        functions.supportBatchRead(batchReadFn);
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);
        doReturn(connectorNode).when(node).getConnectorNode();
        doNothing().when(node).enqueue(any());

        // 通过真实反射执行 doSnapshotInvoke（透传 PDKInvocationMonitor 执行 pdkMethodInvoker，完整走 L656 写 RUNNING + L774 写 OVER）
        Object doSnapFuncs = ReflectionTestUtils.invokeMethod(node, "checkFunctions", Collections.singletonList(tableName));
        try (org.mockito.MockedStatic<io.tapdata.pdk.core.monitor.PDKInvocationMonitor> mon =
                     org.mockito.Mockito.mockStatic(io.tapdata.pdk.core.monitor.PDKInvocationMonitor.class)) {
            mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                    any(), any(), any(io.tapdata.pdk.core.entity.params.PDKMethodInvoker.class)))
                    .thenAnswer(inv -> {
                        io.tapdata.pdk.core.entity.params.PDKMethodInvoker invoker = inv.getArgument(2);
                        invoker.getRunnable().run();
                        return null;
                    });
            ReflectionTestUtils.invokeMethod(node, "doSnapshotInvoke",
                    tableName, doSnapFuncs, tapTable, new AtomicBoolean(true), tableId);
        }

        // 先断言事实：L656 写了 tableId -> RUNNING，L774 写了 tableName -> OVER（双键分裂）
        @SuppressWarnings("unchecked")
        Map<String, Object> offsetMap = (Map<String, Object>) syncProgress.getBatchOffsetObj();
        assertTrue(offsetMap.containsKey(tableId), "L656 必须按 tableId 写入了 RUNNING 记录");
        assertTrue(offsetMap.containsKey(tableName), "L774 实际按 tableName 写入了 OVER 记录");
        assertTrue(BatchOffsetUtil.batchIsOverOfTable(syncProgress, tableName),
                "L774 写在了 tableName 键下");

        // Strict XFAIL 锁死真实缺陷：重启时 L501 使用 tableId 判定 batchIsOverOfTable(syncProgress, tableId) 应为 true
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#113/ENG-DEF-TBD-6A-01",
                "HazelcastSourcePdkDataNode#doSnapshotInvoke L774 写 OVER 使用 tableName 而非 tableId，与 L501/L656 键名错位导致重启无法跳过已完成表",
                "expected OVER under tableId",
                () -> assertTrue(BatchOffsetUtil.batchIsOverOfTable(syncProgress, tableId),
                        "expected OVER under tableId=" + tableId + ", actual batchOffsetObj=" + offsetMap));
    }

    @Test
    @Order(2)
    @DisplayName("ENG-01.3-06 旧版遗留仅含 batch_read_connector_status 无 offset 及空值裸标记恢复回退整表重扫")
    void eng01_3_06_legacyMarkerWithoutOffsetAndNullValuesRecoverWithoutNpeAndRescanFullTable() throws Exception {
        // 1. 直接核验 BatchOffsetUtil#asConcurrentBatchOffset 与 getBatchOffsetOfTable 容错契约
        Map<String, Object> bareMarkerWithNull = new HashMap<>();
        bareMarkerWithNull.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, TableBatchReadStatus.RUNNING.name());
        bareMarkerWithNull.put("batch_read_connector_offset", null);

        Object concurrentBare = assertDoesNotThrow(() -> BatchOffsetUtil.asConcurrentBatchOffset(bareMarkerWithNull),
                "含 null offset 的裸标记转 ConcurrentHashMap 不得抛 NPE");
        assertInstanceOf(ConcurrentHashMap.class, concurrentBare);

        Map<String, Object> legacyByTable = new HashMap<>();
        Map<String, Object> legacyTableMarker = new HashMap<>();
        legacyTableMarker.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, TableBatchReadStatus.RUNNING.name());
        legacyByTable.put("orders", legacyTableMarker);
        legacyByTable.put("null_entry_table", null);

        Object concurrentMulti = assertDoesNotThrow(() -> BatchOffsetUtil.asConcurrentBatchOffset(legacyByTable),
                "含 null value 条目的 table map 转 ConcurrentHashMap 不得抛 NPE");
        assertInstanceOf(ConcurrentHashMap.class, concurrentMulti);

        SyncProgress legacySp = new SyncProgress();
        legacySp.setBatchOffsetObj(concurrentMulti);
        assertNull(BatchOffsetUtil.getBatchOffsetOfTable(legacySp, "orders"),
                "旧版仅含 batch_read_connector_status 无 offset 的标记必须返回 null 触发整表重扫");
        assertNull(BatchOffsetUtil.getBatchOffsetOfTable(legacySp, "null_entry_table"));

        // 2. 端到端真 PG 验证：向任务 syncProgress 注入旧版仅含 batch_read_connector_status 的 RUNNING 标记后启动，
        //    确认引擎不抛 NPE 且回退整表重扫，PG 目标零丢行
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("legacy_marker");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        String tgtNodeId = TaskDtoBuilder.TARGET_NODE_ID;
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        // 还原重启现场：目标端已建好表，重启恢复从旧版无 offset 标记回退整表重扫
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "legacy_1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "legacy_2");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "legacy_3");

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                taskId, "it-eng013-06-legacy-marker",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        Stage6ALifecycleSupport.isolateSourceNodeId(task, srcNodeId);

        String pairKey = "[\"" + srcNodeId + "\",\"" + tgtNodeId + "\"]";
        Map<String, Object> legacyMap = new LinkedHashMap<>();
        Map<String, Object> legacyOnlyStatus = new LinkedHashMap<>();
        legacyOnlyStatus.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, TableBatchReadStatus.RUNNING.name());
        legacyMap.put(table, legacyOnlyStatus);
        String encodedLegacyBatchOffset = PdkUtil.encodeOffset(legacyMap);
        String legacyProgressJson = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(
                Map.of("syncStage", "INITIAL_SYNC", "batchOffset", encodedLegacyBatchOffset));
        task.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", Map.of(pairKey, legacyProgressJson))));

        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));

        try {
            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

            assertEquals(3L, pair.targetJdbc().count(table), "回退整表重扫后 PG 目标必须零丢行（精确 3 行）");
            assertEquals("legacy_1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertEquals("legacy_2", pair.targetJdbc().queryRowByPk(table, "id", 2).get("name"));
            assertEquals("legacy_3", pair.targetJdbc().queryRowByPk(table, "id", 3).get("name"));
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
        }
    }

    @Test
    @Order(3)
    @DisplayName("ENG-01.3-07 断点编解码仅下钻一层保留嵌套 LinkedHashMap 位点顺序与 ConcurrentHashMap 顶层类型")
    void eng01_3_07_encodeDecodeDescendsOneLevelPreservingLinkedHashMapOrderAndConcurrentTopLevel() throws Exception {
        // 1. 构造多层嵌套有序 LinkedHashMap 复合位点，验证编解码往返保留类型、键序与顶层 ConcurrentHashMap
        LinkedHashMap<String, Object> nestedInner = new LinkedHashMap<>();
        nestedInner.put("z_col", 100);
        nestedInner.put("a_col", "alpha");
        nestedInner.put("m_col", 42L);

        LinkedHashMap<String, Object> connectorOffset = new LinkedHashMap<>();
        connectorOffset.put("schema", "public");
        connectorOffset.put("compositeKey", nestedInner);
        connectorOffset.put("pageNo", 7);

        SyncProgress sp = new SyncProgress();
        sp.setBatchOffsetObj(new ConcurrentHashMap<String, Object>());
        BatchOffsetUtil.updateBatchOffset(sp, "pg_orders", connectorOffset, TableBatchReadStatus.RUNNING.name());

        ObjectSerializable serializer = InstanceFactory.instance(ObjectSerializable.class);
        Object encoded = BatchOffsetUtil.encodeConnectorOffset(sp.getBatchOffsetObj(),
                obj -> PdkUtil.ENCODE_PREFIX + java.util.Base64.getEncoder().encodeToString(serializer.fromObject(obj)));
        assertInstanceOf(Map.class, encoded);

        @SuppressWarnings("unchecked")
        Map<String, Object> encodedTableEntry = (Map<String, Object>) ((Map<?, ?>) encoded).get("pg_orders");
        assertNotNull(encodedTableEntry);
        assertInstanceOf(String.class, encodedTableEntry.get("batch_read_connector_offset"));
        assertTrue(((String) encodedTableEntry.get("batch_read_connector_offset")).startsWith(PdkUtil.ENCODE_PREFIX));

        Object decoded = BatchOffsetUtil.decodeConnectorOffset(encoded, str -> {
            String raw = str.substring(PdkUtil.ENCODE_PREFIX.length());
            return serializer.toObject(java.util.Base64.getDecoder().decode(raw),
                    new ObjectSerializable.ToObjectOptions().classLoader(getClass().getClassLoader()), true);
        });
        Object restoredTop = BatchOffsetUtil.asConcurrentBatchOffset(decoded);
        assertInstanceOf(ConcurrentHashMap.class, restoredTop, "顶层容器经恢复后必须保持 ConcurrentHashMap");

        SyncProgress restoredSp = new SyncProgress();
        restoredSp.setBatchOffsetObj(restoredTop);
        Object restoredPayload = BatchOffsetUtil.getBatchOffsetOfTable(restoredSp, "pg_orders");
        assertInstanceOf(LinkedHashMap.class, restoredPayload, "连接器位点必须保留 LinkedHashMap 原类型");
        @SuppressWarnings("unchecked")
        LinkedHashMap<String, Object> restoredOuter = (LinkedHashMap<String, Object>) restoredPayload;
        assertEquals(List.of("schema", "compositeKey", "pageNo"), new ArrayList<>(restoredOuter.keySet()),
                "外层 LinkedHashMap 键序必须完全保留");
        Object restoredInnerObj = restoredOuter.get("compositeKey");
        assertInstanceOf(LinkedHashMap.class, restoredInnerObj, "嵌套内层 LinkedHashMap 不得被降级为 HashMap");
        @SuppressWarnings("unchecked")
        LinkedHashMap<String, Object> restoredInner = (LinkedHashMap<String, Object>) restoredInnerObj;
        assertEquals(List.of("z_col", "a_col", "m_col"), new ArrayList<>(restoredInner.keySet()),
                "嵌套内层 LinkedHashMap 键序必须完全保留");

        // 2. 联动真 PG 任务停机→重启断点续跑，核对无类型转换异常且数据完整一致
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nested_offset");
        String table = pair.table();
        String srcNodeId = "pg-src-" + table;
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pg_ord_1");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng013-07-pg-offset",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        List<String> slotsBefore = Stage6ALifecycleSupport.listPgLogicalSlots(
                jdbcUrlOf(pair.sourceSpec()), String.valueOf(pair.sourceSpec().config.get("user")),
                String.valueOf(pair.sourceSpec().config.get("password")));

        String taskId = null;
        try {
            taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.pgIntPkFields(), srcNodeId);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "pg_ord_1"), Duration.ofSeconds(60));
            harness.stopCleanly(taskId);

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "pg_ord_2");
            harness.runtime().resubmitExistingTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "pg_ord_2"), Duration.ofSeconds(60));
            harness.stopCleanly(taskId);
        } finally {
            harness.stopIfRunning(taskId);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.sourceJdbc(), table);
            Stage6ALifecycleSupport.dropPgTablesQuietly(pair.targetJdbc(), table);
            String user = String.valueOf(pair.sourceSpec().config.get("user"));
            String pwd = String.valueOf(pair.sourceSpec().config.get("password"));
            String url = jdbcUrlOf(pair.sourceSpec());
            for (String s : Stage6ALifecycleSupport.listPgLogicalSlots(url, user, pwd)) {
                if (!slotsBefore.contains(s)) {
                    Stage6ALifecycleSupport.dropPgSlotQuietly(url, user, pwd, s);
                }
            }
        }
    }

    private static String jdbcUrlOf(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }
}
