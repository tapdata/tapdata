package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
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
import io.tapdata.schema.TapTableUtil;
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
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * ENG-01.3 进程级重启同外存恢复（PG→PG）、{@code tableId != tableName} 写 {@code OVER} 键名错位缺陷回归、
 * 旧版遗留裸标记空值恢复回退重扫，以及嵌套 {@code LinkedHashMap} 断点编解码保序并直通真实恢复入口验证（PostgreSQL 真库）。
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

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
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
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try {
            DbForgeLeasePool.LeaseEndpoint srcEp = DbForgeProvisioner.acquireSlot("pg_src", DbType.POSTGRESQL);
            DbForgeLeasePool.LeaseEndpoint tgtEp = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
            DbForgeLeasePool.LeaseEndpoint extMongo = DbForgeProvisioner.acquireSlot("ext_mongo", DbType.MONGODB);

            String srcJdbcUrl = "jdbc:postgresql://" + srcEp.host() + ":" + srcEp.port() + "/" + srcEp.database();
            String tgtJdbcUrl = "jdbc:postgresql://" + tgtEp.host() + ":" + tgtEp.port() + "/" + tgtEp.database();
            DirectDbVerifiers.DirectJdbcVerifier srcDb = DirectDbVerifiers.jdbc(srcJdbcUrl, srcEp.username(), srcEp.password());
            DirectDbVerifiers.DirectJdbcVerifier tgtDb = DirectDbVerifiers.jdbc(tgtJdbcUrl, tgtEp.username(), tgtEp.password());

            String table = "it_eng0114_" + new ObjectId().toHexString().substring(16);
            String srcNodeId = "pg-src-" + table;
            String taskId = new ObjectId().toHexString();
            final EngineRuntime[] rtHolder = new EngineRuntime[1];
            final String[] capturedSlot = new String[1];

            // 释放类级 harness 以便在单 JVM 内做干净的独立 EngineRuntime 同外存重启，并立即注册重建兜底
            harness.close();
            harness = null;
            cleanup.register(() -> {
                if (harness == null) {
                    harness = EngineFeatureHarness.open();
                }
            });
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(tgtDb, table));
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(srcDb, table));
            cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                    srcDb, rtHolder[0] != null ? rtHolder[0].tm() : null, taskId,
                    srcJdbcUrl, srcEp.username(), srcEp.password(), capturedSlot[0]));
            cleanup.register(() -> {
                if (rtHolder[0] != null) {
                    rtHolder[0].close();
                    rtHolder[0] = null;
                }
            });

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

            rtHolder[0] = EngineRuntime.start(cfg);
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng01-14-pg-restart",
                    srcSpec.id, tgtSpec.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "dropTable", null, null, null, null, null);
            Stage6ALifecycleSupport.isolateSourceNodeId(task, srcNodeId);
            TaskFixture.prepareCustom(rtHolder[0], task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));

            rtHolder[0].submitTask(task);
            rtHolder[0].awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);
            rtHolder[0].awaitSyncStage(taskId, "CDC", 120);
            capturedSlot[0] = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    rtHolder[0].tm(), taskId, Collections.emptySet(), srcJdbcUrl, srcEp.username(), srcEp.password(), Duration.ofSeconds(30));

            EngineFeatureHarness.awaitRowEquals(tgtDb, table, "id", 1, Map.of("name", "pg_init_1"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(tgtDb, table, "id", 2, Map.of("name", "pg_init_2"), Duration.ofSeconds(60));
            Stage6ALifecycleSupport.awaitMilestoneStatus(rtHolder[0].tm(), taskId, "SNAPSHOT", "FINISH", Duration.ofSeconds(30));

            // 目标写入哨兵行，验证重启后不重扫全量/不 dropTable
            tgtDb.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", -1, "pg_sentinel_keep");

            // 停机并关闭引擎上下文，在引擎关闭窗口内写入 I/U/D，随后进程级重启挂载同一 MongoDB 外存
            rtHolder[0].requestStopTask(taskId);
            rtHolder[0].awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
            rtHolder[0].closeEngineOnly();

            srcDb.executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "pg_window_ins_3");
            srcDb.executeUpdate("UPDATE \"" + table + "\" SET name = ? WHERE id = ?", "pg_window_upd_1", 1);
            srcDb.executeUpdate("DELETE FROM \"" + table + "\" WHERE id = ?", 2);

            rtHolder[0] = rtHolder[0].restartWithSameStorage();
            rtHolder[0].resubmitExistingTask(taskId);
            rtHolder[0].awaitTaskStatus(taskId, 120, TaskDto.STATUS_RUNNING);
            Stage6ALifecycleSupport.awaitMilestoneStatus(rtHolder[0].tm(), taskId, "SNAPSHOT", "SKIP", Duration.ofSeconds(45));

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

            rtHolder[0].requestStopTask(taskId);
            rtHolder[0].awaitTaskStatus(taskId, 60, TaskDto.STATUS_STOP, "stopped");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @Order(1)
    @DisplayName("ENG-01.3-05 tableId != tableName 时 syncProgress 写 OVER 键名不一致（L774 vs L501/L656）缺陷回归")
    void eng01_3_05_tableIdVsTableNameOverKeyMismatchDefectRegression() throws Throwable {
        // 经正常 TM 元数据加载入口 TapTableUtil.getTapTableMapByNodeId(nodeId) 还原真实 tableName != tableId 组合
        // （与 MetadataInstancesServiceImpl#getNodeMapping L1625-1652 对含命名空间表生成 "schema.table" -> qualifiedName，
        //   而 PdkSchemaConvert.toPdk L89 按 originalName 构造 TapTable 使 tapTable.getId()="orders_physical" 一致），
        // 再走真实外层入口 doSnapshot(tableList) 首轮全量 + 重启第二轮 doSnapshot 验证重复全量问题。
        String nodeId = "node-013-05-" + new ObjectId().toHexString().substring(16);
        String tableMapKey = "pg_db.public.orders_physical";
        String originalTableId = "orders_physical";
        String qualifiedName = "T_" + nodeId + "_" + originalTableId;

        Map<String, Object> tableMapDoc = new LinkedHashMap<>();
        tableMapDoc.put("_id", nodeId + "_tmap");
        tableMapDoc.put("nodeId", nodeId);
        tableMapDoc.put("tableMap", Map.of(tableMapKey, qualifiedName));

        TapTable loadedSchema = new TapTable(originalTableId);
        Map<String, Object> tapTableDoc = new LinkedHashMap<>();
        tapTableDoc.put("_id", nodeId + "_ttbl");
        tapTableDoc.put("qualified_name", qualifiedName);
        tapTableDoc.put("tapTable", loadedSchema);

        harness.tm().upsert("MetadataInstances/node/tableMap", tableMapDoc);
        harness.tm().upsert("MetadataInstances/tapTables", tapTableDoc);
        try {
            // 1. 走生产真实模型加载入口 TapTableUtil.getTapTableMapByNodeId 验证加载出 tableName != tableId
            TapTableMap<String, TapTable> tableMap = TapTableUtil.getTapTableMapByNodeId(nodeId);
            assertTrue(tableMap.containsKey(tableMapKey), "正常模型加载应含命名空间键 " + tableMapKey);
            TapTable resolved = tableMap.get(tableMapKey);
            assertNotNull(resolved, "TapTableMap.get(tableMapKey) 必须经 MetadataInstances/tapTables 解析出 TapTable");
            assertEquals(originalTableId, resolved.getId(), "经正常元数据加载后 tableId 应为 originalName");
            assertTrue(!tableMapKey.equals(resolved.getId()), "前置前提：正常模型加载产生 tableName != tableId");

            TaskDto task = new TaskDto();
            task.setId(new ObjectId());
            task.setName("it-eng013-05-key-mismatch");
            task.setType(TaskDto.TYPE_INITIAL_SYNC);
            task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            task.setDynamicAdjustMemoryUsage(false);

            DatabaseNode srcDbNode = new DatabaseNode();
            srcDbNode.setId(nodeId);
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
            ReflectionTestUtils.setField(node, "endSnapshotLoop", new AtomicBoolean(false));
            ReflectionTestUtils.setField(node, "sourceRunnerLock", new ReentrantLock());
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

            AtomicInteger batchReadInvocations = new AtomicInteger(0);
            ConnectorNode connectorNode = mock(ConnectorNode.class);
            ConnectorFunctions functions = new ConnectorFunctions();
            BatchReadFunction batchReadFn = (connectorCtx, t, offset, batchSize, consumer) -> {
                batchReadInvocations.incrementAndGet();
                TapInsertRecordEvent ev = TapInsertRecordEvent.create().table(t.getId()).after(Map.of("id", 1));
                ev.setTime(System.currentTimeMillis());
                consumer.accept(Collections.singletonList(ev), Map.of("cursor", 1));
            };
            functions.supportBatchRead(batchReadFn);
            when(connectorNode.getConnectorFunctions()).thenReturn(functions);
            doReturn(connectorNode).when(node).getConnectorNode();
            doNothing().when(node).enqueue(any());

            // 2. 通过真实外层入口 doSnapshot(tableList) 运行首轮全量 + 模拟重启第二轮 doSnapshot
            List<String> tableList = new ArrayList<>(tableMap.keySet());
            try (org.mockito.MockedStatic<io.tapdata.pdk.core.monitor.PDKInvocationMonitor> mon =
                         org.mockito.Mockito.mockStatic(io.tapdata.pdk.core.monitor.PDKInvocationMonitor.class)) {
                mon.when(() -> io.tapdata.pdk.core.monitor.PDKInvocationMonitor.invoke(
                        any(), any(), any(io.tapdata.pdk.core.entity.params.PDKMethodInvoker.class)))
                        .thenAnswer(inv -> {
                            io.tapdata.pdk.core.entity.params.PDKMethodInvoker invoker = inv.getArgument(2);
                            invoker.getRunnable().run();
                            return null;
                        });
                // 首轮全量（走完整 doSnapshot 外层入口）
                ReflectionTestUtils.invokeMethod(node, "doSnapshot", new ArrayList<>(tableList));
                assertEquals(1, batchReadInvocations.get(), "首轮全量应执行恰好 1 次 batchRead");

                // 模拟重启复用同一 syncProgress 再进 doSnapshot：L501 检查 batchIsOverOfTable(syncProgress, tableId)
                ReflectionTestUtils.setField(node, "endSnapshotLoop", new AtomicBoolean(false));
                ReflectionTestUtils.invokeMethod(node, "doSnapshot", new ArrayList<>(tableList));
            }

            // 3. 绝不放依赖缺陷现状的反向前置断言（确保修复后直接 XPASS）；
            //    仅把正确的业务预期（tableId 标 OVER 且重启二轮跳过重扫）放进 Strict XFAIL
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#113/ENG-DEF-TBD-6A-01",
                    "HazelcastSourcePdkDataNode#doSnapshotInvoke L774 写 OVER 使用 tableName 而非 tableId，与 L501/L656 键名错位导致重启无法跳过已完成表并重复全量扫描",
                    "expected OVER under tableId",
                    () -> {
                        assertTrue(BatchOffsetUtil.batchIsOverOfTable(syncProgress, originalTableId),
                                "expected OVER under tableId=" + originalTableId + ", actual batchOffsetObj=" + syncProgress.getBatchOffsetObj());
                        assertEquals(1, batchReadInvocations.get(),
                                "expected OVER under tableId to skip duplicate snapshot read on restart");
                    });
        } finally {
            harness.tm().deleteById("MetadataInstances/node/tableMap", nodeId + "_tmap");
            harness.tm().deleteById("MetadataInstances/tapTables", nodeId + "_ttbl");
        }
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

        // 2. 端到端真 PG 验证：向任务 syncProgress 同时注入旧版 status-only（无 offset 字段）与含显式 null 值的复合断点，
        //    确认真实 PG 任务恢复不抛 NPE、传给连接器的 offset 为 null 触发整表重扫，且目标零丢行
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try {
            EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("legacy_marker");
            String table = pair.table();
            String srcNodeId = "pg-src-" + table;
            String tgtNodeId = TaskDtoBuilder.TARGET_NODE_ID;
            String taskId = harness.newObjectIdHex();

            harness.trackTask(taskId);
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
            cleanup.register(() -> harness.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "legacy_1");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "legacy_2");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "legacy_3");

            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskId, "it-eng013-06-legacy-marker",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6ALifecycleSupport.isolateSourceNodeId(task, srcNodeId);

            String pairKey = "[\"" + srcNodeId + "\",\"" + tgtNodeId + "\"]";
            Map<String, Object> legacyMap = new HashMap<>();
            Map<String, Object> legacyOnlyStatus = new HashMap<>();
            legacyOnlyStatus.put(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS, TableBatchReadStatus.RUNNING.name());
            legacyOnlyStatus.put("batch_read_connector_offset", null);
            legacyMap.put(table, legacyOnlyStatus);
            legacyMap.put("orphan_null_table", null);
            String encodedLegacyBatchOffset = PdkUtil.encodeOffset(legacyMap);
            String legacyProgressJson = OBJECT_MAPPER.writeValueAsString(
                    Map.of("syncStage", "INITIAL_SYNC", "batchOffset", encodedLegacyBatchOffset));
            task.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", Map.of(pairKey, legacyProgressJson))));

            TaskFixture.prepareCustom(harness.runtime(), task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));

            AtomicBoolean observedBatchRead = new AtomicBoolean(false);
            AtomicReference<Object> capturedOffset = new AtomicReference<>("UNSET");
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            AspectObserver<BatchReadFuncAspect> observer = aspect -> {
                if (aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    observedBatchRead.set(true);
                    capturedOffset.set(aspect.getOffsetState());
                }
            };
            aspectManager.registerAspectObserver(BatchReadFuncAspect.class, 1, observer);
            cleanup.register(() -> aspectManager.unregisterAspectObserver(BatchReadFuncAspect.class, observer));

            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

            assertTrue(observedBatchRead.get(), "真实 PG 任务必须进入 BatchReadFuncAspect 执行重扫");
            assertNull(capturedOffset.get(), "含 null offset 的旧版裸标记传给真实 PG 连接器的 offsetState 必须为 null（触发整表重扫）");
            assertEquals(3L, pair.targetJdbc().count(table), "回退整表重扫后 PG 目标必须零丢行（精确 3 行）");
            assertEquals("legacy_1", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            assertEquals("legacy_2", pair.targetJdbc().queryRowByPk(table, "id", 2).get("name"));
            assertEquals("legacy_3", pair.targetJdbc().queryRowByPk(table, "id", 3).get("name"));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @Order(3)
    @DisplayName("ENG-01.3-07 断点编解码仅下钻一层保留嵌套 LinkedHashMap 位点顺序与 ConcurrentHashMap 顶层类型")
    void eng01_3_07_encodeDecodeDescendsOneLevelPreservingLinkedHashMapOrderAndConcurrentTopLevel() throws Exception {
        // 1. 构造多层嵌套有序 LinkedHashMap 复合位点，验证编解码仅下钻一层，
        //    并将同一份编码后的复合位点注入真实 PG 任务的 attrs.syncProgress，
        //    在真实 PG 恢复入口 BatchReadFuncAspect 捕获连接器最终收到的 offset 类型与嵌套键序（消除两段脱钩）
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try {
            EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nested_offset");
            String table = pair.table();
            String srcNodeId = "pg-src-" + table;
            String tgtNodeId = TaskDtoBuilder.TARGET_NODE_ID;
            String taskId = harness.newObjectIdHex();
            String srcJdbcUrl = jdbcUrlOf(pair.sourceSpec());
            String srcUser = String.valueOf(pair.sourceSpec().config.get("user"));
            String srcPwd = String.valueOf(pair.sourceSpec().config.get("password"));
            final String[] capturedSlot = new String[1];

            harness.trackTask(taskId);
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), table));
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), table));
            cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                    pair.sourceJdbc(), harness.tm(), taskId, srcJdbcUrl, srcUser, srcPwd, capturedSlot[0]));
            cleanup.register(() -> harness.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "pg_ord_1");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 2, "pg_ord_2");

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
            BatchOffsetUtil.updateBatchOffset(sp, table, connectorOffset, TableBatchReadStatus.RUNNING.name());

            ObjectSerializable serializer = InstanceFactory.instance(ObjectSerializable.class);
            Object encoded = BatchOffsetUtil.encodeConnectorOffset(sp.getBatchOffsetObj(),
                    obj -> PdkUtil.ENCODE_PREFIX + Base64.getEncoder().encodeToString(serializer.fromObject(obj)));
            assertInstanceOf(Map.class, encoded);
            @SuppressWarnings("unchecked")
            Map<String, Object> encodedTableEntry = (Map<String, Object>) ((Map<?, ?>) encoded).get(table);
            assertNotNull(encodedTableEntry);
            assertInstanceOf(String.class, encodedTableEntry.get("batch_read_connector_offset"));
            assertTrue(((String) encodedTableEntry.get("batch_read_connector_offset")).startsWith(PdkUtil.ENCODE_PREFIX));

            // 同步核对工具层解码恢复出 ConcurrentHashMap 顶层 + 有序嵌套 LinkedHashMap
            Object decoded = BatchOffsetUtil.decodeConnectorOffset(encoded, str -> {
                String raw = str.substring(PdkUtil.ENCODE_PREFIX.length());
                return serializer.toObject(Base64.getDecoder().decode(raw),
                        new ObjectSerializable.ToObjectOptions().classLoader(getClass().getClassLoader()), true);
            });
            Object restoredTop = BatchOffsetUtil.asConcurrentBatchOffset(decoded);
            assertInstanceOf(ConcurrentHashMap.class, restoredTop, "顶层容器经恢复后必须保持 ConcurrentHashMap");

            // 2. 将同一份嵌套 LinkedHashMap 断点经 PdkUtil.encodeOffset 注入真实 PG 全量任务（TYPE_INITIAL_SYNC）的 attrs.syncProgress，
            //    并在真实任务恢复启动时经 BatchReadFuncAspect 捕获连接器入口实际收到的 offsetState（无需伪造 streamOffset）
            String encodedForTask = PdkUtil.encodeOffset(sp.getBatchOffsetObj());
            String pairKey = "[\"" + srcNodeId + "\",\"" + tgtNodeId + "\"]";
            String progressJson = OBJECT_MAPPER.writeValueAsString(
                    Map.of("syncStage", "INITIAL_SYNC", "batchOffset", encodedForTask));

            TaskDto fullResumeTask = TaskDtoBuilder.buildFullSyncTask(
                    taskId, "it-eng013-07-pg-offset-full",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6ALifecycleSupport.isolateSourceNodeId(fullResumeTask, srcNodeId);
            fullResumeTask.setAttrs(new LinkedHashMap<>(Map.of("syncProgress", Map.of(pairKey, progressJson))));

            TaskFixture.prepareCustom(harness.runtime(), fullResumeTask,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(table, Stage6ALifecycleSupport.pgIntPkFields()))));

            AtomicReference<Object> capturedConnectorOffset = new AtomicReference<>();
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            AspectObserver<BatchReadFuncAspect> observer = aspect -> {
                if (aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    capturedConnectorOffset.compareAndSet(null, aspect.getOffsetState());
                }
            };
            aspectManager.registerAspectObserver(BatchReadFuncAspect.class, 1, observer);
            cleanup.register(() -> aspectManager.unregisterAspectObserver(BatchReadFuncAspect.class, observer));

            harness.runtime().submitTask(fullResumeTask);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING, TaskDto.STATUS_COMPLETE);

            // 等待真实 PG 源节点进入 BatchReadFuncAspect 捕获连接器实际收到的恢复位点
            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(150),
                    () -> capturedConnectorOffset.get() != null,
                    "真实 PG 恢复入口必须向连接器下发已解码的嵌套 LinkedHashMap 位点");

            Object actualOffset = capturedConnectorOffset.get();
            assertInstanceOf(LinkedHashMap.class, actualOffset,
                    "真实 PG 恢复入口传给连接器的位点必须保留 LinkedHashMap 原类型，实际=" + actualOffset.getClass());
            @SuppressWarnings("unchecked")
            LinkedHashMap<String, Object> actualOuter = (LinkedHashMap<String, Object>) actualOffset;
            assertEquals(List.of("schema", "compositeKey", "pageNo"), new ArrayList<>(actualOuter.keySet()),
                    "真实 PG 恢复入口外层 LinkedHashMap 键序必须完全保留");
            assertEquals("public", actualOuter.get("schema"));
            assertEquals(7, actualOuter.get("pageNo"));

            Object actualInnerObj = actualOuter.get("compositeKey");
            assertInstanceOf(LinkedHashMap.class, actualInnerObj,
                    "真实 PG 恢复入口内层嵌套 LinkedHashMap 不得被降级为 HashMap");
            @SuppressWarnings("unchecked")
            LinkedHashMap<String, Object> actualInner = (LinkedHashMap<String, Object>) actualInnerObj;
            assertEquals(List.of("z_col", "a_col", "m_col"), new ArrayList<>(actualInner.keySet()),
                    "真实 PG 恢复入口内层 LinkedHashMap 键序必须完全保留");
            assertEquals(100, actualInner.get("z_col"));
            assertEquals("alpha", actualInner.get("a_col"));
            assertEquals(42L, actualInner.get("m_col"));

            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "pg_ord_1"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "pg_ord_2"), Duration.ofSeconds(60));

            // 3. 同一 PG 表再走完整全量+CDC 停机重启断点续跑，验证实时增量无缝恢复与复制槽精确清理
            String cdcTaskId = harness.newObjectIdHex();
            String cdcSrcNodeId = "pg-cdc-src-" + table;
            harness.trackTask(cdcTaskId);
            cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                    pair.sourceJdbc(), harness.tm(), cdcTaskId, srcJdbcUrl, srcUser, srcPwd, capturedSlot[0]));
            cleanup.register(() -> harness.stopIfRunning(cdcTaskId));

            TaskDto cdcTask = TaskDtoBuilder.buildMigrateTask(
                    cdcTaskId, "it-eng013-07-pg-cdc-resume",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            harness.prepareAndStartCdc(pair, cdcTask, Stage6ALifecycleSupport.pgIntPkFields(), cdcSrcNodeId);
            capturedSlot[0] = Stage6ALifecycleSupport.awaitPgSlotForTask(
                    harness.tm(), cdcTaskId, Collections.emptySet(), srcJdbcUrl, srcUser, srcPwd, Duration.ofSeconds(30));

            harness.stopCleanly(cdcTaskId);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 3, "pg_ord_3");
            harness.runtime().resubmitExistingTask(cdcTaskId);
            harness.runtime().awaitTaskStatus(cdcTaskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "pg_ord_3"), Duration.ofSeconds(60));
            harness.stopCleanly(cdcTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static String jdbcUrlOf(TaskFixture.ConnSpec spec) {
        return "jdbc:postgresql://" + spec.config.get("host") + ":" + spec.config.get("port") + "/" + spec.config.get("database");
    }
}
