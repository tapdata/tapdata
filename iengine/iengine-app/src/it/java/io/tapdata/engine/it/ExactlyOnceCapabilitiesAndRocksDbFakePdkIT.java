package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.exactlyonce.write.CheckExactlyOnceWriteEnableResult;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleaner;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleanerEntity;
import io.tapdata.flow.engine.V2.exactlyonce.write.OverflowToRocksDBSet;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.5 OverflowToRocksDBSet 溢写与 enableExactlyOnceWrite 逐道矩阵（Fake-PDK）")
class ExactlyOnceCapabilitiesAndRocksDbFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
        Stage6DEoSupport.registerEoSyntheticPdk(harness.tm());
        Stage6ALifecycleSupport.registerCleanerSyntheticPdk(harness.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-07.5-01 OverflowToRocksDBSet 内存溢写 RocksDB、去重查询、禁止迭代与目录清理闭环")
    void eng07_5_01_overflowToRocksDbSpillDedupNoIteratorAndCleanup() throws Exception {
        String dbName = "it_eo_spill_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String workDir = System.getenv("TAPDATA_WORK_DIR");
        if (StringUtils.isBlank(workDir)) {
            workDir = System.getProperty("user.dir");
        }
        File spillDir = new File(workDir + File.separator + "exactly-once-cache" + File.separator + dbName);
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> FileUtils.deleteDirectory(spillDir));
        Throwable primary = null;
        try {
            assertThrows(IllegalArgumentException.class, () -> new OverflowToRocksDBSet(0, dbName));
            OverflowToRocksDBSet set = new OverflowToRocksDBSet(5L, dbName);
            cleanup.register(set::close);

            assertThrows(NullPointerException.class, () -> set.add(null));
            for (int i = 1; i <= 5; i++) {
                assertTrue(set.add("eo-" + i));
            }
            assertFalse(spillDir.exists(), "未超内存阈值 5 时不应打开 RocksDB 目录");
            assertFalse(set.add("eo-3"));
            assertEquals(5, set.size());
            assertTrue(set.iterator().hasNext(), "未溢写时应允许迭代内存集合");

            for (int i = 6; i <= 20; i++) {
                assertTrue(set.add("eo-" + i));
            }
            assertTrue(spillDir.exists() && spillDir.isDirectory(), "超阈值后必须在 exactly-once-cache/<dbName> 创建 RocksDB 目录");
            assertFalse(set.add("eo-1"), "重复内存键必须返回 false");
            assertFalse(set.add("eo-15"), "重复磁盘键必须返回 false");
            assertEquals(20, set.size());
            for (int i = 1; i <= 20; i++) {
                assertTrue(set.contains("eo-" + i), "缺失键 eo-" + i);
            }
            assertFalse(set.contains("eo-missing"));
            assertFalse(set.contains(12345));

            UnsupportedOperationException iterEx = assertThrows(UnsupportedOperationException.class, set::iterator);
            assertTrue(iterEx.getMessage().contains("rocksdb spill is active"));

            set.clear();
            assertTrue(set.isEmpty());
            assertEquals(0, set.size());
            assertFalse(spillDir.exists(), "clear() 后必须释放句柄并删除 RocksDB 目录");
            assertFalse(set.iterator().hasNext(), "clear() 后应回到可迭代空内存状态");

            for (int i = 1; i <= 7; i++) {
                assertTrue(set.add("eo2-" + i));
            }
            assertTrue(spillDir.exists());
            set.close();
            assertTrue(set.isEmpty());
            assertFalse(spillDir.exists(), "close() 后必须释放句柄并删除 RocksDB 目录");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.5-02 enableExactlyOnceWrite 逐道负例矩阵与 MQ_MODE 启用条件验证")
    void eng07_5_02_enableExactlyOnceWriteNegativeMatrixAndMqMode() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        String srcConnId = harness.newObjectIdHex();
        String noCapSrcConnId = harness.newObjectIdHex();
        String tgtConnId = harness.newObjectIdHex();
        String mqConnId = harness.newObjectIdHex();
        String taskId = harness.newObjectIdHex();
        String assocSql = "eo-matrix-sql-" + taskId.substring(16);
        String assocMq = "eo-matrix-mq-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (Stage6DEoSupport.EoEndpoint srcEp = Stage6DEoSupport.EoEndpoint.create("eo_src");
             Stage6DEoSupport.EoEndpoint tgtEp = Stage6DEoSupport.EoEndpoint.create("eo_tgt");
             Stage6DEoSupport.EoEndpoint mqEp = Stage6DEoSupport.EoEndpoint.create("eo_mq")) {
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assocSql));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(assocMq));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, srcConnId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, noCapSrcConnId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, tgtConnId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, mqConnId));
            cleanup.register(() -> Stage6DEoSupport.setDatabaseTypeCapabilities(
                    harness.tm(), Stage6DEoSupport.EO_PDK_HASH,
                    List.of("source_support_exactly_once", "query_by_advance_filter_function")));

            Stage6DEoSupport.registerEoConnection(harness.tm(), srcConnId, "eo-src",
                    Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH, srcEp.hubKey());
            Stage6DEoSupport.registerEoConnection(harness.tm(), noCapSrcConnId, "eo-src-nocap",
                    Stage6ALifecycleSupport.NOOP_CLEANER_PDK_ID, Stage6ALifecycleSupport.NOOP_CLEANER_PDK_HASH, srcEp.hubKey());
            Stage6DEoSupport.registerEoConnection(harness.tm(), tgtConnId, "eo-tgt",
                    Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH, tgtEp.hubKey());
            Stage6DEoSupport.registerEoConnection(harness.tm(), mqConnId, "eo-mq",
                    Stage6DEoSupport.EO_MQ_PDK_ID, Stage6DEoSupport.EO_MQ_PDK_HASH, mqEp.hubKey());

            TableNode srcNode = Stage6DEoSupport.tableNode("src-node", srcConnId, "orders");
            TableNode tgtNode = Stage6DEoSupport.tableNode("tgt-sql", tgtConnId, "orders");
            TableNode mqTgtNodeForConn = Stage6DEoSupport.tableNode("tgt-mq", mqConnId, "orders_mq");
            ConnectorNode sqlConnector = Stage6DEoSupport.buildEoConnector(
                    operator, taskId, assocSql, Stage6DEoSupport.EO_PDK_ID, Stage6DEoSupport.EO_PDK_HASH,
                    Stage6DEoSupport.EO_JAR_NAME, tgtEp.hubKey(), tgtNode);
            ConnectorNode mqConnector = Stage6DEoSupport.buildEoConnector(
                    operator, taskId, assocMq, Stage6DEoSupport.EO_MQ_PDK_ID, Stage6DEoSupport.EO_MQ_PDK_HASH,
                    Stage6DEoSupport.EO_MQ_JAR_NAME, mqEp.hubKey(), mqTgtNodeForConn);

            // 1. 目标未开启开关
            tgtNode.setIncrementExactlyOnceEnable(false);
            TaskDto task = buildTask(taskId, srcNode, tgtNode);
            HazelcastTargetPdkDataNode node = createTargetNode(task, tgtNode, sqlConnector, operator);
            CheckExactlyOnceWriteEnableResult disabledSwitch = invokeEnable(node);
            assertFalse(disabledSwitch.getEnable());

            // 2. 非 Table/Database 节点类型
            CacheNode nonTableTarget = new CacheNode();
            nonTableTarget.setId("tgt-cache");
            nonTableTarget.setName("tgt-cache");
            TaskDto nonTableTask = buildTask(taskId, srcNode, nonTableTarget);
            HazelcastTargetPdkDataNode nonTableNode = createTargetNode(nonTableTask, nonTableTarget, sqlConnector, operator);
            CheckExactlyOnceWriteEnableResult badType = invokeEnable(nonTableNode);
            assertFalse(badType.getEnable());
            assertTrue(badType.getMessage().contains("not support exactly once write"));

            // 开启开关进入后续 4 道判定
            tgtNode.setIncrementExactlyOnceEnable(true);
            tgtNode.setIncrementExactlyOnceEnableTimeWindowDay(2);

            // 3. 逐项剥离事务 begin / commit / rollback
            ConnectorFunctions sqlFuncs = sqlConnector.getConnectorFunctions();
            Object origBegin = ReflectionTestUtils.getField(sqlFuncs, "transactionBeginFunction");
            Object origCommit = ReflectionTestUtils.getField(sqlFuncs, "transactionCommitFunction");
            Object origRollback = ReflectionTestUtils.getField(sqlFuncs, "transactionRollbackFunction");
            Object origQuery = ReflectionTestUtils.getField(sqlFuncs, "queryByAdvanceFilterFunction");
            assertNotNull(origBegin);
            assertNotNull(origCommit);
            assertNotNull(origRollback);
            assertNotNull(origQuery);

            for (String field : List.of("transactionBeginFunction", "transactionCommitFunction", "transactionRollbackFunction")) {
                Object orig = ReflectionTestUtils.getField(sqlFuncs, field);
                ReflectionTestUtils.setField(sqlFuncs, field, null);
                try {
                    CheckExactlyOnceWriteEnableResult res = invokeEnable(node);
                    assertFalse(res.getEnable(), "缺少 " + field + " 时必须禁用");
                    assertTrue(res.getMessage().contains("begin, commit, rollback"));
                } finally {
                    ReflectionTestUtils.setField(sqlFuncs, field, orig);
                }
            }

            // 4. SQL_MODE 缺 queryByAdvanceFilter 且非 MQ 三件套
            ReflectionTestUtils.setField(sqlFuncs, "queryByAdvanceFilterFunction", null);
            try {
                CheckExactlyOnceWriteEnableResult noQuery = invokeEnable(node);
                assertFalse(noQuery.getEnable());
                assertTrue(noQuery.getMessage().contains("query by advance filter"));
            } finally {
                ReflectionTestUtils.setField(sqlFuncs, "queryByAdvanceFilterFunction", origQuery);
            }

            // 5. 上游非 DB/Table 数据节点（AutoInspectNode 继承 DataParentNode，isDataNode()==true 且非 Table/Database）
            com.tapdata.tm.commons.dag.nodes.AutoInspectNode nonDbSource = new com.tapdata.tm.commons.dag.nodes.AutoInspectNode();
            nonDbSource.setId("src-autoinspect");
            nonDbSource.setName("src-autoinspect");
            TaskDto badSrcTask = buildTask(taskId, nonDbSource, tgtNode);
            HazelcastTargetPdkDataNode badSrcNode = createTargetNode(badSrcTask, tgtNode, sqlConnector, operator);
            CheckExactlyOnceWriteEnableResult badSrc = invokeEnable(badSrcNode);
            assertFalse(badSrc.getEnable());
            assertTrue(badSrc.getMessage().contains("is not a database/table node"));

            // 6. 源端缺 source_support_exactly_once capability（使用独立无能力 pdkHash 避免命中 DatabaseType 缓存）
            TableNode noCapSrcNode = Stage6DEoSupport.tableNode("src-nocap", noCapSrcConnId, "orders");
            TaskDto noCapTask = buildTask(taskId, noCapSrcNode, tgtNode);
            HazelcastTargetPdkDataNode noCapNode = createTargetNode(noCapTask, tgtNode, sqlConnector, operator);
            CheckExactlyOnceWriteEnableResult noCap = invokeEnable(noCapNode);
            assertFalse(noCap.getEnable());
            assertTrue(noCap.getMessage().contains("is not supported exactly once"));
            invokeInit(noCapNode);
            assertTrue(tgtEp.createdTables().isEmpty(), "禁用时绝不能创建 _TAP_EXACTLY_ONCE_CACHE");
            ObsLogger mockLog = (ObsLogger) ReflectionTestUtils.getField(noCapNode, "obsLogger");
            org.mockito.Mockito.verify(mockLog).trace(
                    org.mockito.ArgumentMatchers.contains("exactly once write is disabled, reason:"),
                    org.mockito.ArgumentMatchers.eq(tgtNode.getName()),
                    org.mockito.ArgumentMatchers.contains("is not supported exactly once"));

            // 7. SQL_MODE 正向启用 + 清理注册表恢复（重建 DAG 避免复用被 noCapTask 改写 graph 的 tgtNode）
            TaskDto sqlEnabledTask = buildTask(taskId, srcNode, tgtNode);
            HazelcastTargetPdkDataNode sqlEnabledNode = createTargetNode(sqlEnabledTask, tgtNode, sqlConnector, operator);
            CheckExactlyOnceWriteEnableResult sqlEnabled = invokeEnable(sqlEnabledNode);
            assertTrue(sqlEnabled.getEnable());
            assertEquals(CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.SQL_MODE, sqlEnabled.getMode());
            invokeInit(sqlEnabledNode);
            cleanup.register(() -> unregisterNodeCleaners(sqlEnabledNode));
            assertEquals(List.of("_TAP_EXACTLY_ONCE_CACHE"), tgtEp.createdTables());
            assertEquals(List.of("_TAP_EXACTLY_ONCE_CACHE"), tgtEp.createdIndexes());

            // 8. MQ_MODE 剥离 alterTableTTL / batchRead 负例 + 完整三件套正向启用
            TableNode mqTgtNode = mqTgtNodeForConn;
            mqTgtNode.setIncrementExactlyOnceEnable(true);
            mqTgtNode.setIncrementExactlyOnceEnableTimeWindowDay(3);
            TaskDto mqTask = buildTask(taskId, srcNode, mqTgtNode);
            HazelcastTargetPdkDataNode mqNode = createTargetNode(mqTask, mqTgtNode, mqConnector, operator);
            ConnectorFunctions mqFuncs = mqConnector.getConnectorFunctions();
            for (String field : List.of("alterTableTTLFunction", "batchReadFunction")) {
                Object orig = ReflectionTestUtils.getField(mqFuncs, field);
                ReflectionTestUtils.setField(mqFuncs, field, null);
                try {
                    CheckExactlyOnceWriteEnableResult res = invokeEnable(mqNode);
                    assertFalse(res.getEnable(), "MQ 缺少 " + field + " 时必须禁用");
                    assertTrue(res.getMessage().contains("alter table ttl and batch read"));
                } finally {
                    ReflectionTestUtils.setField(mqFuncs, field, orig);
                }
            }
            CheckExactlyOnceWriteEnableResult mqEnabled = invokeEnable(mqNode);
            assertTrue(mqEnabled.getEnable());
            assertEquals(CheckExactlyOnceWriteEnableResult.ExactlyOnceWriteMode.MQ_MODE, mqEnabled.getMode());
            invokeInit(mqNode);
            String expectedMqTable = "_TAP_EXACTLY_ONCE_CACHE_" + mqTgtNode.getId().replace("-", "");
            assertEquals(List.of(expectedMqTable), mqEp.createdTables());
            assertEquals(1, mqEp.ttlEvents().size());
            assertEquals(expectedMqTable, mqEp.ttlEvents().get(0).get("tableId"));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    private static TaskDto buildTask(String taskId, com.tapdata.tm.commons.dag.Node<?> src, com.tapdata.tm.commons.dag.Node<?> tgt) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eo-matrix");
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        task.setDag(DAG.build(new Dag(List.of(new Edge(src.getId(), tgt.getId())), List.of(src, tgt))));
        return task;
    }

    private static HazelcastTargetPdkDataNode createTargetNode(
            TaskDto task, com.tapdata.tm.commons.dag.Node<?> tgt, ConnectorNode connector, ClientMongoOperator operator) {
        com.tapdata.entity.Connections targetConn = new com.tapdata.entity.Connections();
        targetConn.setId(tgt instanceof com.tapdata.tm.commons.dag.nodes.DataParentNode<?> dpn ? dpn.getConnectionId() : tgt.getId());
        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(tgt)
                .withTargetConn(targetConn)
                .withTapTableMap(TapTableMap.create(tgt.getId()))
                .build();
        HazelcastTargetPdkDataNode node = spy(new HazelcastTargetPdkDataNode(ctx));
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(node, "clientMongoOperator", operator);
        ReflectionTestUtils.setField(node, "running", new AtomicBoolean(true));
        ReflectionTestUtils.setField(node, "writeStrategy", "updateOrInsert");
        ReflectionTestUtils.setField(node, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<String, Boolean>());
        ReflectionTestUtils.setField(node, "exactlyOncePdkMethodInvokerMap", new ConcurrentHashMap<String, PDKMethodInvoker>());
        doReturn(connector).when(node).getConnectorNode();
        return node;
    }

    private static CheckExactlyOnceWriteEnableResult invokeEnable(HazelcastTargetPdkDataNode node) {
        return ReflectionTestUtils.invokeMethod(node, "enableExactlyOnceWrite");
    }

    private static void invokeInit(HazelcastTargetPdkDataNode node) {
        ReflectionTestUtils.invokeMethod(node, "initExactlyOnceWriteIfNeed");
    }

    @SuppressWarnings("unchecked")
    private static void unregisterNodeCleaners(HazelcastTargetPdkDataNode node) {
        List<ExactlyOnceWriteCleanerEntity> entities =
                (List<ExactlyOnceWriteCleanerEntity>) ReflectionTestUtils.getField(node, "exactlyOnceWriteCleanerEntities");
        if (entities != null) {
            ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
            for (ExactlyOnceWriteCleanerEntity e : new ArrayList<>(entities)) {
                cleaner.unregisterCleaner(e);
            }
            entities.clear();
        }
    }
}
