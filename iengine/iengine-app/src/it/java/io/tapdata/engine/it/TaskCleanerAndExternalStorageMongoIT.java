package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.mongodb.MongoException;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.HazelcastUtil;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.process.CustomProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import io.tapdata.construct.constructImpl.BytesIMap;
import io.tapdata.construct.constructImpl.ConstructIMap;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.error.TaskMergeProcessorExCode_16;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.cleaner.CleanService;
import io.tapdata.flow.engine.V2.cleaner.CleanTypeEnum;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastCustomProcessor;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastMergeNode;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.join.HazelcastJoinProcessor;
import io.tapdata.flow.engine.V2.task.OpType;
import io.tapdata.flow.engine.V2.task.cleaner.NodeResetDesc;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerContext;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerService;
import io.tapdata.flow.engine.V2.util.ExternalStorageUtil;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.websocket.handler.DataSyncEventHandler;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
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

/**
 * ENG-01.4 {@link io.tapdata.flow.engine.V2.cleaner.impl.MergeNodeCleaner} 递归清空真实 MongoDB 外存主从合并缓存与关联键变更缓存
 * （含外存不可达抛 {@code 16058}）、{@link io.tapdata.flow.engine.V2.task.cleaner.TaskResetCleaner} 清理
 * Join / Cache / CustomProcessor 外存与状态，以及 Engine 端重置上报契约与重启联动（MongoDB 副本集真库外存）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#114} MongoDB 引擎外存用例：
 * {@code ENG-01.4-05}、{@code ENG-01.4-06}（及 {@code ENG-01.4-07} Engine 侧 {@code TaskCleanerReporterImplV1} 重置上报契约与重启联动；
 * TM 侧 {@code TaskResetLogServiceImpl} 消费同一契约并执行 {@code TaskServiceImpl#resetUpdate} 与 {@code TaskResetSchedule}
 * 见 {@code TaskResetScheduleAndTimestampResetMongoIT}）。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.4 Merge/Join/Cache/Custom 外存清理与 16058 错误码（MongoDB 真库外存）")
class TaskCleanerAndExternalStorageMongoIT {

    private static final String DEFAULT_EXT_STORAGE_ID = "507f1f77bcf86cd799439011";
    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithMongoExternalStorageWithGate();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-01.4-05 MergeNodeCleaner 递归清空 Mongo 外存主从合并与关联键变更缓存，外存不可达抛 16058")
    void eng01_4_05_mergeNodeCleanerRecursivelyClearsMongoExternalCachesAndThrows16058WhenUnreachable() throws Exception {
        HazelcastInstance hz = HazelcastUtil.getInstance();
        assertNotNull(hz);
        DirectDbVerifiers.DirectMongoVerifier extMongo = harness.externalStorageMongo();
        assertNotNull(extMongo);

        // 1. 构造含 2 个 MergeTableNode 的 DAG：merge1 含父子两层（parent -> child），merge2 含独立表
        String taskId = harness.newObjectIdHex();
        String suffix = taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanupA = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primaryA = null;
        try {
            cleanupA.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId));

            MergeTableProperties childProp = new MergeTableProperties();
            childProp.setId("child-" + suffix);
            childProp.setTableName("order_items_" + suffix);
            childProp.setMergeType(MergeTableProperties.MergeType.updateIntoArray);

            MergeTableProperties parentProp = new MergeTableProperties();
            parentProp.setId("parent-" + suffix);
            parentProp.setTableName("orders_" + suffix);
            parentProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
            parentProp.setChildren(List.of(childProp));

            MergeTableNode mergeNode1 = new MergeTableNode();
            mergeNode1.setId("merge-n1-" + suffix);
            mergeNode1.setName("merge_node_1");
            mergeNode1.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
            mergeNode1.setMergeProperties(List.of(parentProp));

            MergeTableProperties merge2Prop = new MergeTableProperties();
            merge2Prop.setId("solo-" + suffix);
            merge2Prop.setTableName("customers_" + suffix);
            merge2Prop.setMergeType(MergeTableProperties.MergeType.updateOrInsert);

            MergeTableNode mergeNode2 = new MergeTableNode();
            mergeNode2.setId("merge-n2-" + suffix);
            mergeNode2.setName("merge_node_2");
            mergeNode2.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
            mergeNode2.setMergeProperties(List.of(merge2Prop));

            TaskDto task = new TaskDto();
            task.setId(new ObjectId(taskId));
            task.setName("it-eng014-05-merge-clean");
            task.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(mergeNode1, mergeNode2))));
            Map<String, Object> doc = harness.runtime().toMap(task);
            doc.put("_id", taskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);

            ExternalStorageDto extStorage = ExternalStorageUtil.getExternalStorage(mergeNode1);
            assertNotNull(extStorage);

            // 预置并逐个登记外存集合回收
            String parentCacheColl = putMergeSentinel(hz, extStorage, parentProp);
            cleanupA.register(() -> extMongo.dropCollection(extColl(parentCacheColl)));
            String childCacheColl = putMergeSentinel(hz, extStorage, childProp);
            cleanupA.register(() -> extMongo.dropCollection(extColl(childCacheColl)));
            String soloCacheColl = putMergeSentinel(hz, extStorage, merge2Prop);
            cleanupA.register(() -> extMongo.dropCollection(extColl(soloCacheColl)));
            String parentUjkvColl = putUpdateJoinKeySentinel(hz, extStorage, parentProp);
            cleanupA.register(() -> extMongo.dropCollection(extColl(parentUjkvColl)));
            String childUjkvColl = putUpdateJoinKeySentinel(hz, extStorage, childProp);
            cleanupA.register(() -> extMongo.dropCollection(extColl(childUjkvColl)));
            String soloUjkvColl = putUpdateJoinKeySentinel(hz, extStorage, merge2Prop);
            cleanupA.register(() -> extMongo.dropCollection(extColl(soloUjkvColl)));

            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> extMongo.count(extColl(parentCacheColl)) > 0
                            && extMongo.count(extColl(childCacheColl)) > 0
                            && extMongo.count(extColl(parentUjkvColl)) > 0
                            && extMongo.count(extColl(childUjkvColl)) > 0
                            && extMongo.count(extColl(soloCacheColl)) > 0,
                    "预置父/子/独立层 mergeCache 与 updateJoinKeyCache 哨兵应经 WriteBehind 落入真实 MongoDB 外存");

            CleanService cleanService = new CleanService();

            // A. 指定单 nodeId（mergeNode1）：仅清空 mergeNode1 父子两层合并缓存与关联键缓存，不影响 mergeNode2
            Map<String, Object> singleResult = cleanService.cleanTaskNode(
                    taskId, mergeNode1.getId(), CleanTypeEnum.MERGE_NODE_EXTERNAL_STORAGE.name());
            assertEquals(1, singleResult.get("result"), "指定单 nodeId 清理应成功，实际=" + singleResult);

            assertEquals(0L, extMongo.count(extColl(parentCacheColl)), "父层 mergeCache 必须清空零残留");
            assertEquals(0L, extMongo.count(extColl(childCacheColl)), "子层 mergeCache 必须递归清空零残留");
            assertEquals(0L, extMongo.count(extColl(parentUjkvColl)), "父层 updateJoinKeyCache 必须清空零残留");
            assertEquals(0L, extMongo.count(extColl(childUjkvColl)), "子层 updateJoinKeyCache 必须递归清空零残留");
            assertTrue(extMongo.count(extColl(soloCacheColl)) > 0, "未指定的 mergeNode2 缓存必须完好保留");

            // B. nodeId 为空：全 DAG 清理剩余 mergeNode2 缓存
            Map<String, Object> allResult = cleanService.cleanTaskNode(
                    taskId, "", CleanTypeEnum.MERGE_NODE_EXTERNAL_STORAGE.name());
            assertEquals(1, allResult.get("result"), "全 DAG 清理应成功，实际=" + allResult);
            assertEquals(0L, extMongo.count(extColl(soloCacheColl)), "nodeId 为空时 mergeNode2 缓存必须清空零残留");
            assertEquals(0L, extMongo.count(extColl(soloUjkvColl)), "nodeId 为空时 mergeNode2 updateJoinKeyCache 必须清空零残留");
        } catch (Throwable t) {
            primaryA = t;
            throw t;
        } finally {
            cleanupA.closeAll(primaryA);
        }

        // C1. 外存初始化不可达 → 精确抛 TapCodeException(16062)
        int closedPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        String deadStorageId = harness.newObjectIdHex();
        String deadTaskId = harness.newObjectIdHex();
        Stage6ALifecycleSupport.CleanupScope cleanupC1 = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primaryC1 = null;
        try {
            cleanupC1.register(() -> harness.tm().deleteById("ExternalStorage", deadStorageId));
            cleanupC1.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, deadTaskId));

            String deadUri = "mongodb://127.0.0.1:" + closedPort
                    + "/dead_ext_db?serverSelectionTimeoutMS=500&connectTimeoutMS=500";
            Map<String, Object> deadStorageDoc = new LinkedHashMap<>();
            deadStorageDoc.put("_id", deadStorageId);
            deadStorageDoc.put("id", deadStorageId);
            deadStorageDoc.put("name", "dead-ext-storage");
            deadStorageDoc.put("type", "mongodb");
            deadStorageDoc.put("defaultStorage", false);
            deadStorageDoc.put("uri", deadUri);
            harness.tm().upsert("ExternalStorage", deadStorageDoc);

            MergeTableProperties deadProp = new MergeTableProperties();
            deadProp.setId("dead-" + deadTaskId.substring(16));
            deadProp.setTableName("dead_tbl");
            MergeTableNode deadNode = new MergeTableNode();
            deadNode.setId("merge-dead-" + deadTaskId.substring(16));
            deadNode.setName("merge_dead");
            deadNode.setExternalStorageId(deadStorageId);
            deadNode.setMergeProperties(List.of(deadProp));

            TaskDto deadTask = new TaskDto();
            deadTask.setId(new ObjectId(deadTaskId));
            deadTask.setName("it-eng014-05-dead-ext");
            deadTask.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(deadNode))));
            Map<String, Object> deadTaskDoc = harness.runtime().toMap(deadTask);
            deadTaskDoc.put("_id", deadTaskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, deadTaskDoc);

            CleanService cleanService = new CleanService();
            TapCodeException initFailEx = assertThrows(TapCodeException.class,
                    () -> cleanService.cleanTaskNode(deadTaskId, deadNode.getId(),
                            CleanTypeEnum.MERGE_NODE_EXTERNAL_STORAGE.name()),
                    "外存初始化不可达时绝不能静默返回 CleanResult.success()");
            assertEquals(TaskMergeProcessorExCode_16.INIT_CACHE_FAILED, initFailEx.getCode(),
                    "外存建连阶段不可达应抛出精确错误码 16062，实际=" + initFailEx.getCode());
        } catch (Throwable t) {
            primaryC1 = t;
            throw t;
        } finally {
            cleanupC1.closeAll(primaryC1);
        }

        // C2. 已建外存缓存但清理阶段外存断开（经 CuttableLink 切断真 MongoDB 连接）→ 精确区分异常类型与真实栈帧，锁住 6A-05
        String cutStorageId = harness.newObjectIdHex();
        String cutTaskId = harness.newObjectIdHex();
        TaskFixture.ConnSpec rawExtConn = TaskFixture.ConnSpec.mongodbUri(
                harness.newObjectIdHex(), harness.externalStorageUri(), harness.externalStorageDatabaseName());
        String directHost = String.valueOf(rawExtConn.config.get("host"));
        int directPort = ((Number) rawExtConn.config.get("port")).intValue();
        String directDb = harness.externalStorageDatabaseName();
        TaskFixture.ConnSpec directExtConn = TaskFixture.ConnSpec.mongodbUri(
                harness.newObjectIdHex(),
                "mongodb://" + directHost + ":" + directPort + "/" + directDb
                        + "?directConnection=true&serverSelectionTimeoutMS=1000&connectTimeoutMS=1000&socketTimeoutMS=1000",
                directDb);

        Stage6ALifecycleSupport.CleanupScope cleanupC2 = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primaryC2 = null;
        try (CuttableLink extLink = CuttableLink.wrap(directExtConn)) {
            cleanupC2.register(() -> harness.tm().deleteById("ExternalStorage", cutStorageId));
            cleanupC2.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, cutTaskId));

            String proxiedUri = String.valueOf(extLink.proxiedSpec().config.get("uri"));
            Map<String, Object> cutStorageDoc = new LinkedHashMap<>();
            cutStorageDoc.put("_id", cutStorageId);
            cutStorageDoc.put("id", cutStorageId);
            cutStorageDoc.put("name", "cuttable-ext-storage");
            cutStorageDoc.put("type", "mongodb");
            cutStorageDoc.put("defaultStorage", false);
            cutStorageDoc.put("uri", proxiedUri);
            harness.tm().upsert("ExternalStorage", cutStorageDoc);

            MergeTableProperties cutProp = new MergeTableProperties();
            cutProp.setId("cut-" + cutTaskId.substring(16));
            cutProp.setTableName("cut_tbl");
            MergeTableNode cutNode = new MergeTableNode();
            cutNode.setId("merge-cut-" + cutTaskId.substring(16));
            cutNode.setName("merge_cut");
            cutNode.setExternalStorageId(cutStorageId);
            cutNode.setMergeProperties(List.of(cutProp));

            TaskDto cutTask = new TaskDto();
            cutTask.setId(new ObjectId(cutTaskId));
            cutTask.setName("it-eng014-05-cut-ext");
            cutTask.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(cutNode))));
            Map<String, Object> cutTaskDoc = harness.runtime().toMap(cutTask);
            cutTaskDoc.put("_id", cutTaskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, cutTaskDoc);

            ExternalStorageDto cutExtDto = ExternalStorageUtil.getExternalStorage(cutNode);
            String cutColl = putMergeSentinel(hz, cutExtDto, cutProp);
            cleanupC2.register(() -> extMongo.dropCollection(extColl(cutColl)));

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(200),
                    () -> extMongo.count(extColl(cutColl)) > 0,
                    "代理 Mongo 外存缓存应先成功写入哨兵");

            // 切断外存 TCP 连接并触发 MergeNodeCleaner 清理
            extLink.cut();
            CleanService cleanService = new CleanService();
            Exception observed = assertThrows(Exception.class,
                    () -> cleanService.cleanTaskNode(cutTaskId, cutNode.getId(),
                            CleanTypeEnum.MERGE_NODE_EXTERNAL_STORAGE.name()),
                    "清理期间外存断开绝不能静默返回 CleanResult.success()");

            // 精确校验异常类型与实际调用栈帧：排除 NPE 或无关异常误匹配；
            // 仅接纳两种确定状态：
            //   (a) 正确修复态：TapCodeException(16058 CLEAR_AND_DESTROY_CACHE_FAILED)；
            //   (b) 已知缺陷旧签名：裸 MongoException 从 HazelcastMergeNode.checkBuildConstructIMap(isEmpty L943)
            //       或 HazelcastMergeNode.clearAndDestroyCacheErrorMessage(exists L2125) 逸出覆盖了 16058 包装。
            boolean isFixed16058 = observed instanceof TapCodeException tce
                    && TaskMergeProcessorExCode_16.CLEAR_AND_DESTROY_CACHE_FAILED.equals(tce.getCode());
            boolean hitErrorMessageExistsFrame = hasStackFrame(observed, HazelcastMergeNode.class.getName(), "clearAndDestroyCacheErrorMessage");
            boolean hitCheckBuildIsEmptyFrame = hasStackFrame(observed, HazelcastMergeNode.class.getName(), "checkBuildConstructIMap");
            boolean isExactMongoEscapeDefect = hasCauseOfType(observed, MongoException.class)
                    && (hitErrorMessageExistsFrame || hitCheckBuildIsEmptyFrame);
            assertTrue(isFixed16058 || isExactMongoEscapeDefect,
                    "外存断开异常既非 16058 也非预期 MongoException 逸出栈帧（checkBuildConstructIMap/clearAndDestroyCacheErrorMessage），实际="
                            + observed.getClass().getName() + ": " + observed.getMessage()
                            + ", frames=" + Arrays.toString(observed.getStackTrace()));

            String defectPhase = hitErrorMessageExistsFrame
                    ? "clearAndDestroyCacheErrorMessage(L2125 cache.exists)"
                    : "checkBuildConstructIMap(L943 constructIMapV2.isEmpty)";
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#114/ENG-DEF-TBD-6A-05",
                    "HazelcastMergeNode 清理外存断开时在 " + defectPhase
                            + " 再次访问已断 Mongo 外存，裸抛 MongoException 未包装为 TapCodeException(16058)",
                    "must wrap as TapCodeException(16058)",
                    () -> assertTrue(isFixed16058,
                            "must wrap as TapCodeException(16058), escapedAt=" + defectPhase
                                    + ", actual=" + observed.getClass().getName() + ": " + observed.getMessage()));
        } catch (Throwable t) {
            primaryC2 = t;
            throw t;
        } finally {
            cleanupC2.closeAll(primaryC2);
        }
    }

    @Test
    @DisplayName("ENG-01.4-06 TaskResetCleaner 清理 Join/Cache/CustomProcessor 节点外存缓存与精确重置日志序列")
    void eng01_4_06_taskResetCleanerClearsJoinCacheAndCustomNodeExternalStorages() throws Exception {
        HazelcastInstance hz = HazelcastUtil.getInstance();
        DirectDbVerifiers.DirectMongoVerifier extMongo = harness.externalStorageMongo();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        String taskId = harness.newObjectIdHex();
        String suffix = taskId.substring(16);
        String leftNodeId = "left-src-" + suffix;
        String rightNodeId = "right-src-" + suffix;

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try {
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId));

            JoinProcessorNode joinNode = new JoinProcessorNode();
            joinNode.setId("join-n-" + suffix);
            joinNode.setName("join_orders");
            joinNode.setLeftNodeId(leftNodeId);
            joinNode.setRightNodeId(rightNodeId);
            joinNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);

            String cacheName = "it_share_cache_" + suffix;
            CacheNode cacheNode = new CacheNode();
            cacheNode.setId("cache-n-" + suffix);
            cacheNode.setName("shared_cache");
            cacheNode.setCacheName(cacheName);
            cacheNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);

            CustomProcessorNode customNode = new CustomProcessorNode();
            customNode.setId("custom-n-" + suffix);
            customNode.setName("custom_proc");

            TaskDto task = new TaskDto();
            task.setId(new ObjectId(taskId));
            task.setName("it-eng014-06-join-cache-custom");
            DAG builtDag = DAG.build(new Dag(Collections.emptyList(), List.of(joinNode, cacheNode, customNode)));
            builtDag.setTaskId(new ObjectId(taskId));
            task.setDag(builtDag);
            Map<String, Object> doc = harness.runtime().toMap(task);
            doc.put("_id", taskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);

            ExternalStorageDto extStorage = ExternalStorageUtil.getExternalStorage(joinNode);
            assertNotNull(extStorage);

            // 1. 预置 JoinProcessorNode 的 leftJoinCache / rightCache 至真实 MongoDB 外存并立即登记回收
            String leftCacheName = leftNodeId + "-leftJoinCache";
            String rightCacheName = rightNodeId + "-rightCache";
            String joinRefId = HazelcastJoinProcessor.class.getSimpleName() + "-" + taskId + "-" + joinNode.getId();
            BytesIMap<Map<String, Map<String, Object>>> leftMap = new BytesIMap<>(hz, joinRefId, leftCacheName, extStorage);
            cleanup.register(() -> extMongo.dropCollection(extColl(leftCacheName)));
            BytesIMap<Map<String, Map<String, Object>>> rightMap = new BytesIMap<>(hz, joinRefId, rightCacheName, extStorage);
            cleanup.register(() -> extMongo.dropCollection(extColl(rightCacheName)));
            leftMap.insert("k_left", Map.of("pk1", Map.of("id", 1, "side", "L")));
            rightMap.insert("k_right", Map.of("pk2", Map.of("id", 2, "side", "R")));

            // 2. 预置 CacheNode 共享缓存 ConstructIMap 至真实 MongoDB 外存并立即登记回收
            String fullCacheMapName = com.tapdata.cache.CacheUtil.CACHE_NAME_PREFIX + cacheName;
            String cacheRefId = String.format("HazelcastTargetPdkCacheNode-%s-%S", taskId, cacheNode.getId());
            ConstructIMap<Document> shareCacheMap = new ConstructIMap<>(hz, cacheRefId, fullCacheMapName, extStorage);
            cleanup.register(() -> extMongo.dropCollection(extColl(fullCacheMapName)));
            shareCacheMap.insert("c_key_1", new Document("id", 101).append("v", "cached"));

            // 3. 核验 HazelcastCustomProcessor 真实 StateMap 实例生命周期：
            //    注意：原 Issue #114 假设 CustomProcessor StateMap 持久化于 Hazelcast，
            //    但当前生产源码 HazelcastCustomProcessor.java:L131-L145,L367-L379 将 hazelcastInstance 注释掉，
            //    每次 getStateMap() 返回独立内存 ConcurrentHashMap（clearStateMap 不会跨实例持久化共享）；
            //    此处真实调用 getStateMap 写入、验证读写与 clear() 生命周期，并由 TaskResetCleaner 走通 clearStateMap。
            KVMap<Object> customState = ReflectionTestUtils.invokeMethod(
                    HazelcastCustomProcessor.class, "getStateMap", hz, customNode.getId());
            assertNotNull(customState, "HazelcastCustomProcessor#getStateMap 必须返回有效 StateMap 实例");
            customState.put("custom_k1", "custom_val_1");
            assertEquals("custom_val_1", customState.get("custom_k1"), "CustomProcessor 内存 StateMap 写入后应可读");
            customState.clear();
            assertNull(customState.get("custom_k1"), "CustomProcessor 内存 StateMap clear() 后键值必须清空");

            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(200),
                    () -> extMongo.count(extColl(leftCacheName)) > 0
                            && extMongo.count(extColl(rightCacheName)) > 0
                            && extMongo.count(extColl(fullCacheMapName)) > 0,
                    "leftJoinCache/rightCache/CacheNode 哨兵应经 WriteBehind 落入真实 MongoDB 外存");

            // 执行 TaskResetCleaner
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.RESET.getOp());

            // 旁路直查真实 MongoDB 外存确认三类持久化缓存全部清空销毁零残留
            assertEquals(0L, extMongo.count(extColl(leftCacheName)), "leftJoinCache 必须被清空销毁零残留");
            assertEquals(0L, extMongo.count(extColl(rightCacheName)), "rightCache 必须被清空销毁零残留");
            assertEquals(0L, extMongo.count(extColl(fullCacheMapName)), "CacheNode 共享缓存必须被清空销毁零残留");

            // 断言 TaskResetLogs 精确包含 task_reset_join_node、task_reset_merge_node(CacheNode)、task_reset_custom_node 与 TASK_SUCCEED
            List<Map<String, Object>> logs = harness.tm().find(ConnectorConstant.TASK_RESET_LOGS_COLLECTION).stream()
                    .filter(l -> taskId.equals(String.valueOf(l.get("taskId"))))
                    .toList();
            assertEquals(5, logs.size(), "TaskResetLogs 应含 START + 3 节点 + TASK_SUCCEED 共 5 条，实际=" + logs);
            assertEquals(TaskResetEventDto.ResetStatusEnum.START.name(), logs.get(0).get("status"));
            assertEquals(NodeResetDesc.task_reset_join_node.name(), logs.get(1).get("describe"));
            assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), logs.get(1).get("status"));
            assertEquals(NodeResetDesc.task_reset_merge_node.name(), logs.get(2).get("describe"));
            assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), logs.get(2).get("status"));
            assertEquals(NodeResetDesc.task_reset_custom_node.name(), logs.get(3).get("describe"));
            assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), logs.get(3).get("status"));
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(), logs.get(4).get("status"));
            assertEquals(3, ((Number) logs.get(4).get("succeedEvent")).intValue());
            assertEquals(0, ((Number) logs.get(4).get("failedEvent")).intValue());
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.4-07(Engine侧联动) 真 MongoDB 任务经 DataSyncEventHandler reset 上报 TaskResetLogs 契约并重启刷新时间戳")
    void eng01_4_07_engineResetViaDataSyncEventHandlerReportsTaskSucceedForTmResetUpdate() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("reset_ts_engine");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "before_reset"));

        String taskId = harness.newObjectIdHex();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                taskId, "it-eng014-07-engine-reset",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        harness.trackTask(taskId);
        try {
            harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));
            harness.stopCleanly(taskId);

            // 预置旧时间戳字段模拟停机前持久化现场，验证 reset 上报的完整契约及清零重启后不残留旧时间戳
            long staleTimestamp = 1_600_000_000_000L;
            Map<String, Object> preResetDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(preResetDoc);
            preResetDoc.put("nodeCurrentEventTimestamp", Map.of(TaskDtoBuilder.SOURCE_NODE_ID, staleTimestamp));
            preResetDoc.put("snapshotDoneAt", staleTimestamp);
            preResetDoc.put("currentEventTimestamp", staleTimestamp);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, preResetDoc);

            // 通过真实 DataSyncEventHandler 投递 opType=reset，触发 TaskResetCleaner + TaskCleanerReporterImplV1#addEvent
            DataSyncEventHandler handler = new DataSyncEventHandler();
            handler.initialize(harness.runtime().getBean(ClientMongoOperator.class));
            Map<String, Object> resetEvent = new HashMap<>();
            resetEvent.put("taskId", taskId);
            resetEvent.put("opType", OpType.RESET.getOp());
            Object res = handler.handle(resetEvent);
            assertNotNull(res);

            // 严格核对 Engine 经 TaskCleanerReporterImplV1#addEvent 实际 POST 的 TaskResetLogs 契约字段
            // （与 TM 侧 TaskResetScheduleAndTimestampResetMongoIT#eng01_4_07 消费同一契约结构）
            List<Map<String, Object>> logs = harness.tm().find(ConnectorConstant.TASK_RESET_LOGS_COLLECTION).stream()
                    .filter(l -> taskId.equals(String.valueOf(l.get("taskId"))))
                    .toList();
            assertTrue(logs.size() >= 2, "TaskResetLogs 至少应含 START 与 TASK_SUCCEED，实际=" + logs);
            Map<String, Object> startEvent = logs.get(0);
            assertEquals(taskId, startEvent.get("taskId"));
            assertEquals(TaskResetEventDto.ResetStatusEnum.START.name(), startEvent.get("status"));
            assertEquals(NodeResetDesc.task_reset_start.name(), startEvent.get("describe"));
            assertEquals("INFO", String.valueOf(startEvent.get("level")));

            Map<String, Object> endEvent = logs.get(logs.size() - 1);
            assertEquals(taskId, endEvent.get("taskId"), "终态事件必须携带 taskId");
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(), endEvent.get("status"),
                    "真实 MongoDB 任务重置清理必须上报 TASK_SUCCEED");
            assertEquals(NodeResetDesc.task_reset_end.name(), endEvent.get("describe"),
                    "终态事件 describe 必须为 task_reset_end");
            assertEquals("INFO", String.valueOf(endEvent.get("level")), "终态事件 level 必须为 INFO");
            assertTrue(((Number) endEvent.get("totalEvent")).intValue() >= 2, "终态事件必须含有效 totalEvent");
            assertEquals(((Number) endEvent.get("totalEvent")).intValue(),
                    ((Number) endEvent.get("succeedEvent")).intValue(), "成功重置 succeedEvent 必须等于 totalEvent");
            assertEquals(0, ((Number) endEvent.get("failedEvent")).intValue(), "成功重置 failedEvent 必须为 0");
            assertNotNull(endEvent.get("elapsedTime"), "终态事件必须携带 elapsedTime");

            // 模拟 TM 收到上述 TASK_SUCCEED 后执行 resetUpdate() $unset 全部历史进度与时间戳字段，随后重启任务验证旧时间戳不会恢复
            Map<String, Object> clearedDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(clearedDoc);
            clearedDoc.remove("nodeCurrentEventTimestamp");
            clearedDoc.remove("snapshotDoneAt");
            clearedDoc.remove("currentEventTimestamp");
            clearedDoc.remove("syncProgress");
            if (clearedDoc.get("attrs") instanceof Map<?, ?> attrs) {
                @SuppressWarnings("unchecked")
                Map<String, Object> mutableAttrs = new LinkedHashMap<>((Map<String, Object>) attrs);
                mutableAttrs.remove("syncProgress");
                mutableAttrs.remove("milestone");
                mutableAttrs.remove("nodeMilestones");
                clearedDoc.put("attrs", mutableAttrs);
            }
            clearedDoc.put("status", TaskDto.STATUS_WAIT_RUN);
            harness.tm().upsert(EngineRuntime.TASK_COLLECTION, clearedDoc);

            pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "after_reset_restart"));
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));

            Map<String, Object> restartedDoc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertNotNull(restartedDoc);
            Object currentNodeTs = restartedDoc.get("nodeCurrentEventTimestamp");
            if (currentNodeTs instanceof Map<?, ?> map && map.get(TaskDtoBuilder.SOURCE_NODE_ID) instanceof Number n) {
                assertTrue(n.longValue() > staleTimestamp,
                        "重置后重启不得恢复旧 nodeCurrentEventTimestamp=" + staleTimestamp + "，实际=" + n);
            }
            Object currentSnapDone = restartedDoc.get("snapshotDoneAt");
            if (currentSnapDone instanceof Number n) {
                assertTrue(n.longValue() > staleTimestamp, "重置后重启不得恢复旧 snapshotDoneAt");
            }
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    private static boolean hasStackFrame(Throwable t, String className, String methodName) {
        Throwable cur = t;
        int depth = 0;
        while (cur != null && depth++ < 16) {
            for (StackTraceElement el : cur.getStackTrace()) {
                if (className.equals(el.getClassName()) && methodName.equals(el.getMethodName())) {
                    return true;
                }
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static boolean hasCauseOfType(Throwable t, Class<? extends Throwable> type) {
        Throwable cur = t;
        int depth = 0;
        while (cur != null && depth++ < 16) {
            if (type.isInstance(cur)) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static String extColl(String mapName) {
        return "ExternalStorage_" + mapName;
    }

    private static String putMergeSentinel(
            HazelcastInstance hz, ExternalStorageDto extStorage, MergeTableProperties prop) throws Exception {
        String rawName = ReflectionTestUtils.invokeMethod(
                HazelcastMergeNode.class, "getMergeCacheName", prop.getId(), prop.getTableName());
        assertNotNull(rawName);
        String hashedName = String.valueOf(rawName.hashCode());
        ConstructIMap<Document> map = new ConstructIMap<>(
                hz, HazelcastMergeNode.class.getSimpleName(), hashedName, extStorage);
        map.insert("sign", new Document("original_name", rawName));
        map.insert("k_sentinel", new Document("id", prop.getId()).append("table", prop.getTableName()));
        return hashedName;
    }

    private static String putUpdateJoinKeySentinel(
            HazelcastInstance hz, ExternalStorageDto extStorage, MergeTableProperties prop) throws Exception {
        String rawName = ReflectionTestUtils.invokeMethod(
                HazelcastMergeNode.class, "getCheckUpdateJoinKeyValueCacheName", prop.getId());
        assertNotNull(rawName);
        String hashedName = String.valueOf(rawName.hashCode());
        ConstructIMap<Document> map = new ConstructIMap<>(
                hz, HazelcastMergeNode.class.getSimpleName() + "_" + HazelcastMergeNode.UPDATE_JOIN_KEY_VALUE_CACHE_TABLE_SUFFIX,
                hashedName, extStorage);
        map.insert("sign", new Document("original_name", rawName));
        map.insert("jk_sentinel", new Document("id", prop.getId()));
        return hashedName;
    }
}
