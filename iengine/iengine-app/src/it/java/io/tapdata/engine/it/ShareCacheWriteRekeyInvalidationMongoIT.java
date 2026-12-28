package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.tapdata.cache.AbstractCacheService;
import com.tapdata.cache.CacheInvalidationService;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.ICacheStore;
import com.tapdata.cache.external.ExternalStorageCacheService;
import com.tapdata.constant.HazelcastUtil;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.error.ShareCacheExCode_20;
import io.tapdata.error.TapEventException;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkCacheNode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.flow.engine.V2.util.TapCodecUtil;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.Document;
import org.bson.types.Decimal128;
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

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-12.4 共享缓存写入、投影、改键冷读重建（{@code TAP-13457}）、失效通知与销毁围栏（{@code TAP-12961}）（MongoDB 副本集外存端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#199} 全部 14 条原子用例：
 * {@code ENG-10-10}、{@code ENG-10-11}、{@code ENG-12.4-01} ~ {@code ENG-12.4-12}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("ENG-12.4 共享缓存全量+CDC写入、改键冷读重建、失效通知与销毁围栏（MongoDB 外存）")
class ShareCacheWriteRekeyInvalidationMongoIT {

    private static final String DEFAULT_EXT_STORAGE_ID = "507f1f77bcf86cd799439011";
    private static final String DOCUMENT_IMAP_KEY = DocumentIMap.class.getName().replaceAll("\\.", "-");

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
    @Order(1)
    @DisplayName("ENG-10-10 共享缓存编辑后所选字段投影 & 源行更新后 CacheService.getCache 读取新鲜值")
    void eng10_10_shareCacheProjectionFidelityAndFreshValueAfterSourceUpdate() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_proj");
        String table = src.table();
        String cacheName = "sc_proj_" + shortId();

        src.sourceMongo().collection(table).insertOne(new Document("_id", "u1")
                .append("code", "C100")
                .append("name", "alice_v1")
                .append("secret_col", "must_not_leak"));

        TaskDto task = buildShareCacheTask(src.sourceSpec().id, table, cacheName, "code",
                List.of("_id", "code", "name"), null);
        TaskFixture.prepareCustom(harness.runtime(), task, List.of(src.sourceSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, mongoCacheSourceFields()))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            ExternalStorageCacheService cacheService = currentCacheService();
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                try {
                    Map<String, Object> hit = cacheService.getCache(cacheName, false, "C100");
                    return hit != null && "alice_v1".equals(hit.get("name"));
                } catch (Throwable ignored) {
                    return false;
                }
            }, "共享缓存应完成全量写入并可读取 C100=alice_v1");

            Map<String, Object> initial = cacheService.getCache(cacheName, false, "C100");
            assertNotNull(initial);
            assertEquals("u1", initial.get("_id"));
            assertEquals("C100", initial.get("code"));
            assertEquals("alice_v1", initial.get("name"));
            assertFalse(initial.containsKey("secret_col"),
                    "共享缓存必须严格执行投影，绝不泄露未选列 secret_col，实际=" + initial);

            // 源行更新后，共享缓存经 CDC 实时刷新并读取到新鲜值
            src.sourceMongo().collection(table).updateOne(
                    new Document("_id", "u1"),
                    new Document("$set", new Document("name", "alice_v2").append("secret_col", "still_hidden")));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                try {
                    Map<String, Object> refreshed = cacheService.getCache(cacheName, false, "C100");
                    return refreshed != null && "alice_v2".equals(refreshed.get("name"));
                } catch (Throwable ignored) {
                    return false;
                }
            }, "源库更新后 CacheService.getCache 必须返回最新值 alice_v2");

            Map<String, Object> latest = cacheService.getCache(cacheName, false, "C100");
            assertEquals("alice_v2", latest.get("name"));
            assertFalse(latest.containsKey("secret_col"), "CDC 更新后仍严禁泄露未选列 secret_col");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @Order(2)
    @DisplayName("ENG-12.4-01 HazelcastTargetPdkCacheNode 非 CacheNode 拦截与缺 cacheKeys 抛 20001")
    void eng12_4_01_nonCacheNodeRejectedAndMissingCacheKeysThrow20001() {
        // 1. 构造传入非 CacheNode（TableNode）必须抛 IllegalArgumentException("node must be CacheNode")
        DataProcessorContext nonCacheCtx = mock(DataProcessorContext.class);
        TaskDto dummyTask = stubMemCacheTaskDto("non-cache-node");
        TableNode notACacheNode = new TableNode();
        notACacheNode.setId("tbl-node-1");
        notACacheNode.setName("tbl-node-1");
        when(nonCacheCtx.getTaskDto()).thenReturn(dummyTask);
        org.mockito.Mockito.doReturn(notACacheNode).when(nonCacheCtx).getNode();

        IllegalArgumentException ctorEx = assertThrows(
                IllegalArgumentException.class,
                () -> new HazelcastTargetPdkCacheNode(nonCacheCtx));
        assertEquals("node must be CacheNode", ctorEx.getMessage());

        // 2. cacheKeys 不可解析（"," 拆分后空列表 -> getKeyValues 返回 null）与 null -> 抛 TapEventException(20001) 并携带失败事件
        String cacheName = "sc_badkeys_" + shortId();
        HazelcastTargetPdkCacheNode node = createDirectCacheNode(cacheName, ",", null, List.of("_id", "name"), List.of("_id"));
        try {
            TapInsertRecordEvent badEvent = TapInsertRecordEvent.create()
                    .table("t1").after(Map.of("_id", "1", "name", "alice")).referenceTime(System.currentTimeMillis());
            TapEventException ex = assertThrows(
                    TapEventException.class,
                    () -> invokeProcessEvents(node, List.of(badEvent)));
            assertEquals(ShareCacheExCode_20.PDK_WRITE_SHARE_CACHE_FAILED, ex.getCode(),
                    "缺 cacheKeys 必须抛错误码 20001");
            assertTrue(ex.getEvents() != null && ex.getEvents().contains(badEvent),
                    "TapEventException 必须携带失败的 tapEvent");

            // cacheKeys = null 同样抛 20001 并携带失败事件
            DataFlowCacheConfig nullKeyCfg = (DataFlowCacheConfig) ReflectionTestUtils.getField(node, "dataFlowCacheConfig");
            assertNotNull(nullKeyCfg);
            nullKeyCfg.setCacheKeys(null);
            TapInsertRecordEvent badEvent2 = TapInsertRecordEvent.create()
                    .table("t1").after(Map.of("_id", "2", "name", "bob")).referenceTime(System.currentTimeMillis());
            TapEventException ex2 = assertThrows(
                    TapEventException.class,
                    () -> invokeProcessEvents(node, List.of(badEvent2)));
            assertEquals("20001", ex2.getCode());
            assertTrue(ex2.getEvents() != null && ex2.getEvents().contains(badEvent2));
        } finally {
            node.doClose();
        }
    }

    @Test
    @Order(3)
    @DisplayName("ENG-12.4-02 CDC TapUpdateRecordEvent 修改缓存键字段（旧键移除+新键写入+双失效通知）")
    void eng12_4_02_cdcUpdateChangingCacheKeyRemovesOldWritesNewAndPublishesDualInvalidations() throws Exception {
        String cacheName = "sc_updkey_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;
        HazelcastTargetPdkCacheNode node = createDirectCacheNode(cacheName, "code", null, List.of("_id", "code", "name"), List.of("_id"));
        try {
            // 先写入初始记录 code="OLD_K"
            TapInsertRecordEvent insert = TapInsertRecordEvent.create().table("t1")
                    .after(Map.of("_id", "pk1", "code", "OLD_K", "name", "v1", "unselected", "drop"))
                    .referenceTime(System.currentTimeMillis());
            invokeProcessEvents(node, List.of(insert));

            long invalidationsBefore = harness.externalStorageMongo().collection("CacheInvalidations")
                    .countDocuments(new Document("mapName", mapName));

            // 发送 CDC TapUpdateRecordEvent 变更缓存键：OLD_K -> NEW_K
            TapUpdateRecordEvent update = TapUpdateRecordEvent.create().table("t1")
                    .before(Map.of("_id", "pk1", "code", "OLD_K", "name", "v1"))
                    .after(Map.of("_id", "pk1", "code", "NEW_K", "name", "v2", "unselected", "drop2"))
                    .referenceTime(System.currentTimeMillis());
            invokeProcessEvents(node, List.of(update));

            // 旁路直查真实外存 MongoDB：旧键无残余、新键为最新投影行
            String oldLookupKey = CacheUtil.cacheKey("OLD_K");
            String newLookupKey = CacheUtil.cacheKey("NEW_K");
            String pk1Key = CacheUtil.cacheKey("pk1");
            Document oldDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", oldLookupKey)).first();
            assertNull(oldDoc, "修改缓存键后外存旧键 " + oldLookupKey + " 必须已被 CacheUtil.removeRecord 彻底移除");

            Document newDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", newLookupKey)).first();
            assertNotNull(newDoc, "修改缓存键后外存新键 " + newLookupKey + " 必须存在");
            Document recordMapDoc = extractDocumentIMapPayload(newDoc);
            assertNotNull(recordMapDoc);
            Document pkRow = recordMapDoc.get(pk1Key, Document.class);
            assertNotNull(pkRow, "新键下必须以真实主键 " + pk1Key + " 存储记录");
            assertEquals("v2", pkRow.getString("name"));
            assertFalse(pkRow.containsKey("unselected"), "新键落外存必须仅保留投影字段");

            // 旁路直查真实 MongoDB CacheInvalidations 集合（按 _id 升序排序）：同时发布了旧键与新键两条失效文档
            List<Document> invalidations = harness.externalStorageMongo().collection("CacheInvalidations")
                    .find(new Document("mapName", mapName))
                    .sort(new Document("_id", 1))
                    .into(new ArrayList<>());
            assertTrue(invalidations.size() >= invalidationsBefore + 2,
                    "变更缓存键必须发布旧键与新键两条失效文档，实际新增=" + (invalidations.size() - invalidationsBefore));
            List<String> newKeys = invalidations.subList((int) invalidationsBefore, invalidations.size())
                    .stream().map(d -> d.getString("key")).toList();
            assertTrue(newKeys.contains(oldLookupKey) && newKeys.contains(newLookupKey),
                    "CacheInvalidations 必须同时包含旧键与新键，实际=" + newKeys);
        } finally {
            node.doClose();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(4)
    @DisplayName("ENG-12.4-03 CDC TapDeleteRecordEvent 同键多行删单行留余 vs 末行整键删除")
    void eng12_4_03_cdcDeleteSameKeyMultiRowRetainsRemainingThenDeletesKeyAndSkipsControlEvent() {
        String cacheName = "sc_del_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;
        HazelcastTargetPdkCacheNode node = createDirectCacheNode(cacheName, "grp", null, List.of("_id", "grp", "val"), List.of("_id"));
        try {
            // 同查找键 grp="G1" 挂两行不同主键 pk1, pk2
            invokeProcessEvents(node, List.of(
                    TapInsertRecordEvent.create().table("t1").after(Map.of("_id", "pk1", "grp", "G1", "val", "one")).referenceTime(System.currentTimeMillis()),
                    TapInsertRecordEvent.create().table("t1").after(Map.of("_id", "pk2", "grp", "G1", "val", "two")).referenceTime(System.currentTimeMillis())
            ));

            // 1. 删第 1 行 pk1 -> 外存文档仍保留 pk2
            String grpKey = CacheUtil.cacheKey("G1");
            String pk1Key = CacheUtil.cacheKey("pk1");
            String pk2Key = CacheUtil.cacheKey("pk2");
            invokeProcessEvents(node, List.of(
                    TapDeleteRecordEvent.create().table("t1").before(Map.of("_id", "pk1", "grp", "G1", "val", "one")).referenceTime(System.currentTimeMillis())
            ));
            Document afterFirstDel = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", grpKey)).first();
            assertNotNull(afterFirstDel, "同键两行删去第 1 行后物理文档必须保留");
            Document payload1 = extractDocumentIMapPayload(afterFirstDel);
            assertFalse(payload1.containsKey(pk1Key), pk1Key + " 必须已移除");
            assertTrue(payload1.containsKey(pk2Key), pk2Key + " 必须仍保留在文档中");

            // 2. 控制事件（非 I/U/D）：真正执行 processEvents 走 else 跳过分支且不修改外存
            HeartbeatEvent controlEvent = new HeartbeatEvent();
            controlEvent.setReferenceTime(System.currentTimeMillis());
            invokeProcessEvents(node, List.of(controlEvent));
            Document afterCtrl = harness.externalStorageMongo().collection(extColl).find(new Document("key", grpKey)).first();
            assertNotNull(afterCtrl, "控制事件跳过后外存文档 " + grpKey + " 不得被误删");
            assertEquals(1, extractDocumentIMapPayload(afterCtrl).size(), "控制事件不得篡改外存条目数");

            // 3. 删第 2 行 pk2（末行）-> 物理文档被 dataMap.delete 彻底清除，且发布失效事件
            long invBeforeLastDel = harness.externalStorageMongo().collection("CacheInvalidations")
                    .countDocuments(new Document("mapName", mapName).append("key", grpKey));
            invokeProcessEvents(node, List.of(
                    TapDeleteRecordEvent.create().table("t1").before(Map.of("_id", "pk2", "grp", "G1", "val", "two")).referenceTime(System.currentTimeMillis())
            ));
            Document afterSecondDel = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", grpKey)).first();
            assertNull(afterSecondDel, "末行删除后物理文档必须被 dataMap.delete 彻底清除");
            long invAfterLastDel = harness.externalStorageMongo().collection("CacheInvalidations")
                    .countDocuments(new Document("mapName", mapName).append("key", grpKey));
            assertTrue(invAfterLastDel > invBeforeLastDel, "末行删除后必须向 CacheInvalidations 发布失效事件");
        } finally {
            node.doClose();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(5)
    @DisplayName("ENG-12.4-04 DocumentIMap 写读 BigDecimal/Decimal128 精度保真与 fromTapValue 转换")
    void eng12_4_04_documentIMapDecimal128PrecisionRoundTripAndFromTapValue() throws Exception {
        BigDecimal highPrecision = new BigDecimal("1234567890.123456789");
        String mapName = CacheUtil.CACHE_NAME_PREFIX + "dec_" + shortId();
        String extColl = "ExternalStorage_" + mapName;
        ExternalStorageDto extStorage = buildMongoExternalStorageDto();
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();

        DocumentIMap<BigDecimal> docMap = new DocumentIMap<>(hz, "it-dec-ref", mapName, extStorage);
        try {
            // 1. 写入高精度 BigDecimal -> 旁路查真实 MongoDB 确认经 DOCUMENT_KEY 封装落为 Decimal128
            docMap.insert("amount_key", highPrecision);
            Document rawMongoDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", "amount_key")).first();
            assertNotNull(rawMongoDoc, "DocumentIMap 写入后必须落真实 MongoDB 外存集合 " + extColl);
            Document valueDoc = rawMongoDoc.get("value", Document.class);
            assertNotNull(valueDoc);
            Object storedVal = valueDoc.get(DOCUMENT_IMAP_KEY);
            assertInstanceOf(Decimal128.class, storedVal,
                    "BigDecimal 落 MongoDB 必须存储为 Decimal128 避免 double 精度丢失，实际=" + storedVal);

            // 驱逐 Hazelcast 内存条强制从 MongoDB 冷读 -> DocumentIMap#find 精确还原为等值 BigDecimal
            hz.getMap(mapName).evict("amount_key");
            BigDecimal coldRead = docMap.find("amount_key");
            assertInstanceOf(BigDecimal.class, coldRead, "冷读取出必须还原为 BigDecimal");
            assertEquals(0, highPrecision.compareTo(coldRead),
                    "高精度小数往返必须零精度损失，expected=" + highPrecision + ", actual=" + coldRead);

            // 2. 验证 HazelcastTargetPdkCacheNode#fromTapValue 转换 TapNumberValue(BigDecimal) 保真
            HazelcastTargetPdkCacheNode cacheNode = createDirectCacheNode("sc_dec_node_" + shortId(), "k", null, List.of("k", "amt"), List.of("k"));
            try {
                TapCodecsFilterManager engineCodecs = TapCodecUtil.createEngineCodecsFilterManger();
                ReflectionTestUtils.setField(cacheNode, "codecsFilterManager", engineCodecs);
                Map<String, Object> tapValMap = new LinkedHashMap<>();
                tapValMap.put("k", "row1");
                tapValMap.put("amt", new TapNumberValue(12345.6789d));

                Method fromTapValue = HazelcastTargetPdkCacheNode.class.getDeclaredMethod(
                        "fromTapValue", Map.class, TapCodecsFilterManager.class, String.class);
                fromTapValue.setAccessible(true);
                fromTapValue.invoke(cacheNode, tapValMap, engineCodecs, "t_dec");

                Object converted = tapValMap.get("amt");
                assertInstanceOf(Number.class, converted, "fromTapValue 应将 TapNumberValue 解包为原生 Number");
                assertEquals(12345.6789d, ((Number) converted).doubleValue(), 1e-9);
            } finally {
                cacheNode.doClose();
            }
        } finally {
            docMap.destroy();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(6)
    @DisplayName("ENG-12.4-05 全量快照写入 publishSnapshotInvalidations 按 1MB 批大小聚合与超限降级 evictAll")
    void eng12_4_05_snapshotInvalidationsBatchBy1MbAndFallbackToEvictAllWhenSingleKeyExceeds1Mb() {
        String cacheName = "sc_snapbatch_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;
        HazelcastTargetPdkCacheNode node = createDirectCacheNode(cacheName, "k", null, List.of("_id", "k"), List.of("_id"));
        try {
            // 1. 构造 22 条每条 ~60KB 长度 key 的 INITIAL_SYNC 快照插入（总字节 > 1MB，单条 < 1MB）-> 必须拆成 >=2 条 keys 数组失效文档
            String pad60k = "x".repeat(60_000);
            List<io.tapdata.entity.event.TapEvent> batchEvents = new ArrayList<>();
            Set<String> expectedKeys = new HashSet<>();
            for (int i = 0; i < 22; i++) {
                String k = String.format("k%02d_%s", i, pad60k);
                TapInsertRecordEvent ev = TapInsertRecordEvent.create().table("t1")
                        .after(Map.of("_id", "id_" + i, "k", k))
                        .referenceTime(System.currentTimeMillis());
                ev.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");
                batchEvents.add(ev);
                expectedKeys.add(CacheUtil.cacheKey(k));
            }
            invokeProcessEvents(node, batchEvents);

            List<Document> batchInvDocs = harness.externalStorageMongo().collection("CacheInvalidations")
                    .find(new Document("mapName", mapName)).into(new ArrayList<>());
            assertTrue(batchInvDocs.size() >= 2,
                    "总字节超 1MB 的快照失效通知必须按 1MB 分批为至少 2 条文档，实际=" + batchInvDocs.size());
            Set<String> observedKeys = new HashSet<>();
            for (Document d : batchInvDocs) {
                assertNull(d.get("evictAll"), "未超单键 1MB 上限时不应降级 evictAll");
                List<String> keys = d.getList("keys", String.class);
                assertNotNull(keys);
                observedKeys.addAll(keys);
            }
            assertEquals(expectedKeys, observedKeys, "所有分批文档汇总后的 keys 必须与写入快照键集合 100% 一致");

            // 2. 单键超过 1MB（> 1024*1024 - 32）-> 降级插入 evictAll=true 文档
            String oversizedMap = CacheUtil.CACHE_NAME_PREFIX + "oversized_" + shortId();
            CacheInvalidationService realService = HazelcastUtil.getCacheInvalidationService();
            assertNotNull(realService);
            String hugeKey = "H".repeat(1024 * 1024 + 128);
            realService.publishSnapshotInvalidations(oversizedMap, List.of(CacheUtil.cacheKey("small-key"), hugeKey), true);

            List<Document> oversizedDocs = harness.externalStorageMongo().collection("CacheInvalidations")
                    .find(new Document("mapName", oversizedMap)).into(new ArrayList<>());
            assertTrue(oversizedDocs.stream().anyMatch(d -> Boolean.TRUE.equals(d.getBoolean("evictAll"))),
                    "单键超 1MB 时必须降级插入 evictAll=true 文档，实际=" + oversizedDocs);
        } finally {
            node.doClose();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(7)
    @DisplayName("ENG-12.4-06 全量快照失效通知 deliveryRequired=true 重试 3 次失败阻断 vs CDC 失败仅 warn")
    void eng12_4_06_snapshotInvalidationRetries3TimesAndFailsWithSuppressedVsCdcWarnOnly() {
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        String dbName = harness.externalStorageDatabaseName();

        // 构造拦截 CacheInvalidations.insertOne 持续抛 MongoException 的真实 MongoClient 代理（其余行为真实）
        AtomicInteger insertAttempts = new AtomicInteger(0);
        List<Long> attemptTimestamps = Collections.synchronizedList(new ArrayList<>());
        MongoClient failingClient = mock(MongoClient.class);
        MongoDatabase failingDb = mock(MongoDatabase.class);
        @SuppressWarnings("unchecked")
        MongoCollection<Document> failingColl = mock(MongoCollection.class);
        when(failingClient.getDatabase(dbName)).thenReturn(failingDb);
        when(failingDb.getCollection("CacheInvalidations")).thenReturn(failingColl);
        doAnswer(inv -> {
            insertAttempts.incrementAndGet();
            attemptTimestamps.add(System.nanoTime());
            throw new MongoException("simulated CacheInvalidations write failure");
        }).when(failingColl).insertOne(any(Document.class));

        CacheInvalidationService failingService = new CacheInvalidationService(hz, failingClient, dbName, "node-fail-test");

        // 1. deliveryRequired=true（全量快照）：重试 3 次（退避 100ms, 200ms）后抛 IllegalStateException
        insertAttempts.set(0);
        attemptTimestamps.clear();
        String k1Key = CacheUtil.cacheKey("k1");
        IllegalStateException snapEx = assertThrows(IllegalStateException.class,
                () -> failingService.publishSnapshotInvalidations("share-cache-fail-snap", List.of(k1Key), true));
        assertTrue(snapEx.getMessage().contains("Cannot publish shared cache snapshot invalidation"));
        assertEquals(3, insertAttempts.get(), "deliveryRequired=true 必须精确尝试 3 次");
        long gap1Ms = TimeUnit.NANOSECONDS.toMillis(attemptTimestamps.get(1) - attemptTimestamps.get(0));
        long gap2Ms = TimeUnit.NANOSECONDS.toMillis(attemptTimestamps.get(2) - attemptTimestamps.get(1));
        assertTrue(gap1Ms >= 80L && gap2Ms >= 160L,
                "重试退避应遵循 100ms*attempt，实际间隔 gap1=" + gap1Ms + "ms, gap2=" + gap2Ms + "ms");

        // 2. deliveryRequired=false（CDC 单条失效）：仅尝试 1 次，吞错仅打日志不抛异常
        insertAttempts.set(0);
        failingService.publishInvalidation("share-cache-fail-cdc", k1Key);
        assertEquals(1, insertAttempts.get(), "CDC 失效通知失败仅尝试 1 次且不得阻断写入");

        // 3. 写数据本身失败 + finally 通知也失败 -> 主异常通过 addSuppressed 保留通知异常
        String cacheName = "sc_suppressed_" + shortId();
        String extColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + cacheName;
        HazelcastTargetPdkCacheNode node = createDirectCacheNode(cacheName, "k", null, List.of("_id", "k"), List.of("_id"));
        @SuppressWarnings("unchecked")
        io.tapdata.construct.constructImpl.ConstructIMap<Map<String, Map<String, Object>>> realDataMap =
                (io.tapdata.construct.constructImpl.ConstructIMap<Map<String, Map<String, Object>>>)
                        ReflectionTestUtils.getField(node, "dataMap");
        AtomicInteger insertSeq = new AtomicInteger(0);
        @SuppressWarnings("unchecked")
        io.tapdata.construct.constructImpl.ConstructIMap<Map<String, Map<String, Object>>> failOnSecondInsertMap =
                mock(io.tapdata.construct.constructImpl.ConstructIMap.class);
        try {
            when(failOnSecondInsertMap.getName()).thenReturn(realDataMap.getName());
            when(failOnSecondInsertMap.exists(org.mockito.ArgumentMatchers.anyString()))
                    .thenAnswer(inv -> realDataMap.exists((String) inv.getArgument(0)));
            when(failOnSecondInsertMap.find(org.mockito.ArgumentMatchers.anyString()))
                    .thenAnswer(inv -> realDataMap.find((String) inv.getArgument(0)));
            when(failOnSecondInsertMap.insert(org.mockito.ArgumentMatchers.anyString(), any())).thenAnswer(inv -> {
                if (insertSeq.incrementAndGet() == 2) {
                    throw new RuntimeException("simulated second snapshot row write failure");
                }
                return realDataMap.insert((String) inv.getArgument(0), inv.getArgument(1));
            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        ReflectionTestUtils.setField(node, "dataMap", failOnSecondInsertMap);

        CacheInvalidationService originalService = swapGlobalCacheInvalidationService(failingService);
        try {
            TapInsertRecordEvent okSnap = TapInsertRecordEvent.create().table("t1")
                    .after(Map.of("_id", "1", "k", "ok_k")).referenceTime(System.currentTimeMillis());
            okSnap.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");

            TapInsertRecordEvent failSnap = TapInsertRecordEvent.create().table("t1")
                    .after(Map.of("_id", "2", "k", "fail_k")).referenceTime(System.currentTimeMillis());
            failSnap.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "INITIAL_SYNC");

            TapEventException writeErr = assertThrows(TapEventException.class,
                    () -> invokeProcessEvents(node, List.of(okSnap, failSnap)));
            assertEquals(ShareCacheExCode_20.PDK_WRITE_SHARE_CACHE_FAILED, writeErr.getCode());
            assertTrue(writeErr.getSuppressed().length >= 1,
                    "写数据失败叠加快照失效通知失败时，主异常必须通过 addSuppressed 保留通知失败异常");
            assertInstanceOf(IllegalStateException.class, writeErr.getSuppressed()[0]);
        } finally {
            ReflectionTestUtils.setField(node, "dataMap", realDataMap);
            swapGlobalCacheInvalidationService(originalService);
            node.doClose();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(8)
    @DisplayName("ENG-12.4-07 publishCacheKeyRevision 拦截旧版回退与 Mongo CacheKeyRevisions 单调 max 保护")
    void eng12_4_07_publishCacheKeyRevisionBlocksSupersededRollbackAndEnforcesMongoMax() {
        CacheInvalidationService service = HazelcastUtil.getCacheInvalidationService();
        assertNotNull(service);
        String cacheName = "sc_rev_max_" + shortId();

        // 1. 在真实外存 MongoDB Task 集合写入当前任务 revision = "2026-02"
        upsertExtMongoMemCacheTask(cacheName, "2026-02");
        service.publishCacheKeyRevision(cacheName, "2026-02");

        Document revDoc = harness.externalStorageMongo().collection("CacheKeyRevisions")
                .find(new Document("_id", cacheName)).first();
        assertNotNull(revDoc);
        assertEquals("2026-02", revDoc.getString("revision"));

        // 2. TM 已为更高 revision("2026-02")，旧版 "2026-01" 尝试发布立即被拒
        IllegalStateException ex1 = assertThrows(IllegalStateException.class,
                () -> service.publishCacheKeyRevision(cacheName, "2026-01"));
        assertTrue(ex1.getMessage().contains("Cannot start with a superseded cache revision"),
                "旧版回退必须抛 superseded 异常，实际=" + ex1.getMessage());

        // 3. 即使 Task 集合被异常回退到 "2026-01"，Mongo CacheKeyRevisions 的 Updates.max 仍单调守住 "2026-02" 并阻断
        upsertExtMongoMemCacheTask(cacheName, "2026-01");
        IllegalStateException ex2 = assertThrows(IllegalStateException.class,
                () -> service.publishCacheKeyRevision(cacheName, "2026-01"));
        assertTrue(ex2.getMessage().contains("Cannot start with a superseded cache revision"),
                "Mongo CacheKeyRevisions 单调 max 保护必须阻止回退，实际=" + ex2.getMessage());

        Document revAfter = harness.externalStorageMongo().collection("CacheKeyRevisions")
                .find(new Document("_id", cacheName)).first();
        assertEquals("2026-02", revAfter.getString("revision"), "CacheKeyRevisions 必须单调保持最大值 2026-02");
    }

    @Test
    @Order(9)
    @DisplayName("ENG-12.4-08 refreshCacheKeyRevisions 按 200 批大小刷新与 destroying: 围栏保护")
    void eng12_4_08_refreshCacheKeyRevisionsBatchesBy200AndProtectsDestroyingFence() throws Exception {
        CacheInvalidationService service = HazelcastUtil.getCacheInvalidationService();
        assertNotNull(service);
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        IMap<String, String> generations = hz.getMap(CacheUtil.CACHE_NAME_PREFIX + "generation");

        String prefix = "sc_batch200_" + shortId() + "_";
        MongoCollection<Document> revColl = harness.externalStorageMongo().collection("CacheKeyRevisions");

        // 预置 205 条（> REVISION_BATCH_SIZE=200）验证跨 2 批全量刷新
        List<Document> bulkRevs = new ArrayList<>();
        for (int i = 0; i < 201; i++) {
            bulkRevs.add(new Document("_id", prefix + "pad_" + i).append("revision", "r001"));
        }
        String liveCacheBatch2 = prefix + "live_second_batch";
        String deletedKeyRevCache = prefix + "deleted_keyrev";
        String deletedDestroyFenceCache = prefix + "deleted_destroy_fence";
        String deletedActiveCache = prefix + "deleted_active";
        String higherLocalCache = prefix + "higher_local";

        bulkRevs.add(new Document("_id", liveCacheBatch2).append("revision", "r200"));
        bulkRevs.add(new Document("_id", deletedKeyRevCache).append("revision", "r050"));
        bulkRevs.add(new Document("_id", deletedDestroyFenceCache).append("revision", "r050"));
        bulkRevs.add(new Document("_id", deletedActiveCache).append("revision", "r050"));
        bulkRevs.add(new Document("_id", higherLocalCache).append("revision", "r100"));
        try {
            revColl.insertMany(bulkRevs);

            // 仅给 liveCacheBatch2 与 higherLocalCache 写入活跃任务；其余 3 个 deleted* 模拟任务已删除（live == null）
            upsertExtMongoMemCacheTask(liveCacheBatch2, "r200");
            upsertExtMongoMemCacheTask(higherLocalCache, "r100");

            generations.put(liveCacheBatch2, "active:old");
            generations.put(deletedKeyRevCache, "key-revision:r050");
            generations.put(deletedDestroyFenceCache, "destroying:v2:123:fence");
            generations.put(deletedActiveCache, "active:keep-me");
            generations.put(higherLocalCache, "key-revision:r999");

            Method refreshMethod = CacheInvalidationService.class.getDeclaredMethod("refreshCacheKeyRevisions");
            refreshMethod.setAccessible(true);
            refreshMethod.invoke(service);

            assertEquals("key-revision:r200", generations.get(liveCacheBatch2),
                    "超 200 条后的第 2 批活跃缓存必须被刷新为 key-revision:r200");
            assertNull(generations.get(deletedKeyRevCache),
                    "任务已删（live==null）时仅移除 key-revision: 前缀代次");
            assertEquals("destroying:v2:123:fence", generations.get(deletedDestroyFenceCache),
                    "任务已删时严禁误删 destroying: 围栏");
            assertEquals("active:keep-me", generations.get(deletedActiveCache),
                    "任务已删时严禁误删非 key-revision: 前缀代次");
            assertEquals("key-revision:r999", generations.get(higherLocalCache),
                    "本地已有更高 key-revision:r999 时必须拒绝被旧值 r100 覆盖");
        } finally {
            revColl.deleteMany(new Document("_id", new Document("$regex", "^" + prefix)));
            harness.externalStorageMongo().collection("Task")
                    .deleteMany(new Document("_id", new Document("$in", List.of("ext-task-" + liveCacheBatch2, "ext-task-" + higherLocalCache))));
            for (String name : List.of(liveCacheBatch2, deletedKeyRevCache, deletedDestroyFenceCache, deletedActiveCache, higherLocalCache)) {
                generations.remove(name);
            }
        }
    }

    @Test
    @Order(10)
    @DisplayName("ENG-12.4-09 ExternalStorageCacheService#destroy 发布 destroying:v2: 围栏并清理 cacheStoreMap（TAP-12961）")
    void eng12_4_09_destroyPublishesDestroyingV2FenceWithRenewalEvictsMapsAndAllowsReregister() throws Throwable {
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        IMap<String, String> generations = hz.getMap(CacheUtil.CACHE_NAME_PREFIX + "generation");

        CountDownLatch destroyEntered = new CountDownLatch(1);
        CountDownLatch releaseDestroy = new CountDownLatch(1);
        AtomicInteger renewCalls = new AtomicInteger(0);
        AtomicInteger physicalDestroyCalls = new AtomicInteger(0);

        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected void renewSharedCacheDestroyFence(String cacheName, String generation) {
                renewCalls.incrementAndGet();
                super.renewSharedCacheDestroyFence(cacheName, generation);
            }

            @Override
            protected ICacheStore createCacheStore(DataFlowCacheConfig config) {
                ICacheStore delegate = super.createCacheStore(config);
                return new ICacheStore() {
                    @Override
                    public void cacheRow(String cacheName, String key, List<Map<String, Object>> rows) throws Throwable {
                        delegate.cacheRow(cacheName, key, rows);
                    }

                    @Override
                    public void removeByKey(String cacheName, String cacheKey, String pkKey) throws Throwable {
                        delegate.removeByKey(cacheName, cacheKey, pkKey);
                    }

                    @Override
                    public void destroy() {
                        destroyEntered.countDown();
                        try {
                            releaseDestroy.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        physicalDestroyCalls.incrementAndGet();
                        delegate.destroy();
                    }
                };
            }
        };

        String cacheName = "sc_destroy_fence_" + shortId();
        DataFlowCacheConfig cfg = buildDirectCacheConfig(cacheName, "k", null, List.of("_id", "k"), List.of("_id"));
        service.registerCache(cfg);
        try {
            assertNotNull(service.getConfig(cacheName));
            // 事前通过真实读路径填充 cacheStoreMap / cacheStoreConfigMap / cacheConfigMap / cacheGetterMap 四大本地映射
            service.getCache(cacheName, false, "k");

            @SuppressWarnings("unchecked")
            Map<String, ?> cacheStoreMap = (Map<String, ?>) ReflectionTestUtils.getField(service, "cacheStoreMap");
            @SuppressWarnings("unchecked")
            Map<String, ?> cacheStoreConfigMap = (Map<String, ?>) ReflectionTestUtils.getField(service, "cacheStoreConfigMap");
            @SuppressWarnings("unchecked")
            Map<String, ?> cacheGetterMap = (Map<String, ?>) ReflectionTestUtils.getField(service, "cacheGetterMap");
            @SuppressWarnings("unchecked")
            com.google.common.cache.Cache<String, ?> cacheConfigMap =
                    (com.google.common.cache.Cache<String, ?>) ReflectionTestUtils.getField(service, "cacheConfigMap");

            assertTrue(cacheStoreMap.containsKey(cacheName), "destroy 前 cacheStoreMap 必须已有条目");
            assertTrue(cacheStoreConfigMap.containsKey(cacheName), "destroy 前 cacheStoreConfigMap 必须已有条目");
            assertNotNull(cacheConfigMap.getIfPresent(cacheName), "destroy 前 cacheConfigMap 必须已有条目");
            assertTrue(cacheGetterMap.containsKey(cacheName), "destroy 前 cacheGetterMap 必须已有条目");

            CompletableFuture<Void> destroyFuture = CompletableFuture.runAsync(() -> service.destroy(cacheName));
            try {
                assertTrue(destroyEntered.await(10, TimeUnit.SECONDS), "应进入物理 store.destroy()");

                // 物理销毁在分布式锁外进行期间：destroying:v2: 围栏已发布、4 个本地 Map 均已原子驱逐
                String fence = generations.get(cacheName);
                assertNotNull(fence);
                assertTrue(fence.startsWith("destroying:v2:"), "销毁期间必须发布 destroying:v2: 围栏，实际=" + fence);
                assertFalse(cacheStoreMap.containsKey(cacheName), "TAP-12961: destroy 必须驱逐 cacheStoreMap");
                assertFalse(cacheStoreConfigMap.containsKey(cacheName), "destroy 必须驱逐 cacheStoreConfigMap");
                assertNull(cacheConfigMap.getIfPresent(cacheName), "destroy 必须驱逐 cacheConfigMap");
                assertFalse(cacheGetterMap.containsKey(cacheName), "destroy 必须驱逐 cacheGetterMap");

                // 等待周期续约（1s）至少触发 1 次
                ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(100),
                        () -> renewCalls.get() >= 1,
                        "销毁耗时超过 1s 时必须周期续约 destroying:v2: 围栏租约");
            } finally {
                releaseDestroy.countDown();
            }
            destroyFuture.get(15, TimeUnit.SECONDS);

            assertEquals(1, physicalDestroyCalls.get());
            assertNull(generations.get(cacheName), "物理销毁结束后必须移除 destroying:v2: 围栏");

            // 销毁结束后可正常重新注册
            service.registerCache(cfg);
            assertNotNull(service.getConfig(cacheName));
            assertTrue(generations.get(cacheName).startsWith("active:"));
        } finally {
            releaseDestroy.countDown();
            service.destroy(cacheName);
            generations.remove(cacheName);
        }
    }

    @Test
    @Order(11)
    @DisplayName("ENG-12.4-10 registerCache 与 getOrCreateCacheStore 撞上活跃 destroying:v2: 围栏有界等待失败")
    void eng12_4_10_registerCacheAndGetStoreFailWhenDestroyingV2FenceStaysActive() throws Exception {
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator);
        IMap<String, String> generations = hz.getMap(CacheUtil.CACHE_NAME_PREFIX + "generation");

        String cacheName = "sc_fence_wait_" + shortId();
        String fenceValue = "destroying:v2:" + System.currentTimeMillis() + ":active";
        generations.set(cacheName, fenceValue, 10, TimeUnit.SECONDS);

        ScheduledExecutorService keeper = Executors.newSingleThreadScheduledExecutor();
        keeper.scheduleAtFixedRate(() -> generations.set(cacheName, fenceValue, 10, TimeUnit.SECONDS),
                500, 500, TimeUnit.MILLISECONDS);
        try {
            // 1. 并发 getCacheStore 撞上 destroying:v2: 围栏立即抛 "Cache is being destroyed"，严禁重建脏 store
            Method getStoreMethod = ExternalStorageCacheService.class.getDeclaredMethod("getCacheStore", String.class);
            getStoreMethod.setAccessible(true);
            Exception storeEx = assertThrows(Exception.class, () -> getStoreMethod.invoke(service, cacheName));
            Throwable storeCause = storeEx.getCause();
            assertInstanceOf(IllegalStateException.class, storeCause);
            assertTrue(storeCause.getMessage().contains("Cache is being destroyed"),
                    "撞上活跃围栏时 getOrCreateCacheStore 必须立即抛 Cache is being destroyed，实际=" + storeCause.getMessage());

            // 2. registerCache 撞上持续超 5s 的围栏：有界等待 5s 后精确抛 "Cache is still being destroyed after bounded wait"
            DataFlowCacheConfig cfg = buildDirectCacheConfig(cacheName, "k", null, List.of("_id", "k"), List.of("_id"));
            long startNs = System.nanoTime();
            IllegalStateException regEx = assertThrows(IllegalStateException.class, () -> service.registerCache(cfg));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            assertTrue(regEx.getMessage().contains("Cache is still being destroyed after bounded wait"),
                    "registerCache 超时必须抛有界等待失败异常，实际=" + regEx.getMessage());
            assertTrue(elapsedMs >= 4_500L && elapsedMs < 12_000L,
                    "有界等待应在 ~5s 内结束，实际=" + elapsedMs + "ms");
        } finally {
            keeper.shutdownNow();
            generations.remove(cacheName);
        }
    }

    @Test
    @Order(12)
    @DisplayName("ENG-12.4-11 ExternalStorageCacheGetter.usableRecords 单条 \"null-\" 兼容与混合脏键过滤边界")
    void eng12_4_11_usableRecordsFiltersNullDashWhenMixedAndRetainsWhenSingleton() throws Throwable {
        String cacheName = "sc_usable_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ExternalStorageCacheService service = new ExternalStorageCacheService(
                hz, harness.runtime().getBean(ClientMongoOperator.class));

        DataFlowCacheConfig cfg = buildDirectCacheConfig(cacheName, "k", null, List.of("_id", "k", "val"), List.of("_id"));
        service.registerCache(cfg);

        // 直接用真实 DocumentIMap 写入 MongoDB 外存：
        // (1) mixedKey 同时含历史兼容 "null-"（刻意插在前面）与真实主键
        // (2) onlyNullKey 仅含单条历史兼容 "null-"
        IMap<String, String> generations = hz.getMap(CacheUtil.CACHE_NAME_PREFIX + "generation");
        DocumentIMap<Map<String, Map<String, Object>>> rawMap =
                new DocumentIMap<>(hz, "it-usable-seed", mapName, buildMongoExternalStorageDto());
        try {
            Map<String, Map<String, Object>> mixed = new LinkedHashMap<>();
            mixed.put("null-", Map.of("k", "mixed", "val", "stale_polluted_null_key"));
            mixed.put(CacheUtil.cacheKey("pk1"), Map.of("_id", "pk1", "k", "mixed", "val", "real_pk_row"));
            rawMap.insert(CacheUtil.cacheKey("mixed"), mixed);

            Map<String, Map<String, Object>> onlyNull = new LinkedHashMap<>();
            onlyNull.put("null-", Map.of("k", "legacy", "val", "compat_singleton_row"));
            rawMap.insert(CacheUtil.cacheKey("legacy"), onlyNull);

            // 驱逐 Hazelcast 本地缓存，确保走真实外存冷读
            hz.getMap(mapName).evictAll();

            // 混合脏键（size > 1）：lookup=false 严格过滤 "null-"，只返回真实主键行
            Map<String, Object> mixedSingle = service.getCache(cacheName, false, "mixed");
            assertNotNull(mixedSingle);
            assertEquals("real_pk_row", mixedSingle.get("val"),
                    "混合 null- 与真实主键时，usableRecords 必须严格过滤 null- 返回真实行");
            List<Map<String, Object>> mixedList = service.getAndSetCacheArray(cacheName, false, "mixed");
            assertEquals(1, mixedList.size(), "getAndSetCacheArray 混合脏键过滤后应只返回 1 条真实行");
            assertEquals("real_pk_row", mixedList.get(0).get("val"));

            // 单条 "null-"（size == 1）：向后兼容仍可冷读返回该条
            Map<String, Object> legacySingle = service.getCache(cacheName, false, "legacy");
            assertNotNull(legacySingle);
            assertEquals("compat_singleton_row", legacySingle.get("val"),
                    "仅剩单条 null- 记录时为向后兼容必须仍可冷读返回");
        } finally {
            service.destroy(cacheName);
            generations.remove(cacheName);
            rawMap.destroy();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(13)
    @DisplayName("ENG-12.4-12 doInit 等待失效服务 5s 超时、validateCacheKeyRevision 校验与 clearCache 物理销毁")
    void eng12_4_12_awaitInvalidationTimeoutValidateRevisionAndClearCachePhysicalDestroy() {
        String cacheName = "sc_init_clear_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;
        HazelcastTargetPdkCacheNode node = createDirectCacheNode(cacheName, "k", "rev-A", List.of("_id", "k"), List.of("_id"));
        CacheNode cacheNode = (CacheNode) ((DataFlowCacheConfig) ReflectionTestUtils.getField(node, "dataFlowCacheConfig")).getCacheNode();

        // 1. validateCacheKeyRevision：配置为 null 或 revision 不一致时精确抛 "Current cache configuration is unavailable"
        IllegalStateException nullCfgEx = assertThrows(IllegalStateException.class,
                () -> invokeValidateCacheKeyRevision(node, null));
        assertTrue(nullCfgEx.getMessage().contains("Current cache configuration is unavailable"));

        DataFlowCacheConfig mismatchedCfg = buildDirectCacheConfig(cacheName, "k", "rev-B", List.of("_id", "k"), List.of("_id"));
        IllegalStateException mismatchEx = assertThrows(IllegalStateException.class,
                () -> invokeValidateCacheKeyRevision(node, mismatchedCfg));
        assertTrue(mismatchEx.getMessage().contains("Current cache configuration is unavailable"));

        DataFlowCacheConfig matchingCfg = buildDirectCacheConfig(cacheName, "k", "rev-A", List.of("_id", "k"), List.of("_id"));
        invokeValidateCacheKeyRevision(node, matchingCfg);

        // 2. awaitCacheInvalidationService：失效服务持续为空超过 5s 精确抛 "Cache revision notification service is unavailable"
        CacheInvalidationService saved = swapGlobalCacheInvalidationService(null);
        try {
            long startNs = System.nanoTime();
            IllegalStateException timeoutEx = assertThrows(IllegalStateException.class,
                    () -> invokeAwaitCacheInvalidationService(node));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            assertTrue(timeoutEx.getMessage().contains("Cache revision notification service is unavailable"),
                    "超 5s 未就绪必须抛不可用异常，实际=" + timeoutEx.getMessage());
            assertTrue(elapsedMs >= 4_500L && elapsedMs < 12_000L,
                    "awaitCacheInvalidationService 超时应落在 ~5s 窗口内，实际=" + elapsedMs + "ms");
        } finally {
            swapGlobalCacheInvalidationService(saved);
        }

        // 3. clearCache 物理清空并销毁真实外存 MongoDB ConstructIMap 集合数据
        try {
            invokeProcessEvents(node, List.of(
                    TapInsertRecordEvent.create().table("t1").after(Map.of("_id", "1", "k", "clear_me")).referenceTime(System.currentTimeMillis())
            ));
            assertTrue(harness.externalStorageMongo().count(extColl) >= 1L, "clearCache 前外存集合必须有数据");

            HazelcastTargetPdkCacheNode.clearCache(cacheNode);
            assertEquals(0L, harness.externalStorageMongo().count(extColl),
                    "HazelcastTargetPdkCacheNode.clearCache 必须彻底清空并销毁外存 MongoDB 集合数据");
        } finally {
            node.doClose();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @Order(14)
    @DisplayName("ENG-10-11 共享缓存改键重建（destroying:v2: + cacheKeyRevision）→重启引擎冷读 lookup=false 过滤 null- 脏键（TAP-13457）")
    void eng10_11_rekeyRebuildDisconnectSourceRestartEngineColdReadFiltersNullDash() throws Throwable {
        // 排在最后执行，因为本用例会调用 harness.restartWithSameStorage() 真实重启整个引擎进程上下文与 Hazelcast
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_rekey_13457");
        String table = src.table();
        String cacheName = "sc_rekey_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;

        src.sourceMongo().collection(table).insertOne(new Document("_id", "row1")
                .append("k1", "OLD_KEY_1")
                .append("k2", "NEW_KEY_2")
                .append("val", "payload_v1"));

        // 阶段 1：按旧键 k1 + rev-001 启动共享缓存写入外存 MongoDB
        upsertExtMongoMemCacheTask(cacheName, "rev-001");
        TaskDto taskV1 = buildShareCacheTask(src.sourceSpec().id, table, cacheName, "k1",
                List.of("_id", "k1", "k2", "val"), "rev-001");
        TaskFixture.prepareCustom(harness.runtime(), taskV1, List.of(src.sourceSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, mongoRekeySourceFields()))));
        String taskIdV1 = harness.runtime().submitTask(taskV1);
        harness.trackTask(taskIdV1);
        harness.runtime().awaitTaskStatus(taskIdV1, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskIdV1, "CDC", 120);

        String v1Key = CacheUtil.externalStorageKey("rev-001", CacheUtil.cacheKey("OLD_KEY_1"));
        ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                () -> harness.externalStorageMongo().collection(extColl).find(new Document("key", v1Key)).first() != null,
                "V1 共享缓存应写入旧键 " + v1Key);

        // 停写 V1 并通过 ExternalStorageCacheService#destroy 销毁旧代（发布 destroying:v2:）
        harness.stopCleanly(taskIdV1);
        currentCacheService().destroy(cacheName);
        harness.tm().deleteById(EngineRuntime.TASK_COLLECTION, taskIdV1);

        // 阶段 2：改缓存主键 k1 -> k2 + 升级 cacheKeyRevision="rev-002" 重建共享缓存
        src.sourceMongo().collection(table).updateOne(
                new Document("_id", "row1"), new Document("$set", new Document("val", "payload_v2")));
        upsertExtMongoMemCacheTask(cacheName, "rev-002");
        TaskDto taskV2 = buildShareCacheTask(src.sourceSpec().id, table, cacheName, "k2",
                List.of("_id", "k1", "k2", "val"), "rev-002");
        TaskFixture.prepareCustom(harness.runtime(), taskV2, List.of(src.sourceSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, mongoRekeySourceFields()))));
        String taskIdV2 = harness.runtime().submitTask(taskV2);
        harness.trackTask(taskIdV2);
        harness.runtime().awaitTaskStatus(taskIdV2, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskIdV2, "CDC", 120);

        String v2Key = CacheUtil.externalStorageKey("rev-002", CacheUtil.cacheKey("NEW_KEY_2"));
        ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                () -> harness.externalStorageMongo().collection(extColl).find(new Document("key", v2Key)).first() != null,
                "V2 改键重建后外存应存在新键 " + v2Key);

        // 停写 V2，旁路向新键文档注入 "null-" 脏键记录，并彻底删除源表数据（模拟断源网/停写后纯冷读）
        harness.stopCleanly(taskIdV2);
        Document rawV2Doc = harness.externalStorageMongo().collection(extColl).find(new Document("key", v2Key)).first();
        assertNotNull(rawV2Doc);
        Document v2Payload = extractDocumentIMapPayload(rawV2Doc);
        assertNotNull(v2Payload);
        // 把 "null-" 放在最前，模拟旧版本污染记录
        Document pollutedPayload = new Document("null-", new Document("k2", "NEW_KEY_2").append("val", "polluted_null_row"));
        v2Payload.forEach(pollutedPayload::append);
        rawV2Doc.get("value", Document.class).put(DOCUMENT_IMAP_KEY, pollutedPayload);
        harness.externalStorageMongo().collection(extColl)
                .replaceOne(new Document("_id", rawV2Doc.get("_id")), rawV2Doc);

        // 删除源表集合确保绝不可能偷偷回源
        src.sourceMongo().dropCollection(table);

        // 阶段 3：重启整个引擎（挂载同一 MockTM 与同一 MongoDB 外存）
        harness.restartWithSameStorage();

        // 阶段 4：重启后首次冷读 lookup=false -> 命中新键且过滤 "null-" 脏键，旧键不可见
        ExternalStorageCacheService restartedCacheService = currentCacheService();
        Map<String, Object> coldHit = restartedCacheService.getCache(cacheName, false, "NEW_KEY_2");
        assertNotNull(coldHit, "TAP-13457: 重启引擎后首次 lookup=false 冷读必须命中改键后的新键 NEW_KEY_2");
        assertEquals("payload_v2", coldHit.get("val"),
                "TAP-13457: 冷读必须过滤掉前置 null- 脏键并返回真实主键行 payload_v2，实际=" + coldHit);
        assertEquals("row1", coldHit.get("_id"));

        Map<String, Object> oldKeyCold = restartedCacheService.getCache(cacheName, false, "OLD_KEY_1");
        assertNull(oldKeyCold, "改键重建后旧键 OLD_KEY_1 必须不可见");
    }

    // ==================== 辅助构造与反射工具 ====================

    private ExternalStorageCacheService currentCacheService() {
        HazelcastTaskService ts = (HazelcastTaskService) harness.runtime().getBean(io.tapdata.flow.engine.V2.task.TaskService.class);
        return (ExternalStorageCacheService) ReflectionTestUtils.getField(ts, "cacheService");
    }

    private TaskDto buildShareCacheTask(
            String sourceConnId, String sourceTable, String cacheName,
            String cacheKeys, List<String> fields, String cacheKeyRevision) {
        TaskDto task = TaskDtoBuilder.buildMemCacheTask(
                harness.newObjectIdHex(), "it-memcache-" + cacheName,
                sourceConnId, sourceTable, cacheName, cacheKeys, fields);
        CacheNode cacheNode = (CacheNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        cacheNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        if (cacheKeyRevision != null) {
            cacheNode.setCacheKeyRevision(cacheKeyRevision);
        }
        return task;
    }

    private ExternalStorageDto buildMongoExternalStorageDto() {
        ExternalStorageDto dto = new ExternalStorageDto();
        dto.setId(new ObjectId(DEFAULT_EXT_STORAGE_ID));
        dto.setName("Tapdata MongoDB External Storage");
        dto.setType("mongodb");
        dto.setDefaultStorage(true);
        dto.setUri(harness.externalStorageUri());
        return dto;
    }

    private DataFlowCacheConfig buildDirectCacheConfig(
            String cacheName, String cacheKeys, String revision, List<String> fields, List<String> primaryKeys) {
        CacheNode cacheNode = new CacheNode();
        cacheNode.setId("cn-" + cacheName);
        cacheNode.setName(cacheName);
        cacheNode.setCacheName(cacheName);
        cacheNode.setCacheKeys(cacheKeys);
        cacheNode.setFields(new ArrayList<>(fields));
        cacheNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        cacheNode.setMaxRows(100_000L);
        cacheNode.setMaxMemory(500);
        cacheNode.setTtl(0L);
        if (revision != null) {
            cacheNode.setCacheKeyRevision(revision);
        }
        DataFlowCacheConfig cfg = new DataFlowCacheConfig(
                cacheKeys, cacheName, "all", 100_000L, 500L, 0L,
                new HashSet<>(fields), null, null, "t1", null, new ArrayList<>(primaryKeys));
        cfg.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        cfg.setCacheNode(cacheNode);
        return cfg;
    }

    private HazelcastTargetPdkCacheNode createDirectCacheNode(
            String cacheName, String cacheKeys, String revision, List<String> fields, List<String> primaryKeys) {
        DataFlowCacheConfig cfg = buildDirectCacheConfig(cacheName, cacheKeys, revision, fields, primaryKeys);
        CacheNode cacheNode = (CacheNode) cfg.getCacheNode();
        TaskDto task = stubMemCacheTaskDto("direct-" + cacheName);
        com.tapdata.tm.commons.dag.DAG dag = com.tapdata.tm.commons.dag.DAG.build(
                new com.tapdata.tm.commons.task.dto.Dag(Collections.emptyList(), List.of(cacheNode)));
        dag.setTaskId(task.getId());
        cacheNode.setDag(dag);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(task);
        org.mockito.Mockito.doReturn(cacheNode).when(ctx).getNode();
        when(ctx.getCacheService()).thenReturn(currentCacheService());

        HazelcastTargetPdkCacheNode node = new HazelcastTargetPdkCacheNode(ctx);
        ReflectionTestUtils.setField(node, "dataFlowCacheConfig", cfg);
        ReflectionTestUtils.setField(node, "obsLogger",
                io.tapdata.observable.logging.ObsLoggerFactory.getInstance().getObsLogger(task));
        return node;
    }

    private static TaskDto stubMemCacheTaskDto(String name) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName(name);
        task.setSyncType(TaskDto.SYNC_TYPE_MEM_CACHE);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        return task;
    }

    private void upsertExtMongoMemCacheTask(String cacheName, String revision) {
        MongoCollection<Document> tasks = harness.externalStorageMongo().collection("Task");
        Document cacheNodeDoc = new Document("catalog", "memCache")
                .append("type", "mem_cache")
                .append("cacheName", cacheName)
                .append("cacheKeyRevision", revision);
        Document taskDoc = new Document("_id", "ext-task-" + cacheName)
                .append("syncType", "mem_cache")
                .append("is_deleted", false)
                .append("dag", new Document("nodes", List.of(cacheNodeDoc)));
        tasks.replaceOne(new Document("_id", "ext-task-" + cacheName), taskDoc,
                new com.mongodb.client.model.ReplaceOptions().upsert(true));
    }

    private static Document extractDocumentIMapPayload(Document rawMongoDoc) {
        Document valueDoc = rawMongoDoc.get("value", Document.class);
        if (valueDoc == null) {
            return null;
        }
        return valueDoc.get(DOCUMENT_IMAP_KEY, Document.class);
    }

    private static void invokeProcessEvents(HazelcastTargetPdkCacheNode node, List<io.tapdata.entity.event.TapEvent> events) {
        try {
            Method m = HazelcastTargetPdkCacheNode.class.getDeclaredMethod("processEvents", List.class);
            m.setAccessible(true);
            m.invoke(node, events);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            if (ite.getCause() instanceof RuntimeException re) {
                throw re;
            }
            if (ite.getCause() instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(ite.getCause());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void invokeValidateCacheKeyRevision(HazelcastTargetPdkCacheNode node, DataFlowCacheConfig cfg) {
        try {
            Method m = HazelcastTargetPdkCacheNode.class.getDeclaredMethod("validateCacheKeyRevision", DataFlowCacheConfig.class);
            m.setAccessible(true);
            m.invoke(node, cfg);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            if (ite.getCause() instanceof RuntimeException re) {
                throw re;
            }
            throw new RuntimeException(ite.getCause());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static CacheInvalidationService invokeAwaitCacheInvalidationService(HazelcastTargetPdkCacheNode node) {
        try {
            Method m = HazelcastTargetPdkCacheNode.class.getDeclaredMethod("awaitCacheInvalidationService");
            m.setAccessible(true);
            return (CacheInvalidationService) m.invoke(node);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            if (ite.getCause() instanceof RuntimeException re) {
                throw re;
            }
            throw new RuntimeException(ite.getCause());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static CacheInvalidationService swapGlobalCacheInvalidationService(CacheInvalidationService replacement) {
        AtomicReference<CacheInvalidationService> ref =
                (AtomicReference<CacheInvalidationService>) ReflectionTestUtils.getField(HazelcastUtil.class, "cacheInvalidationServiceRef");
        assertNotNull(ref);
        return ref.getAndSet(replacement);
    }

    private static List<Field> mongoCacheSourceFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field code = TaskFixture.field("code", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 3);
        Field secret = TaskFixture.field("secret_col", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 4);
        return Arrays.asList(id, code, name, secret);
    }

    private static List<Field> mongoRekeySourceFields() {
        Field id = TaskFixture.field("_id", "STRING", "{\"type\":10,\"bytes\":16777216}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field k1 = TaskFixture.field("k1", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        Field k2 = TaskFixture.field("k2", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 3);
        Field val = TaskFixture.field("val", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 4);
        return Arrays.asList(id, k1, k2, val);
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
