package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hazelcast.core.HazelcastInstance;
import com.tapdata.cache.AbstractCacheGetter;
import com.tapdata.cache.AbstractCacheService;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.ICacheGetter;
import com.tapdata.cache.ICacheStats;
import com.tapdata.cache.ICacheStore;
import com.tapdata.cache.IDataSourceRowsGetter;
import com.tapdata.cache.PdkDataSourceRowsGetter;
import com.tapdata.cache.exception.EncoderCacheNameException;
import com.tapdata.cache.external.ExternalStorageCacheGetter;
import com.tapdata.cache.external.ExternalStorageCacheService;
import com.tapdata.cache.external.ExternalStorageCacheStore;
import com.tapdata.entity.Connections;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.construct.constructImpl.DocumentIMap;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.error.ShareCacheExCode_20;
import io.tapdata.exception.DataFlowException;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-12.5 共享缓存未命中回源回写、先投影再取主键 P0 高危缺陷回归、并发非阻塞、过期释放、
 * TM 失联退避、代次快速失败与 {@link PdkDataSourceRowsGetter} 编解码保真（MongoDB 副本集真库端到端）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#200} 15 条 MongoDB 用例：
 * {@code ENG-10-12}、{@code ENG-12.5-01} ~ {@code ENG-12.5-03}、{@code ENG-12.5-06} ~ {@code ENG-12.5-16}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-12.5 共享缓存回源回写、先投影再取主键 P0 回归、并发隔离与退避淘汰（MongoDB 真库）")
class ShareCacheLookupAndEvictionMongoIT {

    private static final String DEFAULT_EXT_STORAGE_ID = "507f1f77bcf86cd799439011";
    private static final String DOCUMENT_IMAP_KEY = DocumentIMap.class.getName().replaceAll("\\.", "-");
    private static final ObjectMapper JSON = new ObjectMapper();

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
    @DisplayName("ENG-10-12 共享缓存 lookup=true 并发回源、跨缓存不串行阻塞与过期释放旧连接器")
    void eng10_12_concurrentLookupNonBlockingAcrossCachesAndExpiredGetterRelease() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle srcA = harness.mongoSourceWithGate("sc1012_a");
        EngineFeatureHarness.MongoSourceHandle srcB = harness.mongoSourceWithGate("sc1012_b");
        srcA.sourceMongo().collection(srcA.table()).insertOne(new Document("_id", "a1").append("k", "KA").append("val", "VA"));
        srcB.sourceMongo().collection(srcB.table()).insertOne(new Document("_id", "b1").append("k", "KB").append("val", "VB"));

        String cacheA = "sc_1012_a_" + shortId();
        String cacheB = "sc_1012_b_" + shortId();
        DataFlowCacheConfig cfgA = registerSourceAndBuildConfig(srcA, cacheA, "k", List.of("_id", "k", "val"), List.of("_id"),
                buildMongoTapTable(srcA.table(), List.of("_id"), List.of("_id", "k", "val")));
        DataFlowCacheConfig cfgB = registerSourceAndBuildConfig(srcB, cacheB, "k", List.of("_id", "k", "val"), List.of("_id"),
                buildMongoTapTable(srcB.table(), List.of("_id"), List.of("_id", "k", "val")));

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        AtomicLong virtualClock = new AtomicLong(System.currentTimeMillis());
        AtomicInteger releasedOldGetters = new AtomicInteger(0);

        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected long currentTimeMillis() {
                return virtualClock.get();
            }

            @Override
            protected ICacheGetter getCacheGetterInstance(String cacheName, DataFlowCacheConfig cacheConfig, ICacheStore cacheStore) {
                return new ExternalStorageCacheGetter(cacheStore, cacheConfig, operator, hz) {
                    @Override
                    public synchronized void releaseDataSource() {
                        releasedOldGetters.incrementAndGet();
                        super.releaseDataSource();
                    }
                };
            }
        };

        service.registerCache(cfgA);
        service.registerCache(cfgB);
        try {
            // 1. 并发回源回写（跨缓存 A/B 互不阻塞）
            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                Future<Map<String, Object>> fA1 = pool.submit(() -> callQuietly(() -> service.getCache(cacheA, true, "KA")));
                Future<Map<String, Object>> fA2 = pool.submit(() -> callQuietly(() -> service.getCache(cacheA, true, "KA")));
                Future<Map<String, Object>> fB1 = pool.submit(() -> callQuietly(() -> service.getCache(cacheB, true, "KB")));
                Future<Map<String, Object>> fB2 = pool.submit(() -> callQuietly(() -> service.getCache(cacheB, true, "KB")));

                assertEquals("VA", fA1.get(45, TimeUnit.SECONDS).get("val"));
                assertEquals("VA", fA2.get(45, TimeUnit.SECONDS).get("val"));
                assertEquals("VB", fB1.get(45, TimeUnit.SECONDS).get("val"));
                assertEquals("VB", fB2.get(45, TimeUnit.SECONDS).get("val"));
            } finally {
                pool.shutdownNow();
            }

            // 回源回写后，清空源表再冷读 lookup=false 仍命中外存
            srcA.sourceMongo().dropCollection(srcA.table());
            hz.getMap(CacheUtil.CACHE_NAME_PREFIX + cacheA).evictAll();
            Map<String, Object> coldA = service.getCache(cacheA, false, "KA");
            assertNotNull(coldA);
            assertEquals("VA", coldA.get("val"));

            // 2. 推进虚拟时钟超过 300s 触发 getter 过期重建 -> 异步释放旧连接器（TAP-13150）
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(305));
            Map<String, Object> afterExpire = service.getCache(cacheA, false, "KA");
            assertNotNull(afterExpire);
            assertEquals("VA", afterExpire.get("val"));
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> releasedOldGetters.get() >= 1,
                    "TAP-13150: getter 满 300s 重建后必须异步释放旧 getter 的回源连接器");

            // 3. 查不存在缓存时 30s 负缓存退避不打穿 TM
            String absent = "sc_absent_1012_" + shortId();
            assertThrows(RuntimeException.class, () -> service.getCache(absent, false, "X"));
            assertThrows(RuntimeException.class, () -> service.getCache(absent, false, "X"));
        } finally {
            service.destroy(cacheA);
            service.destroy(cacheB);
        }
    }

    @Test
    @DisplayName("ENG-12.5-01 getAndSetCacheArray 先投影再取主键导致同查找键多行覆盖缺陷回归（v3.3 P0）")
    void eng12_5_01_projectBeforeGetPkOverwritesMultiRowsWithSameLookupKeyP0() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_p0_arr");
        String table = src.table();
        String cacheName = "sc_p0_arr_" + shortId();
        String extColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + cacheName;

        // 同查找键 k="grp" 存在两条不同主键 id="p1", id="p2" 的源行
        src.sourceMongo().collection(table).insertMany(List.of(
                new Document("_id", "p1").append("id", "p1").append("k", "grp").append("val", "row_one"),
                new Document("_id", "p2").append("id", "p2").append("k", "grp").append("val", "row_two")
        ));

        // 投影 fields 故意排除主键 id（仅含 k, val），primaryKeys=["id"]
        TapTable tapTable = buildMongoTapTable(table, List.of("id"), List.of("_id", "id", "k", "val"));
        DataFlowCacheConfig cfg = registerSourceAndBuildConfig(
                src, cacheName, "k", List.of("k", "val"), List.of("id"), tapTable);

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ExternalStorageCacheService service = new ExternalStorageCacheService(
                hz, harness.runtime().getBean(ClientMongoOperator.class));
        service.registerCache(cfg);
        try {
            // 首次 lookup=true 回源返回 2 行，但写入外存前先投影丢了 id
            List<Map<String, Object>> firstRead = service.getAndSetCacheArray(cacheName, true, "grp");
            assertEquals(2, firstRead.size(), "首次 lookup=true 回源应返回源表全部 2 行");

            // 驱逐内存后二次冷读 + 旁路直查真实 MongoDB 外存
            hz.getMap(CacheUtil.CACHE_NAME_PREFIX + cacheName).evictAll();
            List<Map<String, Object>> secondRead = service.getAndSetCacheArray(cacheName, false, "grp");
            Document extDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", "grp-")).first();
            Document payload = extDoc != null ? extractDocumentIMapPayload(extDoc) : null;

            // v3.3 P0 缺陷锁定（ENG-DEF-78）：修复后先用未投影行取主键再投影写入，二次冷读返回完整 2 行且外存无 "null-" 覆盖
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#200/ENG-DEF-78",
                    "AbstractCacheGetter.java:90 先调 projectFields 裁掉主键列，再由 ExternalStorageCacheStore.java:54 调 CacheUtil.getPk 全得 \"null-\" 互相覆盖，导致同查找键多行在二次读丢失仅剩 1 行",
                    "ENG-DEF-78 先投影再取主键多行覆盖",
                    () -> assertAll(
                            () -> assertEquals(2, secondRead.size(),
                                    "ENG-DEF-78 先投影再取主键多行覆盖: 二次冷读必须保留完整 2 行，实际=" + secondRead),
                            () -> assertNotNull(payload, "ENG-DEF-78 先投影再取主键多行覆盖: 外存文档载荷不可为空"),
                            () -> assertEquals(2, payload.size(),
                                    "ENG-DEF-78 先投影再取主键多行覆盖: 外存文档必须按真实主键存储 2 条独立记录，实际 keys=" + payload.keySet()),
                            () -> assertFalse(payload.containsKey("null-"),
                                    "ENG-DEF-78 先投影再取主键多行覆盖: 外存不得出现 \"null-\" 污染键，实际 keys=" + payload.keySet())
                    ));
        } finally {
            service.destroy(cacheName);
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @DisplayName("ENG-12.5-02 getAndSetCache 投影排除复合主键部分列退化覆盖与首/二次返回行不一致（v3.3 P0）")
    void eng12_5_02_compositePkPartialProjectionDegradationAndFirstVsSecondReadMismatchP0() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_p0_comp");
        String table = src.table();
        String cacheName = "sc_p0_comp_" + shortId();
        String extColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + cacheName;

        // 复合主键 (p1, p2)，同查找键 k="grp" 两行仅 p2 不同
        src.sourceMongo().collection(table).insertMany(List.of(
                new Document("_id", "c1").append("p1", "A").append("p2", "1").append("k", "grp").append("val", "first_row"),
                new Document("_id", "c2").append("p1", "A").append("p2", "2").append("k", "grp").append("val", "second_row")
        ));

        // 投影仅保留 p1，刻意排除复合主键列 p2
        TapTable tapTable = buildMongoTapTable(table, List.of("p1", "p2"), List.of("_id", "p1", "p2", "k", "val"));
        DataFlowCacheConfig cfg = registerSourceAndBuildConfig(
                src, cacheName, "k", List.of("k", "p1", "val"), List.of("p1", "p2"), tapTable);

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ExternalStorageCacheService service = new ExternalStorageCacheService(
                hz, harness.runtime().getBean(ClientMongoOperator.class));
        service.registerCache(cfg);
        try {
            Map<String, Object> firstSingle = service.getAndSetCache(cacheName, true, "grp");
            assertNotNull(firstSingle);

            hz.getMap(CacheUtil.CACHE_NAME_PREFIX + cacheName).evictAll();
            List<Map<String, Object>> secondArray = service.getAndSetCacheArray(cacheName, false, "grp");
            Document extDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", "grp-")).first();
            Document payload = extDoc != null ? extractDocumentIMapPayload(extDoc) : null;

            // 同时在完整主键场景下观察 getAndSetCache:77 (rows.get(size-1)) vs ExternalStorageCacheGetter:68 (findFirst()) 一致性
            String fullPkCache = "sc_p0_order_" + shortId();
            String fullPkExtColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + fullPkCache;
            DataFlowCacheConfig fullPkCfg = registerSourceAndBuildConfig(
                    src, fullPkCache, "k", List.of("k", "p1", "p2", "val"), List.of("p1", "p2"), tapTable);
            service.registerCache(fullPkCfg);
            Map<String, Object> fullFirst;
            Map<String, Object> fullSecond;
            try {
                fullFirst = service.getAndSetCache(fullPkCache, true, "grp");
                hz.getMap(CacheUtil.CACHE_NAME_PREFIX + fullPkCache).evictAll();
                fullSecond = service.getAndSetCache(fullPkCache, false, "grp");
            } finally {
                service.destroy(fullPkCache);
                harness.externalStorageMongo().dropCollection(fullPkExtColl);
            }

            // v3.3 P0 缺陷锁定（ENG-DEF-79）
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#200/ENG-DEF-79",
                    "复合主键 (p1,p2) 仅投影 p1 时，先投影再取主键退化为 \"A-null-\" 互相覆盖仅剩 1 行；且 getAndSetCache:77 取末行与二次读 findFirst() 语义不一致",
                    "ENG-DEF-79 复合主键部分投影覆盖与首二次读不一致",
                    () -> assertAll(
                            () -> assertEquals(2, secondArray.size(),
                                    "ENG-DEF-79 复合主键部分投影覆盖与首二次读不一致: 二次读必须保留完整 2 行，实际=" + secondArray),
                            () -> assertNotNull(payload),
                            () -> assertFalse(payload.containsKey("A-null-"),
                                    "ENG-DEF-79 复合主键部分投影覆盖与首二次读不一致: 外存不得退化为 A-null- 覆盖键，实际 keys=" + payload.keySet()),
                            () -> assertEquals(fullFirst.get("val"), fullSecond.get("val"),
                                    "ENG-DEF-79 复合主键部分投影覆盖与首二次读不一致: 完整主键场景下首次 getAndSetCache 与二次读返回行必须一致，first="
                                            + fullFirst + ", second=" + fullSecond)
                    ));
        } finally {
            service.destroy(cacheName);
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @DisplayName("ENG-12.5-03 投影显式保留完整主键列时同查找键多行回源与二次读零覆盖（v3.3 P0 正向对照）")
    void eng12_5_03_projectionIncludingFullPrimaryKeysPreservesAllMultiRowsWithoutOverwrite() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_p0_ok");
        String table = src.table();
        String cacheName = "sc_p0_ok_" + shortId();
        String extColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + cacheName;

        src.sourceMongo().collection(table).insertMany(List.of(
                new Document("_id", "p1").append("id", "p1").append("k", "grp").append("val", "row_one"),
                new Document("_id", "p2").append("id", "p2").append("k", "grp").append("val", "row_two")
        ));

        // 正向对照：投影显式包含全部主键列 id
        TapTable tapTable = buildMongoTapTable(table, List.of("id"), List.of("_id", "id", "k", "val"));
        DataFlowCacheConfig cfg = registerSourceAndBuildConfig(
                src, cacheName, "k", List.of("id", "k", "val"), List.of("id"), tapTable);

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ExternalStorageCacheService service = new ExternalStorageCacheService(
                hz, harness.runtime().getBean(ClientMongoOperator.class));
        service.registerCache(cfg);
        try {
            List<Map<String, Object>> firstRead = service.getAndSetCacheArray(cacheName, true, "grp");
            assertEquals(2, firstRead.size(), "首次 lookup=true 必须返回完整 2 行");

            hz.getMap(CacheUtil.CACHE_NAME_PREFIX + cacheName).evictAll();
            List<Map<String, Object>> secondRead = service.getAndSetCacheArray(cacheName, false, "grp");
            assertEquals(2, secondRead.size(), "投影包含完整主键列时，二次冷读必须返回完整 2 行，零覆盖");

            Set<Object> vals = new HashSet<>();
            secondRead.forEach(r -> vals.add(r.get("val")));
            assertEquals(Set.of("row_one", "row_two"), vals);

            Document extDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", "grp-")).first();
            assertNotNull(extDoc);
            Document payload = extractDocumentIMapPayload(extDoc);
            assertEquals(Set.of("p1-", "p2-"), payload.keySet(),
                    "旁路查外存必须分别以真实主键 p1-、p2- 分键存储，零 null- 污染键");
        } finally {
            service.destroy(cacheName);
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @DisplayName("ENG-12.5-06 getCache 未命中回源双计 miss 统计缺陷与 getCacheItem 默认值语义")
    void eng12_5_06_getCacheMissDoubleCountingDefectAndGetCacheItemDefaultSemantics() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_stats");
        String table = src.table();
        String cacheName = "sc_stats_" + shortId();
        String extColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + cacheName;

        src.sourceMongo().collection(table).insertOne(
                new Document("_id", "s1").append("k", "K1").append("val", "hello"));

        TapTable tapTable = buildMongoTapTable(table, List.of("_id"), List.of("_id", "k", "val"));
        DataFlowCacheConfig cfg = registerSourceAndBuildConfig(
                src, cacheName, "k", List.of("_id", "k", "val"), List.of("_id"), tapTable);

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        ExternalStorageCacheStore store = new ExternalStorageCacheStore(cfg, hz);
        ExternalStorageCacheGetter getter = new ExternalStorageCacheGetter(store, cfg, operator, hz);

        AtomicInteger hitCount = new AtomicInteger(0);
        AtomicInteger missCount = new AtomicInteger(0);
        ICacheStats spyStats = new com.tapdata.cache.external.ExternalStorageCacheStats() {
            @Override
            public void hitRateStats(String name, boolean hit) {
                if (hit) hitCount.incrementAndGet();
                else missCount.incrementAndGet();
                super.hitRateStats(name, hit);
            }
        };
        ReflectionTestUtils.setField(getter, "cacheStats", spyStats);

        try {
            // 1. 单次 getCache(lookup=true) 未命中回源命中源表：仅应计 1 次 miss
            Map<String, Object> row = getter.getCache(cacheName, true, "K1");
            assertNotNull(row);
            assertEquals("hello", row.get("val"));
            int observedMissAfterSingleLookup = missCount.get();

            // 2. getCacheItem 默认值语义：命中行含字段返回真实值；命中行缺目标字段返回 defaultValue；查无行返回 defaultValue
            assertEquals("hello", getter.getCacheItem(cacheName, "val", "DEF", "K1"));
            assertEquals("DEF_FIELD", getter.getCacheItem(cacheName, "non_existent_field", "DEF_FIELD", "K1"),
                    "getCacheItem 命中行但无目标字段时必须严格返回 defaultValue");
            assertEquals("DEF_ROW", getter.getCacheItem(cacheName, "val", "DEF_ROW", "NO_SUCH_KEY"),
                    "getCacheItem 查无行时必须严格返回 defaultValue");

            // 源码实证缺陷（ENG-DEF-80）：AbstractCacheGetter:55 与 getAndSetCache:78 各调一次 hitRateStats(name, false) 致单次 miss 被双计
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#200/ENG-DEF-80",
                    "AbstractCacheGetter.java:54-55 调用 getAndSetCache(内部 L78 已计 1 次 miss)后又在 L55 再次调用 hitRateStats(cacheName, false)，导致单次未命中回源被双计 miss",
                    "ENG-DEF-80 getCache 单次未命中双计 miss",
                    () -> assertEquals(1, observedMissAfterSingleLookup,
                            "ENG-DEF-80 getCache 单次未命中双计 miss: 单次未命中回源应精确计数 1 次 miss，实际="
                                    + observedMissAfterSingleLookup));
        } finally {
            getter.close();
            store.destroy();
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @DisplayName("ENG-12.5-07 getSourceRows 在途引用计数保护：被淘汰 getter 须待最后回源完成才关连接器")
    void eng12_5_07_inFlightDataSourceLookupRefCountDefersCloseUntilLastLookupFinishes() throws Exception {
        String cacheName = "sc_refcnt_" + shortId();
        DataFlowCacheConfig cfg = buildSimpleDirectConfig(cacheName, "k", List.of("_id", "k"), List.of("_id"));
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        ExternalStorageCacheStore store = new ExternalStorageCacheStore(cfg, hz);

        CountDownLatch twoEntered = new CountDownLatch(2);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        AtomicInteger callSeq = new AtomicInteger(0);
        AtomicInteger closeCount = new AtomicInteger(0);

        IDataSourceRowsGetter controlledRowsGetter = new IDataSourceRowsGetter() {
            @Override
            public List<Map<String, Object>> getRows(Object[] cacheKeys) {
                int idx = callSeq.incrementAndGet();
                twoEntered.countDown();
                try {
                    if (idx == 1) {
                        releaseFirst.await(15, TimeUnit.SECONDS);
                    } else {
                        releaseSecond.await(15, TimeUnit.SECONDS);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return List.of(Map.of("_id", "r" + idx, "k", "K"));
            }

            @Override
            public void close() {
                closeCount.incrementAndGet();
            }
        };

        ExternalStorageCacheGetter getter = new ExternalStorageCacheGetter(store, cfg, operator, hz) {
            @Override
            public synchronized IDataSourceRowsGetter getDataSourceRowsGetter() {
                if (dataSourceRowsGetter == null) {
                    this.dataSourceRowsGetter = controlledRowsGetter;
                }
                return dataSourceRowsGetter;
            }
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<List<Map<String, Object>>> f1 = pool.submit(() -> callQuietly(() -> getter.getAndSetCacheArray(cacheName, true, "K1")));
            Future<List<Map<String, Object>>> f2 = pool.submit(() -> callQuietly(() -> getter.getAndSetCacheArray(cacheName, true, "K2")));
            assertTrue(twoEntered.await(10, TimeUnit.SECONDS), "2 个并发回源线程必须同时进入 rowsGetter.getRows");

            // 第 3 线程（淘汰重建线程）触发 releaseDataSource()：2 个在途回源未结束，严禁提前关闭连接器
            getter.releaseDataSource();
            assertEquals(0, closeCount.get(), "尚有 2 个在途回源时严禁调用 rowsGetter.close()");

            // 放行第 1 个回源，仍有 1 个在途 -> 依然严禁关闭
            releaseFirst.countDown();
            f1.get(10, TimeUnit.SECONDS);
            assertEquals(0, closeCount.get(), "尚余 1 个在途回源时严禁提前调用 rowsGetter.close()");

            // 放行最后 1 个回源 -> dataSourceLookups 归 0，精确调用 close() 1 次
            releaseSecond.countDown();
            f2.get(10, TimeUnit.SECONDS);
            assertEquals(1, closeCount.get(), "最后一个在途回源结束后必须精确调用 1 次 rowsGetter.close()");
        } finally {
            releaseFirst.countDown();
            releaseSecond.countDown();
            pool.shutdownNow();
            store.destroy();
        }
    }

    @Test
    @DisplayName("ENG-12.5-08 releaseExpiredGetter 严禁调 close() 防误毁共用外存与线程池拒绝容错")
    void eng12_5_08_releaseExpiredGetterCallsReleaseDataSourceNeverCloseAndHandlesRejection() throws Throwable {
        String cacheName = "sc_expire_noclose_" + shortId();
        String mapName = CacheUtil.CACHE_NAME_PREFIX + cacheName;
        String extColl = "ExternalStorage_" + mapName;
        DataFlowCacheConfig cfg = buildSimpleDirectConfig(cacheName, "k", List.of("_id", "k", "val"), List.of("_id"));

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        AtomicLong virtualClock = new AtomicLong(System.currentTimeMillis());
        AtomicInteger releaseDsCalls = new AtomicInteger(0);
        AtomicInteger closeCalls = new AtomicInteger(0);
        AtomicBoolean rejectReleaseExecutor = new AtomicBoolean(false);
        ExecutorService releasePool = Executors.newSingleThreadExecutor();

        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected long currentTimeMillis() {
                return virtualClock.get();
            }

            @Override
            protected DataFlowCacheConfig loadConfigFromTm(String name) {
                return cacheName.equals(name) ? cfg : super.loadConfigFromTm(name);
            }

            @Override
            protected Executor getCacheGetterReleaseExecutor() {
                return cmd -> {
                    if (rejectReleaseExecutor.get()) {
                        throw new RejectedExecutionException("simulated release pool saturation");
                    }
                    releasePool.execute(cmd);
                };
            }

            @Override
            protected ICacheGetter getCacheGetterInstance(String name, DataFlowCacheConfig config, ICacheStore store) {
                return new ExternalStorageCacheGetter(store, config, operator, hz) {
                    @Override
                    public synchronized void releaseDataSource() {
                        releaseDsCalls.incrementAndGet();
                        super.releaseDataSource();
                    }

                    @Override
                    public void close() {
                        closeCalls.incrementAndGet();
                        super.close();
                    }
                };
            }
        };

        service.registerCache(cfg);
        try {
            service.cacheRow(cacheName, CacheUtil.cacheKey("K1"), List.of(Map.of("_id", "1", "k", "K1", "val", "preserved")));
            assertEquals("preserved", service.getCache(cacheName, false, "K1").get("val"));

            // 1. 满 300s 过期替换：只异步调 releaseDataSource()，绝不调 close()，共用 MongoDB 外存完好无损
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(301));
            Map<String, Object> afterFirstExpire = service.getCache(cacheName, false, "K1");
            assertEquals("preserved", afterFirstExpire.get("val"));
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> releaseDsCalls.get() == 1,
                    "过期替换必须异步调用旧 getter 的 releaseDataSource()");
            assertEquals(0, closeCalls.get(), "releaseExpiredGetter 严禁调用 close() 误毁新旧 getter 共用外存");
            assertTrue(harness.externalStorageMongo().count(extColl) >= 1L,
                    "旁路查 MongoDB 外存集合数据必须完好无损");

            // 2. 释放线程池抛出 RejectedExecutionException 时仅打 warn，绝不中断业务读请求
            rejectReleaseExecutor.set(true);
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(301));
            Map<String, Object> underRejection = service.getCache(cacheName, false, "K1");
            assertNotNull(underRejection);
            assertEquals("preserved", underRejection.get("val"),
                    "释放线程池拒绝提交时不得影响业务读请求正常返回");
        } finally {
            releasePool.shutdownNow();
            service.destroy(cacheName);
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    @Test
    @DisplayName("ENG-12.5-09 配置满 600s 刷新遇 TM 故障：保留旧配置、退避一个 TTL 与并发读不阻塞")
    void eng12_5_09_configRefreshAt600sOnTmFailureRetainsOldBacksOffAndDoesNotBlockConcurrentReaders() throws Exception {
        String cacheName = "sc_cfg_backoff_" + shortId();
        DataFlowCacheConfig initialCfg = buildSimpleDirectConfig(cacheName, "k", List.of("_id", "k"), List.of("_id"));

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        AtomicLong virtualClock = new AtomicLong(System.currentTimeMillis());
        AtomicInteger tmLoadCalls = new AtomicInteger(0);
        CountDownLatch tmRefreshEntered = new CountDownLatch(1);
        CountDownLatch releaseTmFailure = new CountDownLatch(1);

        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected long currentTimeMillis() {
                return virtualClock.get();
            }

            @Override
            protected DataFlowCacheConfig loadConfigFromTm(String name) {
                tmLoadCalls.incrementAndGet();
                tmRefreshEntered.countDown();
                try {
                    releaseTmFailure.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new RuntimeException("simulated TM unavailable during 600s config refresh");
            }
        };

        service.registerCache(initialCfg);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            // 推进时钟满 600s 触发过期刷新
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(601));
            Future<DataFlowCacheConfig> refreshingReader = pool.submit(() -> service.getConfig(cacheName));
            assertTrue(tmRefreshEntered.await(10, TimeUnit.SECONDS), "过期读者应发起 TM 刷新");

            // 并发第二读者发现 existing != null && cached != null，必须不阻塞直接返回旧配置
            long t0 = System.nanoTime();
            DataFlowCacheConfig concurrentResult = service.getConfig(cacheName);
            long concurrentMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            assertNotNull(concurrentResult, "并发读者在刷配置窗口内必须立即拿到旧配置");
            assertEquals(cacheName, concurrentResult.getCacheName());
            assertTrue(concurrentMs < 2_000L, "并发读者绝不得被刷新线程的 TM 请求阻塞，实际=" + concurrentMs + "ms");

            // 放行 TM 故障：刷新线程同样保留旧配置继续服务
            releaseTmFailure.countDown();
            DataFlowCacheConfig afterFailure = refreshingReader.get(10, TimeUnit.SECONDS);
            assertNotNull(afterFailure, "TM 刷新失败时必须保留旧配置继续服务");
            assertEquals(1, tmLoadCalls.get());

            // 退避一个 TTL（600s 内再次读取不再穿透 TM）
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(120));
            assertNotNull(service.getConfig(cacheName));
            assertEquals(1, tmLoadCalls.get(), "before.lastAttempt 刷新后在 600s 退避窗口内不得重复穿透 TM");
        } finally {
            releaseTmFailure.countDown();
            pool.shutdownNow();
            service.destroy(cacheName);
        }
    }

    @Test
    @DisplayName("ENG-12.5-10 waitCacheNodeCompletedInitialIfNeed 单飞回补与不存在缓存 30s 负缓存恢复")
    void eng12_5_10_singleFlightInitBackfillAnd30sNegativeCacheRecovery() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_neg30");
        src.sourceMongo().collection(src.table()).insertOne(new Document("_id", "n1").append("k", "K1").append("val", "recovered_v1"));
        String cacheName = "sc_neg30_" + shortId();

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        AtomicLong virtualClock = new AtomicLong(System.currentTimeMillis());
        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected long currentTimeMillis() {
                return virtualClock.get();
            }
        };

        AtomicInteger tmByCacheNameHits = new AtomicInteger(0);
        AtomicBoolean cacheNowExistsInTm = new AtomicBoolean(false);
        TaskDto recoverableTask = buildMemCacheTaskDtoForTm(src, cacheName, "k", List.of("_id", "k", "val"));
        registerSourceAndBuildConfig(src, cacheName, "k", List.of("_id", "k", "val"), List.of("_id"),
                buildMongoTapTable(src.table(), List.of("_id"), List.of("_id", "k", "val")));
        String taskJson = JSON.writeValueAsString(Map.of("code", "ok", "data", harness.runtime().toMap(recoverableTask)));

        CountDownLatch firstHitEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstHit = new CountDownLatch(1);
        try {
            harness.tm().registerCustomEndpoint("GET", "Task/byCacheName/" + cacheName, (m, r, q, body) -> {
                int hit = tmByCacheNameHits.incrementAndGet();
                if (!cacheNowExistsInTm.get()) {
                    if (hit == 1) {
                        firstHitEntered.countDown();
                        try {
                            releaseFirstHit.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return "{\"code\":\"ok\",\"data\":null}".getBytes(StandardCharsets.UTF_8);
                }
                return taskJson.getBytes(StandardCharsets.UTF_8);
            });

            // 1. 4 线程并发查不存在的缓存 -> cacheInitializations 单飞防惊群，并抛 "cache not exist"
            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                List<Future<Throwable>> futures = new ArrayList<>();
                for (int i = 0; i < 4; i++) {
                    futures.add(pool.submit(() -> {
                        try {
                            service.getCache(cacheName, false, "K1");
                            return null;
                        } catch (Throwable t) {
                            return t;
                        }
                    }));
                }
                assertTrue(firstHitEntered.await(10, TimeUnit.SECONDS));
                releaseFirstHit.countDown();
                for (Future<Throwable> f : futures) {
                    Throwable t = f.get(15, TimeUnit.SECONDS);
                    assertNotNull(t, "不存在缓存必须抛异常");
                    assertTrue(t.getMessage() != null && t.getMessage().contains("cache not exist"),
                            "异常消息必须含 cache not exist，实际=" + t.getMessage());
                }
            } finally {
                releaseFirstHit.countDown();
                pool.shutdownNow();
            }
            int hitsAfterMissBurst = tmByCacheNameHits.get();
            assertTrue(hitsAfterMissBurst <= 2,
                    "单飞机制下 4 并发读不存在缓存对 TM /byCacheName/ 请求必须被折叠（getConfig 1 次 + cacheInitializations 单飞），实际=" + hitsAfterMissBurst);

            // 2. 30s 负缓存期内再次读取直接抛 "cache not exist" 不再穿透 TM
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(15));
            RuntimeException cachedMissEx = assertThrows(RuntimeException.class,
                    () -> service.getCache(cacheName, false, "K1"));
            assertTrue(cachedMissEx.getMessage().contains("cache not exist"));
            assertEquals(hitsAfterMissBurst, tmByCacheNameHits.get(),
                    "30s 负缓存期内严禁再次穿透访问 TM /byCacheName/");

            // 3. 超过 30s 且 TM 恢复返回该缓存任务 -> 重新加载成功并可回源读取真实数据
            cacheNowExistsInTm.set(true);
            virtualClock.addAndGet(TimeUnit.SECONDS.toMillis(20));
            Map<String, Object> recovered = service.getCache(cacheName, true, "K1");
            assertNotNull(recovered, "30s 负缓存期满且 TM 恢复后必须重新加载成功并命中源表数据");
            assertEquals("recovered_v1", recovered.get("val"));
        } finally {
            harness.tm().clearCustomEndpoints();
            service.destroy(cacheName);
        }
    }

    @Test
    @DisplayName("ENG-12.5-11 withCacheGetter / withCacheStore 代次连续变更 5 次快速失败")
    void eng12_5_11_repeatedGenerationChangesFailFastAfter5Attempts() {
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        // 1. getGenerationAwareCacheGetter 连续 5 次代次变更快速失败
        String cacheA = "sc_gen_getter_" + shortId();
        DataFlowCacheConfig cfgA = buildSimpleDirectConfig(cacheA, "k", List.of("_id", "k"), List.of("_id"));
        AtomicInteger genA = new AtomicInteger(0);
        AtomicBoolean oscillateA = new AtomicBoolean(false);
        ExternalStorageCacheService svcGetterOsc = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected String sharedCacheGeneration(String cacheName) {
                if (oscillateA.get() && cacheA.equals(cacheName)) {
                    return "active:gen-" + genA.incrementAndGet();
                }
                return super.sharedCacheGeneration(cacheName);
            }
        };
        svcGetterOsc.registerCache(cfgA);
        oscillateA.set(true);
        IllegalStateException exGetterCreate = assertThrows(IllegalStateException.class,
                () -> svcGetterOsc.getCache(cacheA, false, "k1"));
        assertTrue(exGetterCreate.getMessage().contains("changed repeatedly"),
                "连续 5 次代次变更必须快速失败不死循环，实际=" + exGetterCreate.getMessage());

        // 2. withCacheGetter 在读取锁内发现代次连续变化 5 次快速失败
        String cacheB = "sc_gen_read_" + shortId();
        DataFlowCacheConfig cfgB = buildSimpleDirectConfig(cacheB, "k", List.of("_id", "k"), List.of("_id"));
        AtomicInteger readCheckSeq = new AtomicInteger(0);
        ExternalStorageCacheService svcReadOsc = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected String sharedCacheGeneration(String cacheName) {
                if (cacheB.equals(cacheName)) {
                    int n = readCheckSeq.incrementAndGet();
                    // 仅在 readLock 校验（withCacheGetter）时切变代次
                    if (n > 2 && n % 2 == 0) {
                        return "active:drift-" + n;
                    }
                    return "active:base";
                }
                return super.sharedCacheGeneration(cacheName);
            }
        };
        svcReadOsc.registerCache(cfgB);
        IllegalStateException exRead = assertThrows(IllegalStateException.class,
                () -> svcReadOsc.getCache(cacheB, false, "k1"));
        assertTrue(exRead.getMessage().contains("changed repeatedly"),
                "withCacheGetter 代次连续抖动 5 次必须快速失败，实际=" + exRead.getMessage());

        // 3. withCacheStore 写入时连续 5 次代次变更快速失败
        String cacheC = "sc_gen_write_" + shortId();
        DataFlowCacheConfig cfgC = buildSimpleDirectConfig(cacheC, "k", List.of("_id", "k"), List.of("_id"));
        AtomicInteger genC = new AtomicInteger(0);
        AtomicBoolean oscillateC = new AtomicBoolean(false);
        ExternalStorageCacheService svcWriteOsc = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected String sharedCacheGeneration(String cacheName) {
                if (oscillateC.get() && cacheC.equals(cacheName)) {
                    return "active:write-" + genC.incrementAndGet();
                }
                return super.sharedCacheGeneration(cacheName);
            }
        };
        svcWriteOsc.registerCache(cfgC);
        oscillateC.set(true);
        IllegalStateException exWrite = assertThrows(IllegalStateException.class,
                () -> svcWriteOsc.cacheRow(cacheC, "k1-", List.of(Map.of("_id", "1", "k", "k1"))));
        assertTrue(exWrite.getMessage().contains("changed repeatedly"),
                "withCacheStore 代次连续变更 5 次必须快速失败，实际=" + exWrite.getMessage());
    }

    @Test
    @DisplayName("ENG-12.5-12 PdkDataSourceRowsGetter 缺参补 null、编解码往返保真与 releaseAssociateId")
    void eng12_5_12_pdkDataSourceRowsGetterNullPaddingCodecRoundTripAndReleaseAssociateId() {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_pdk_rows");
        String table = src.table();
        Date sampleDate = new Date(1766000000000L);
        src.sourceMongo().collection(table).insertMany(List.of(
                new Document("_id", "r1").append("k1", "A").append("k2", null).append("num", 42).append("ts", sampleDate),
                new Document("_id", "r2").append("k1", "A").append("k2", "B").append("num", 99).append("ts", sampleDate)
        ));

        TapTable tapTable = new TapTable(table);
        TapField fId = new TapField("_id", "STRING").tapType(new TapString().bytes(16777216L)).primaryKeyPos(1).nullable(false);
        fId.setPrimaryKey(true);
        tapTable.add(fId);
        tapTable.add(new TapField("k1", "STRING").tapType(new TapString().bytes(16777216L)).nullable(true));
        tapTable.add(new TapField("k2", "STRING").tapType(new TapString().bytes(16777216L)).nullable(true));
        tapTable.add(new TapField("num", "INT32").tapType(new TapNumber()
                .minValue(BigDecimal.valueOf(Integer.MIN_VALUE)).maxValue(BigDecimal.valueOf(Integer.MAX_VALUE))).nullable(true));
        tapTable.add(new TapField("ts", "DATE_TIME").tapType(new TapDateTime().fraction(3)).nullable(true));

        String cacheName = "sc_pdk_getter_" + shortId();
        DataFlowCacheConfig cfg = registerSourceAndBuildConfig(
                src, cacheName, "k1,k2", List.of("_id", "k1", "k2", "num", "ts"), List.of("_id"), tapTable);

        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        PdkDataSourceRowsGetter rowsGetter = new PdkDataSourceRowsGetter(cfg, operator, hz);
        String associateId = (String) ReflectionTestUtils.getField(rowsGetter, "associateId");
        assertNotNull(associateId);
        try {
            // 1. 仅传 1 个参数（少于 cacheKeys="k1,k2" 的 2 列）：缺失第 2 列补 null，只命中 k1="A" && k2=null 的 r1
            List<Map<String, Object>> matchedNullPad = rowsGetter.getRows(new Object[]{"A"});
            assertNotNull(matchedNullPad);
            assertEquals(1, matchedNullPad.size(),
                    "缺参补 null 构造 match(k1='A', k2=null) 必须仅命中 r1，不得混入 k2='B' 的 r2，实际=" + matchedNullPad);
            Map<String, Object> r1 = matchedNullPad.get(0);
            assertEquals("r1", r1.get("_id"));
            assertEquals(42, ((Number) r1.get("num")).intValue(), "编解码往返后数值字段必须保真");
            assertNotNull(r1.get("ts"), "编解码往返后时间字段必须还原非空");

            // 2. 传完整 2 个参数命中 r2
            List<Map<String, Object>> matchedFull = rowsGetter.getRows(new Object[]{"A", "B"});
            assertNotNull(matchedFull);
            assertEquals(1, matchedFull.size());
            assertEquals("r2", matchedFull.get(0).get("_id"));
            assertEquals(99, ((Number) matchedFull.get(0).get("num")).intValue());
        } finally {
            // 3. close() 执行 PDKMethod.STOP 并释放 associateId
            rowsGetter.close();
        }
        // 验证 close() 后经 PDKIntegration.releaseAssociateId 彻底释放连接器 associateId 绑定
        String connectorMem = String.valueOf(
                io.tapdata.pdk.core.connector.TapConnectorManager.getInstance().memory(null, "detail"));
        assertFalse(connectorMem.contains(associateId),
                "close() 后 TapConnectorManager 不得再保留 associateId=" + associateId + " 绑定");
    }

    @Test
    @DisplayName("ENG-12.5-13 AbstractCacheGetter#getDataSourceRowsGetter 非 MongoDB 源吞异常致 NPE 缺陷探测")
    void eng12_5_13_baseAbstractCacheGetterSwallowsNonMongoExceptionCausingNpeVsExternalGetterSuccess() throws Throwable {
        // 1. 基类默认 getDataSourceRowsGetter() + 非 MongoDB 源（mysql）：第 150 行抛 DataFlowException 被 152 行吞掉返回 null -> getSourceRows:131 触发 NPE
        Connections mysqlConn = new Connections();
        mysqlConn.setId(harness.newObjectIdHex());
        mysqlConn.setName("non-mongo-mysql");
        mysqlConn.setDatabase_type("mysql");
        DataFlowCacheConfig mysqlCfg = new DataFlowCacheConfig(
                "k", "sc_non_mongo_" + shortId(), "all", 100L, 64L, 0L,
                Set.of("_id", "k"), mysqlConn, null, "t_mysql", null, List.of("_id"));

        AbstractCacheGetter baseGetter = new AbstractCacheGetter(
                mysqlCfg, null, new com.tapdata.cache.external.ExternalStorageCacheStats(), null) {
            @Override
            protected List<Map<String, Object>> getRecordList(String cacheName, Object... cacheKeys) {
                return Collections.emptyList();
            }

            @Override
            protected Map<String, Object> getRecord(String cacheName, Object... cacheKeys) {
                return null;
            }
        };

        IDataSourceRowsGetter returnedRowsGetter = baseGetter.getDataSourceRowsGetter();
        Throwable lookupThrowable = null;
        try {
            baseGetter.getAndSetCacheArray(mysqlCfg.getCacheName(), true, "K1");
        } catch (Throwable t) {
            lookupThrowable = t;
        }
        Throwable finalLookupThrowable = lookupThrowable;

        // 源码实证缺陷（ENG-DEF-81）：非 MongoDB 源被吞异常返回 null 导致裸 NullPointerException
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#200/ENG-DEF-81",
                "AbstractCacheGetter.java:150-161 对非 MongoDB 源抛 DataFlowException 后被 catch 吞掉返回 null，导致 getSourceRows:131 直接触发 NullPointerException",
                "ENG-DEF-81 非 MongoDB 源吞异常致 NPE",
                () -> assertAll(
                        () -> assertFalse(finalLookupThrowable instanceof NullPointerException,
                                "ENG-DEF-81 非 MongoDB 源吞异常致 NPE: 不应抛出裸 NullPointerException，实际=" + finalLookupThrowable),
                        () -> assertTrue(returnedRowsGetter != null || finalLookupThrowable instanceof DataFlowException || finalLookupThrowable == null,
                                "ENG-DEF-81 非 MongoDB 源吞异常致 NPE: 应显式抛 DataFlowException 或安全关闭 lookup")
                ));

        // 2. 对照：ExternalStorageCacheGetter 重写 getDataSourceRowsGetter 走 PdkDataSourceRowsGetter 正常回源
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_ext_ok");
        src.sourceMongo().collection(src.table()).insertOne(new Document("_id", "ok1").append("k", "K1").append("val", "pdk_ok"));
        String okCache = "sc_ext_ok_" + shortId();
        DataFlowCacheConfig okCfg = registerSourceAndBuildConfig(
                src, okCache, "k", List.of("_id", "k", "val"), List.of("_id"),
                buildMongoTapTable(src.table(), List.of("_id"), List.of("_id", "k", "val")));
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ExternalStorageCacheStore okStore = new ExternalStorageCacheStore(okCfg, hz);
        ExternalStorageCacheGetter okGetter = new ExternalStorageCacheGetter(
                okStore, okCfg, harness.runtime().getBean(ClientMongoOperator.class), hz);
        try {
            Map<String, Object> hit = okGetter.getAndSetCache(okCache, true, "K1");
            assertNotNull(hit);
            assertEquals("pdk_ok", hit.get("val"), "ExternalStorageCacheGetter 经 PdkDataSourceRowsGetter 回源应正常返回");
        } finally {
            okGetter.close();
            okStore.destroy();
        }
    }

    @Test
    @DisplayName("ENG-12.5-14 destroy 锁顺序与锁外关闭连接器防阻塞验证（细分 TAP-12865）")
    void eng12_5_14_destroyPerCacheIsolationAndOffLockGetterClosePreventsCrossCacheBlocking() throws Throwable {
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        String cacheA = "sc_12865_a_" + shortId();
        String cacheB = "sc_12865_b_" + shortId();
        String cacheC = "sc_12865_c_" + shortId();

        CountDownLatch storeADestroyEntered = new CountDownLatch(1);
        CountDownLatch releaseStoreADestroy = new CountDownLatch(1);
        CountDownLatch getterACloseEntered = new CountDownLatch(1);
        CountDownLatch releaseGetterAClose = new CountDownLatch(1);

        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator) {
            @Override
            protected ICacheStore createCacheStore(DataFlowCacheConfig config) {
                ICacheStore delegate = super.createCacheStore(config);
                if (!cacheA.equals(config.getCacheName())) {
                    return delegate;
                }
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
                        storeADestroyEntered.countDown();
                        try {
                            releaseStoreADestroy.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        delegate.destroy();
                    }
                };
            }

            @Override
            protected ICacheGetter getCacheGetterInstance(String cacheName, DataFlowCacheConfig config, ICacheStore store) {
                ExternalStorageCacheGetter delegate = new ExternalStorageCacheGetter(store, config, operator, hz);
                if (!cacheA.equals(cacheName)) {
                    return delegate;
                }
                return new ExternalStorageCacheGetter(store, config, operator, hz) {
                    @Override
                    public void close() {
                        getterACloseEntered.countDown();
                        try {
                            releaseGetterAClose.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        super.close();
                    }
                };
            }
        };

        DataFlowCacheConfig cfgA = buildSimpleDirectConfig(cacheA, "k", List.of("_id", "k", "val"), List.of("_id"));
        DataFlowCacheConfig cfgB = buildSimpleDirectConfig(cacheB, "k", List.of("_id", "k", "val"), List.of("_id"));
        DataFlowCacheConfig cfgC = buildSimpleDirectConfig(cacheC, "k", List.of("_id", "k", "val"), List.of("_id"));

        service.registerCache(cfgA);
        service.registerCache(cfgB);
        service.cacheRow(cacheA, CacheUtil.cacheKey("KA"), List.of(Map.of("_id", "1", "k", "KA", "val", "VA")));
        service.cacheRow(cacheB, CacheUtil.cacheKey("KB"), List.of(Map.of("_id", "2", "k", "KB", "val", "VB")));
        // 触发缓存 A 的 getter 创建以便 destroy 走到锁外 getter.close()
        assertEquals("VA", service.getCache(cacheA, false, "KA").get("val"));

        CompletableFuture<Void> destroyA1 = CompletableFuture.runAsync(() -> service.destroy(cacheA));
        CompletableFuture<Void> destroyA2 = null;
        try {
            // 阶段 1：缓存 A 阻塞在 store.destroy() 时，缓存 B 读写与缓存 C 注册均立即完成不排队
            assertTrue(storeADestroyEntered.await(10, TimeUnit.SECONDS));
            long t0 = System.nanoTime();
            assertEquals("VB", service.getCache(cacheB, false, "KB").get("val"),
                    "TAP-12865: 缓存 A 销毁阻塞期间，缓存 B 读取不得被排队挂起");
            service.registerCache(cfgC);
            assertNotNull(service.getConfig(cacheC), "TAP-12865: 缓存 A 销毁阻塞期间，缓存 C 注册不得被阻塞");
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 3_000L);

            // 同缓存 A 并发第二个 destroy 仍在 cacheOperationLock(cacheA).writeLock() 上互斥排队
            CompletableFuture<Void> concurrentDestroyA2 = CompletableFuture.runAsync(() -> service.destroy(cacheA));
            destroyA2 = concurrentDestroyA2;
            ItAssertions.assertRemainsTrue(Duration.ofMillis(300), Duration.ofMillis(50),
                    () -> !concurrentDestroyA2.isDone(),
                    "同一缓存 A 的并发 destroy 必须保持互斥，不得越过前一次销毁");

            // 阶段 2：放行 store.destroy()，进入锁外 getter.close() 阻塞期 -> 同缓存 A 的第二销毁不被 getter.close 锁死且缓存 B 仍畅通
            releaseStoreADestroy.countDown();
            assertTrue(getterACloseEntered.await(10, TimeUnit.SECONDS));
            assertEquals("VB", service.getCache(cacheB, false, "KB").get("val"));
            destroyA2.get(10, TimeUnit.SECONDS);
        } finally {
            releaseStoreADestroy.countDown();
            releaseGetterAClose.countDown();
            destroyA1.get(15, TimeUnit.SECONDS);
            if (destroyA2 != null) {
                destroyA2.get(15, TimeUnit.SECONDS);
            }
            service.destroy(cacheB);
            service.destroy(cacheC);
        }
    }

    @Test
    @DisplayName("ENG-12.5-15 cacheConfigMap 上限 100 驱逐重载与特殊字符缓存名 UTF-8 编码路由")
    void eng12_5_15_cacheConfigMapMaximumSize100EvictionReloadAndUtf8EncodedCacheNameRouting() throws Exception {
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator);

        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_100");
        String firstCacheName = "sc_evict_0_" + shortId();
        registerSourceAndBuildConfig(src, firstCacheName, "k", List.of("_id", "k"), List.of("_id"),
                buildMongoTapTable(src.table(), List.of("_id"), List.of("_id", "k")));
        TaskDto firstTask = buildMemCacheTaskDtoForTm(src, firstCacheName, "k", List.of("_id", "k"));
        Map<String, Object> firstTaskDoc = harness.runtime().toMap(firstTask);
        firstTaskDoc.put("_id", firstTask.getId().toHexString());
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, firstTaskDoc);

        // 1. 注册 105 个不同缓存名，触发 Guava maximumSize(100) 驱逐
        service.registerCache(buildSimpleDirectConfig(firstCacheName, "k", List.of("_id", "k"), List.of("_id")));
        for (int i = 1; i <= 105; i++) {
            String name = "sc_fill_" + i + "_" + shortId();
            service.registerCache(buildSimpleDirectConfig(name, "k", List.of("_id", "k"), List.of("_id")));
        }

        @SuppressWarnings("unchecked")
        com.google.common.cache.Cache<String, ?> cacheConfigMap =
                (com.google.common.cache.Cache<String, ?>) ReflectionTestUtils.getField(service, "cacheConfigMap");
        assertNotNull(cacheConfigMap);
        cacheConfigMap.cleanUp();
        assertTrue(cacheConfigMap.size() <= 100L,
                "cacheConfigMap 上限必须受 Guava maximumSize(100) 约束，实际=" + cacheConfigMap.size());

        // 显式驱逐 firstCacheName（模拟或确认已被容量驱逐）后，再次 getConfig 按需从 TM 重载成功
        cacheConfigMap.invalidate(firstCacheName);
        assertNull(cacheConfigMap.getIfPresent(firstCacheName));
        DataFlowCacheConfig reloaded = service.getConfig(firstCacheName);
        assertNotNull(reloaded, "被驱逐的缓存再次读取必须能按需从 TM 重载成功");
        assertEquals(firstCacheName, reloaded.getCacheName());

        // 2. 特殊字符缓存名（含中文、空格、斜杠）经 URLEncoder.encode(cacheName, "UTF-8") 路由 /byCacheName/{encodedName}
        String specialName = "共享缓存 test/item_" + shortId();
        TaskDto specialTask = buildMemCacheTaskDtoForTm(src, specialName, "k", List.of("_id", "k"));
        String specialTaskJson = JSON.writeValueAsString(Map.of("code", "ok", "data", harness.runtime().toMap(specialTask)));
        AtomicReference<String> capturedResource = new AtomicReference<>();
        try {
            harness.tm().registerCustomEndpoint("GET", "Task/byCacheName/", (m, resource, q, body) -> {
                String suffix = resource.substring("Task/byCacheName/".length());
                String decoded = java.net.URLDecoder.decode(suffix, StandardCharsets.UTF_8);
                if (specialName.equals(decoded)) {
                    capturedResource.set(resource);
                    return specialTaskJson.getBytes(StandardCharsets.UTF_8);
                }
                return null;
            });

            DataFlowCacheConfig loadedSpecial = service.getConfig(specialName);
            assertNotNull(loadedSpecial, "含中文/空格/斜杠的特殊字符缓存名必须能通过 UTF-8 编码路由加载成功");
            assertEquals(specialName, loadedSpecial.getCacheName());
            assertNotNull(capturedResource.get());
            assertTrue(capturedResource.get().contains("+test%2Fitem_"),
                    "URLEncoder.encode(UTF-8) 必须将空格编为 '+'、斜杠编为 '%2F'，实际路径=" + capturedResource.get());
        } finally {
            harness.tm().clearCustomEndpoints();
        }

        // 核实 20002 / ENCODE_CACHE_NAME 错误码契约
        assertEquals("20002", ShareCacheExCode_20.ENCODE_CACHE_NAME);
        com.tapdata.cache.exception.ShareCacheException encEx = new EncoderCacheNameException(
                ShareCacheExCode_20.ENCODE_CACHE_NAME, new RuntimeException("encode fail")).cacheName(specialName);
        assertEquals("20002", encEx.getCode());
    }

    @Test
    @DisplayName("ENG-12.5-16 CacheUtil.resolvePrimaryKeys 无主键或元数据异常回退 [\"_id\"] 验证")
    void eng12_5_16_resolvePrimaryKeysFallsBackToUnderscoreIdOnNoPkOrMetadataError() throws Throwable {
        EngineFeatureHarness.MongoSourceHandle src = harness.mongoSourceWithGate("sc_pk_fb");
        String table = src.table();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ExternalStorageCacheService service = new ExternalStorageCacheService(hz, operator);
        TaskFixture.registerConnection(harness.runtime(), src.sourceSpec());

        // 1. 源表 TapTable 无主键（primaryKeys 为空）-> resolvePrimaryKeys 回退 ["_id"]
        TapTable noPkTable = new TapTable(table);
        noPkTable.add(new TapField("k", "STRING").tapType(new TapString().bytes(255L)));
        noPkTable.add(new TapField("val", "STRING").tapType(new TapString().bytes(255L)));
        registerTapTableInMockTm("node-nopk", src.sourceSpec().id, table, noPkTable);

        String cacheNoPk = "sc_nopk_" + shortId();
        TaskDto noPkTask = buildMemCacheTaskDtoForTm(src, cacheNoPk, "k", List.of("_id", "k", "val"));
        ((TableNode) TaskDtoBuilder.findNode(noPkTask, "src-" + cacheNoPk)).setId("node-nopk");
        DataFlowCacheConfig cfgNoPk = CacheUtil.getCacheConfigOrThrow(noPkTask, operator);
        assertNotNull(cfgNoPk);
        assertEquals(Collections.singletonList("_id"), cfgNoPk.getPrimaryKeys(),
                "无主键表 resolvePrimaryKeys 必须回退 [\"_id\"]");

        // 2. 元数据接口抛 HTTP 500 异常 -> resolvePrimaryKeys 告警并回退 ["_id"]
        String cacheErrMeta = "sc_errmeta_" + shortId();
        String extColl = "ExternalStorage_" + CacheUtil.CACHE_NAME_PREFIX + cacheErrMeta;
        TaskDto errMetaTask = buildMemCacheTaskDtoForTm(src, cacheErrMeta, "k", List.of("_id", "k", "val"));
        harness.tm().injectHttpFault("MetadataInstances/tapTables", 500, 1);
        DataFlowCacheConfig cfgErrMeta;
        try {
            cfgErrMeta = CacheUtil.getCacheConfigOrThrow(errMetaTask, operator);
        } finally {
            harness.tm().clearHttpFaults();
        }
        assertNotNull(cfgErrMeta);
        assertEquals(Collections.singletonList("_id"), cfgErrMeta.getPrimaryKeys(),
                "元数据查询抛异常时 resolvePrimaryKeys 必须告警并回退 [\"_id\"]");

        // 3. 回退 ["_id"] 后写外存仍能按 _id 分键存储不崩退
        service.registerCache(cfgErrMeta);
        try {
            service.cacheRow(cacheErrMeta, CacheUtil.cacheKey("G1"), List.of(
                    Map.of("_id", "oid-1", "k", "G1", "val", "v1"),
                    Map.of("_id", "oid-2", "k", "G1", "val", "v2")
            ));
            Document extDoc = harness.externalStorageMongo().collection(extColl)
                    .find(new Document("key", "G1-")).first();
            assertNotNull(extDoc);
            Document payload = extractDocumentIMapPayload(extDoc);
            assertEquals(Set.of("oid-1-", "oid-2-"), payload.keySet(),
                    "回退 [\"_id\"] 后写外存必须按 _id 分键存储两条独立记录");
        } finally {
            service.destroy(cacheErrMeta);
            harness.externalStorageMongo().dropCollection(extColl);
        }
    }

    // ==================== 辅助工具 ====================

    private DataFlowCacheConfig registerSourceAndBuildConfig(
            EngineFeatureHarness.MongoSourceHandle src,
            String cacheName,
            String cacheKeys,
            List<String> fields,
            List<String> primaryKeys,
            TapTable tapTable) {
        TaskFixture.registerConnection(harness.runtime(), src.sourceSpec());
        String sourceNodeId = "src-" + cacheName;
        registerTapTableInMockTm(sourceNodeId, src.sourceSpec().id, src.table(), tapTable);

        TableNode sourceNode = new TableNode();
        sourceNode.setId(sourceNodeId);
        sourceNode.setName(src.table());
        sourceNode.setConnectionId(src.sourceSpec().id);
        sourceNode.setTableName(src.table());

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

        Connections conn = new Connections();
        conn.setId(src.sourceSpec().id);
        conn.setName(src.sourceSpec().name);
        conn.setDatabase_type(src.sourceSpec().databaseType);
        conn.setPdkHash(src.sourceSpec().pdkHash);
        conn.setPdkType(src.sourceSpec().pdkType);
        conn.setConfig(new LinkedHashMap<>(src.sourceSpec().config));

        DataFlowCacheConfig cfg = new DataFlowCacheConfig(
                cacheKeys, cacheName, "all", 100_000L, 500L, 0L,
                new HashSet<>(fields), conn, sourceNode, src.table(), null, new ArrayList<>(primaryKeys));
        cfg.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        cfg.setCacheNode(cacheNode);
        return cfg;
    }

    @SuppressWarnings("unchecked")
    private void registerTapTableInMockTm(String nodeId, String connId, String tableName, TapTable tapTable) {
        String qualifiedName = "C_" + connId + "_" + tableName;
        String tapTableJson = InstanceFactory.instance(JsonParser.class).toJson(tapTable);
        Map<String, Object> tapTableMap;
        try {
            tapTableMap = JSON.readValue(tapTableJson, Map.class);
        } catch (Exception e) {
            throw new RuntimeException("序列化 TapTable 失败", e);
        }

        Map<String, Object> nodeMapDoc = new LinkedHashMap<>();
        nodeMapDoc.put("_id", "nmap-" + nodeId);
        nodeMapDoc.put("nodeId", nodeId);
        nodeMapDoc.put("tableMap", Map.of(tableName, qualifiedName));
        harness.tm().upsert("MetadataInstances/node/tableMap", nodeMapDoc);

        Map<String, Object> tapTableDoc = new LinkedHashMap<>();
        tapTableDoc.put("_id", "tt-" + nodeId + "-" + tableName);
        tapTableDoc.put("qualified_name", qualifiedName);
        tapTableDoc.put("meta_type", "table");
        tapTableDoc.put("sourceType", "SOURCE");
        tapTableDoc.put("original_name", tableName);
        tapTableDoc.put("source", Map.of("id", connId, "_id", connId));
        tapTableDoc.put("tapTable", tapTableMap);
        harness.tm().upsert("MetadataInstances/tapTables", tapTableDoc);
    }

    private TaskDto buildMemCacheTaskDtoForTm(
            EngineFeatureHarness.MongoSourceHandle src, String cacheName, String cacheKeys, List<String> fields) {
        TaskDto task = TaskDtoBuilder.buildMemCacheTask(
                harness.newObjectIdHex(), "tm-memcache-" + cacheName,
                src.sourceSpec().id, src.table(), cacheName, cacheKeys, fields);
        TableNode srcNode = (TableNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.SOURCE_NODE_ID);
        srcNode.setId("src-" + cacheName);
        CacheNode cacheNode = (CacheNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
        cacheNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        task.setDag(DAG.build(new Dag(
                List.of(new Edge(srcNode.getId(), cacheNode.getId())),
                List.of(srcNode, cacheNode))));
        task.setStatus(TaskDto.STATUS_RUNNING);
        return task;
    }

    private DataFlowCacheConfig buildSimpleDirectConfig(
            String cacheName, String cacheKeys, List<String> fields, List<String> primaryKeys) {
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
        DataFlowCacheConfig cfg = new DataFlowCacheConfig(
                cacheKeys, cacheName, "all", 100_000L, 500L, 0L,
                new HashSet<>(fields), null, null, "t1", null, new ArrayList<>(primaryKeys));
        cfg.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        cfg.setCacheNode(cacheNode);
        return cfg;
    }

    private static TapTable buildMongoTapTable(String tableName, List<String> primaryKeys, List<String> allFields) {
        TapTable t = new TapTable(tableName);
        int pkPos = 1;
        for (String name : allFields) {
            boolean isPk = primaryKeys.contains(name);
            TapField f = new TapField(name, "STRING").tapType(new TapString().bytes(16777216L)).nullable(!isPk);
            if (isPk) {
                f.setPrimaryKey(true);
                f.primaryKeyPos(pkPos++);
            }
            t.add(f);
        }
        return t;
    }

    private static Document extractDocumentIMapPayload(Document rawMongoDoc) {
        Document valueDoc = rawMongoDoc.get("value", Document.class);
        return valueDoc == null ? null : valueDoc.get(DOCUMENT_IMAP_KEY, Document.class);
    }

    @FunctionalInterface
    private interface ThrowingSupplier<T> {
        T get() throws Throwable;
    }

    private static <T> T callQuietly(ThrowingSupplier<T> supplier) {
        try {
            return supplier.get();
        } catch (RuntimeException re) {
            throw re;
        } catch (Throwable t) {
            throw new RuntimeException(t);
        }
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
