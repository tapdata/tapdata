package io.tapdata.engine.it;

import com.hazelcast.core.HazelcastInstance;
import com.tapdata.cache.CacheUtil;
import com.tapdata.cache.external.ExternalStorageCacheService;
import com.tapdata.entity.dataflow.DataFlowCacheConfig;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-12.5 共享缓存复合键拼接碰撞与 {@code null} / {@code "null"} / 缺失字段语义碰撞回归（v3.3 P1 高危点，Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#200} 2 条零外库用例：{@code ENG-12.5-04}、{@code ENG-12.5-05}。
 */
@Tag(ItTags.ENGINE_FAKE_PDK)
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-12.5 复合键短横线拼接碰撞与 null/'null'/缺失键语义碰撞（v3.3 P1, Fake-PDK）")
class ShareCacheKeyCollisionFakePdkIT {

    private static final String DEFAULT_EXT_STORAGE_ID = "507f1f77bcf86cd799439011";
    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-12.5-04 复合键短横线拼接碰撞 (\"a-b\",\"c\") vs (\"a\",\"b-c\") 回归（v3.3 P1）")
    void eng12_5_04_compositeKeyDashConcatenationCollisionRegression() throws Throwable {
        // 1. 直接验证 CacheUtil.cacheKey 拼接行为（CACHE_KEY_SEPERATE="-" 无转义）
        String key1 = CacheUtil.cacheKey("a-b", "c");
        String key2 = CacheUtil.cacheKey("a", "b-c");

        // 2. 经真实 ExternalStorageCacheService（RocksDB 零外库外存）分别写入两条不同复合键，验证是否串读覆写
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        ExternalStorageCacheService cacheService = new ExternalStorageCacheService(hz, operator);
        String cacheName = "sc_dash_collision_" + shortId();
        DataFlowCacheConfig cfg = buildLocalCacheConfig(cacheName, "k1,k2", List.of("id", "k1", "k2", "owner"), List.of("id"));
        cacheService.registerCache(cfg);
        try {
            Map<String, Object> tenantOneRow = Map.of("id", "pk-1", "k1", "a-b", "k2", "c", "owner", "tenant_AB_C");
            Map<String, Object> tenantTwoRow = Map.of("id", "pk-2", "k1", "a", "k2", "b-c", "owner", "tenant_A_BC");
            cacheService.cacheRow(cacheName, key1, List.of(tenantOneRow));
            cacheService.cacheRow(cacheName, key2, List.of(tenantTwoRow));

            List<Map<String, Object>> readKey1 = cacheService.getAndSetCacheArray(cacheName, false, "a-b", "c");
            List<Map<String, Object>> readKey2 = cacheService.getAndSetCacheArray(cacheName, false, "a", "b-c");

            // 正向期望契约：两条不同复合键必须生成无歧义键且互不串读（锁定 ENG-DEF-76，修复后自然 XPASS）
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#200/ENG-DEF-76",
                    "CacheUtil.java:42,65-74 使用 CACHE_KEY_SEPERATE=\"-\" 无转义直接拼接，导致 cacheKey(\"a-b\",\"c\") 与 cacheKey(\"a\",\"b-c\") 同为 \"a-b-c-\" 发生键碰撞与跨键串读",
                    "ENG-DEF-76 复合键短横线拼接碰撞",
                    () -> assertAll(
                            () -> assertNotEquals(key1, key2,
                                    "ENG-DEF-76 复合键短横线拼接碰撞: cacheKey(\"a-b\",\"c\") 与 cacheKey(\"a\",\"b-c\") 必须生成不同键"),
                            () -> assertEquals(1, readKey1.size(),
                                    "ENG-DEF-76 复合键短横线拼接碰撞: 查询 (\"a-b\",\"c\") 必须只命中 1 条记录，不得混入 (\"a\",\"b-c\")"),
                            () -> assertEquals("tenant_AB_C", readKey1.get(0).get("owner"),
                                    "ENG-DEF-76 复合键短横线拼接碰撞: 查询 (\"a-b\",\"c\") 必须返回 tenant_AB_C"),
                            () -> assertEquals(1, readKey2.size(),
                                    "ENG-DEF-76 复合键短横线拼接碰撞: 查询 (\"a\",\"b-c\") 必须只命中 1 条记录，不得混入 (\"a-b\",\"c\")"),
                            () -> assertEquals("tenant_A_BC", readKey2.get(0).get("owner"),
                                    "ENG-DEF-76 复合键短横线拼接碰撞: 查询 (\"a\",\"b-c\") 必须返回 tenant_A_BC")
                    ));
        } finally {
            cacheService.destroy(cacheName);
        }
    }

    @Test
    @DisplayName("ENG-12.5-05 null vs 字符串 \"null\" 与缺失字段碰撞回归（v3.3 P1）")
    void eng12_5_05_nullVsLiteralNullStringAndMissingFieldCollisionRegression() throws Throwable {
        // 1. 构造三类语义完全不同的行：显式 null、字面量字符串 "null"、完全缺失键字段
        Map<String, Object> explicitNullRow = new LinkedHashMap<>();
        explicitNullRow.put("id", "pk-null");
        explicitNullRow.put("k", null);
        explicitNullRow.put("tag", "EXPLICIT_NULL");

        Map<String, Object> literalStringRow = new LinkedHashMap<>();
        literalStringRow.put("id", "pk-str");
        literalStringRow.put("k", "null");
        literalStringRow.put("tag", "LITERAL_STRING_NULL");

        Map<String, Object> missingFieldRow = new LinkedHashMap<>();
        missingFieldRow.put("id", "pk-missing");
        missingFieldRow.put("tag", "MISSING_KEY");

        Object[] valsNull = CacheUtil.getKeyValues(List.of("k"), explicitNullRow);
        Object[] valsLiteral = CacheUtil.getKeyValues(List.of("k"), literalStringRow);
        Object[] valsMissing = CacheUtil.getKeyValues(List.of("k"), missingFieldRow);
        assertNotNull(valsNull);
        assertNotNull(valsLiteral);

        String keyNull = CacheUtil.cacheKey(valsNull);
        String keyLiteral = CacheUtil.cacheKey(valsLiteral);
        String keyMissing = valsMissing == null ? null : CacheUtil.cacheKey(valsMissing);

        // 2. 经真实 ExternalStorageCacheService 验证 null 与 "null" 写入后是否串数据
        HazelcastInstance hz = HazelcastTaskService.getHazelcastInstance();
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        ExternalStorageCacheService cacheService = new ExternalStorageCacheService(hz, operator);
        String cacheName = "sc_null_collision_" + shortId();
        DataFlowCacheConfig cfg = buildLocalCacheConfig(cacheName, "k", List.of("id", "k", "tag"), List.of("id"));
        cacheService.registerCache(cfg);
        try {
            cacheService.cacheRow(cacheName, keyNull, List.of(explicitNullRow));
            cacheService.cacheRow(cacheName, keyLiteral, List.of(literalStringRow));

            List<Map<String, Object>> readNull = cacheService.getAndSetCacheArray(cacheName, false, new Object[]{null});
            List<Map<String, Object>> readLiteral = cacheService.getAndSetCacheArray(cacheName, false, "null");

            // 正向期望契约：三者语义必须严格隔离，互不碰撞串读（合并共用 ENG-DEF-76，修复后自然 XPASS）
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#200/ENG-DEF-76",
                    "CacheUtil.java:42,65-74,103-117 复合键短横线无转义拼接碰撞，且 StringBuilder.append(null) 与 \"null\" 及缺失键同产 \"null-\" 导致碰撞串读",
                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞",
                    () -> assertAll(
                            () -> assertNotEquals(keyNull, keyLiteral,
                                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞: 真实 null 与字面量 \"null\" 必须生成不同缓存键"),
                            () -> assertTrue(valsMissing == null || (!Arrays.equals(valsNull, valsMissing) && !keyNull.equals(keyMissing)),
                                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞: 显式 null 与字段缺失必须可区分隔离"),
                            () -> assertEquals(1, readNull.size(),
                                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞: 查真实 null 只能命中 1 条 EXPLICIT_NULL，不得串读 \"null\""),
                            () -> assertEquals("EXPLICIT_NULL", readNull.get(0).get("tag"),
                                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞: 查真实 null 必须返回 EXPLICIT_NULL"),
                            () -> assertEquals(1, readLiteral.size(),
                                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞: 查字符串 \"null\" 只能命中 1 条 LITERAL_STRING_NULL，不得串读 null"),
                            () -> assertEquals("LITERAL_STRING_NULL", readLiteral.get(0).get("tag"),
                                    "ENG-DEF-76 null 与字符串 null 及缺失键碰撞: 查字符串 \"null\" 必须返回 LITERAL_STRING_NULL")
                    ));
        } finally {
            cacheService.destroy(cacheName);
        }
    }

    private static DataFlowCacheConfig buildLocalCacheConfig(
            String cacheName, String cacheKeys, List<String> fields, List<String> primaryKeys) {
        CacheNode cacheNode = new CacheNode();
        cacheNode.setId("cn-" + cacheName);
        cacheNode.setName(cacheName);
        cacheNode.setCacheName(cacheName);
        cacheNode.setCacheKeys(cacheKeys);
        cacheNode.setFields(new ArrayList<>(fields));
        cacheNode.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        cacheNode.setMaxRows(10_000L);
        cacheNode.setMaxMemory(128);
        cacheNode.setTtl(0L);

        DataFlowCacheConfig cfg = new DataFlowCacheConfig(
                cacheKeys, cacheName, "all", 10_000L, 128L, 0L,
                new HashSet<>(fields), null, null, "t_fake", null, new ArrayList<>(primaryKeys));
        cfg.setExternalStorageId(DEFAULT_EXT_STORAGE_ID);
        cfg.setCacheNode(cacheNode);
        return cfg;
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
