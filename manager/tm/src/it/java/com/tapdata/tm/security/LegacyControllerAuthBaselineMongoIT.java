package com.tapdata.tm.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.InetAddress;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-20.4（tapdata/tapdata-baseit#104，PR 必跑，L1 真 Mongo）：
 * 25 个遗留 @RestController 无 Token 401 基线、非法/过期/冲突 Token fail-closed、
 * @IgnoreLogin 高危暴露防线（Cache/Index/Init）与 LoginUserResolver#isFreeAuth 白名单防绕过。
 */
@Tag("tm-l1")
@DisplayName("TM-20.4 遗留控制器 401 基线、Token fail-closed、@IgnoreLogin 与 freeAuth 防绕过（L1 真 Mongo）")
class LegacyControllerAuthBaselineMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private LoginUserResolver loginUserResolver;

    @Autowired
    @Qualifier("memoryCache")
    private CacheManager memoryCacheManager;

    private Object origUrlTokenMode;

    @BeforeEach
    void captureDefaults() {
        seed.forceBuildProfile("DAAS");
        origUrlTokenMode = ReflectionTestUtils.getField(loginUserResolver, "urlTokenModeValue");
    }

    @AfterEach
    void restoreDefaults() {
        ReflectionTestUtils.setField(loginUserResolver, "urlTokenModeValue", origUrlTokenMode);
    }

    @ParameterizedTest(name = "TM-20.4-01 [{index}] {0} {1} 无 Token 必拒 HTTP 401")
    @CsvSource({
            "GET,/api/DataFlows",
            "GET,/api/Version",
            "GET,/api/Dictionaries",
            "GET,/api/DeleteCaches",
            "GET,/api/DataCatalogs",
            "GET,/api/DataCategory",
            "GET,/api/DataFlowInsights",
            "GET,/api/DataFlowRecords",
            "GET,/api/DataFlowsDebug",
            "GET,/api/DataRules",
            "GET,/api/Jobs",
            "GET,/api/JobDDLHistories",
            "GET,/api/ScheduleTasks",
            "GET,/api/HazelcastPersistence",
            "GET,/api/Insights",
            "GET,/api/LibSupporteds",
            "GET,/api/LineageGraphs",
            "GET,/api/MetaData",
            "GET,/api/Metrics",
            "GET,/api/TypeMappings",
            "GET,/api/TaskHistories",
            "GET,/api/DatabaseTags/availableTags",
            "POST,/api/CdcEvents/deleteAll?where=%7B%7D",
            "GET,/api/Customer",
            "GET,/api/state/task/507f1f77bcf86cd799439011/stop"
    })
    @DisplayName("TM-20.4-01 25 个遗留 @RestController 无 Token 访问全局基线必拒 HTTP 401")
    void tm20_4_01_shouldRejectUnauthenticatedAccessAcrossAll25LegacyControllers(String method, String path) throws Exception {
        // 播种哨兵记录防止“集合为空碰巧返回空”的假绿
        seed.seedRawBson("Version", new Document("type", "it-sentinel-" + shortTag())
                .append("version", "1.0.0")
                .append("customId", "sentinel-tenant")
                .append("user_id", "sentinel-user"));

        HttpResponse<String> resp = httpRequest(method, path, null, Map.of());
        JsonNode body = MAPPER.readTree(resp.body());

        assertAll("遗留端点 " + method + " " + path + " 无 Token 必须返回 401 + NotLogin",
                () -> assertEquals(401, resp.statusCode(), "实际响应: " + resp.body()),
                () -> assertEquals("NotLogin", body.path("code").asText(), "实际响应: " + resp.body()),
                () -> assertTrue(body.path("data").isMissingNode() || body.path("data").isNull(),
                        "401 响应禁止返回库内数据: " + resp.body())
        );
    }

    @Test
    @DisplayName("TM-20.4-02 非法/过期/冲突 Token、REJECT 模式 URL Token 与错误 Basic 口令 fail-closed 拒 401")
    void tm20_4_02_shouldFailClosedOnInvalidExpiredConflictingTokensUrlRejectAndWrongBasic() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity userA = auth.regularUser("sec-tok-a-" + tag);
        MultiTenantAuthFixture.Identity userB = auth.regularUser("sec-tok-b-" + tag);
        String sentinelType = "it-failclosed-" + tag;
        String createPayload = MAPPER.writeValueAsString(Map.of("type", sentinelType, "version", "0.0.1"));

        // 1. 空或非法 Authorization: Bearer -> 401 NotLogin
        for (String badBearer : new String[]{"Bearer", "Bearer   ", "Bearer a b"}) {
            HttpResponse<String> r = httpPostJson("/api/Version", createPayload, Map.of("Authorization", badBearer));
            assertEquals(401, r.statusCode(), "badBearer=" + badBearer + " -> " + r.body());
            assertEquals("NotLogin", MAPPER.readTree(r.body()).path("code").asText());
        }

        // 2. 已过期与不存在的 access_token -> 401 NotLogin
        HttpResponse<String> expiredResp = httpPostJson("/api/Version", createPayload, auth.expiredBearerHeaders(userA.user()));
        assertEquals(401, expiredResp.statusCode(), expiredResp.body());
        assertEquals("NotLogin", MAPPER.readTree(expiredResp.body()).path("code").asText());

        HttpResponse<String> unknownResp = httpPostJson("/api/Version", createPayload,
                Map.of("access_token", "non-existent-tok-" + tag));
        assertEquals(401, unknownResp.statusCode(), unknownResp.body());
        assertEquals("NotLogin", MAPPER.readTree(unknownResp.body()).path("code").asText());

        // 3. Authorization Bearer 与 access_token header 不一致 -> 401 CONFLICT fail-closed
        Map<String, String> conflictHeaders = new LinkedHashMap<>();
        conflictHeaders.put("Authorization", "Bearer " + userA.accessToken());
        conflictHeaders.put("access_token", userB.accessToken());
        HttpResponse<String> conflictResp = httpPostJson("/api/Version", createPayload, conflictHeaders);
        assertEquals(401, conflictResp.statusCode(), conflictResp.body());
        assertEquals("NotLogin", MAPPER.readTree(conflictResp.body()).path("code").asText());

        // 4. UrlTokenMode.REJECT（严格禁止 URL Token）下仅传 query ?access_token=valid -> 401 NotLogin
        ReflectionTestUtils.setField(loginUserResolver, "urlTokenModeValue", "REJECT");
        HttpResponse<String> rejectQueryResp = httpPostJson(
                "/api/Version?access_token=" + URLEncoder.encode(userA.accessToken(), StandardCharsets.UTF_8),
                createPayload, Map.of());
        assertEquals(401, rejectQueryResp.statusCode(), rejectQueryResp.body());
        assertEquals("NotLogin", MAPPER.readTree(rejectQueryResp.body()).path("code").asText());

        // 5. COMPAT 模式下 URL query token 放行并附带 Deprecation: true 与 X-Auth-Source: query 响应头
        ReflectionTestUtils.setField(loginUserResolver, "urlTokenModeValue", "COMPAT");
        HttpResponse<String> compatQueryResp = httpGet(
                "/api/Version?access_token=" + URLEncoder.encode(userA.accessToken(), StandardCharsets.UTF_8),
                Map.of());
        assertAll("COMPAT 模式 URL token 响应头",
                () -> assertEquals(200, compatQueryResp.statusCode(), compatQueryResp.body()),
                () -> assertEquals("ok", MAPPER.readTree(compatQueryResp.body()).path("code").asText()),
                () -> assertEquals("true", compatQueryResp.headers().firstValue("Deprecation").orElse(null)),
                () -> assertEquals("query", compatQueryResp.headers().firstValue("X-Auth-Source").orElse(null))
        );

        // 6. 错误 Basic 口令 -> WrongPassword 且零库写入
        String badBasic = Base64.getEncoder().encodeToString((userA.user().getUsername() + ":WrongPass!").getBytes(StandardCharsets.UTF_8));
        HttpResponse<String> badBasicResp = httpPostJson("/api/Version", createPayload,
                Map.of("Authorization", "Basic " + badBasic));
        assertEquals("WrongPassword", MAPPER.readTree(badBasicResp.body()).path("code").asText(), badBasicResp.body());

        long writtenCount = mongoTemplate.getCollection("Version").countDocuments(new Document("type", sentinelType));
        assertEquals(0L, writtenCount, "所有被拒认证写请求必须保持零库写入");
    }

    @Test
    @DisplayName("TM-20.4-03 @IgnoreLogin 白名单边界：TimeStamp 只读放行 vs Index/Cache/Init 无鉴权清缓存与写库防线")
    void tm20_4_03_shouldAllowReadOnlyTimeStampAndPinIgnoreLoginWriteAndCacheClearVulnerabilities() throws Exception {
        // 1. 只读白名单 GET /api/timeStamp 无 Token 正常返回时间戳
        HttpResponse<String> tsResp = httpGet("/api/timeStamp", Map.of());
        JsonNode tsBody = MAPPER.readTree(tsResp.body());
        assertAll("TimeStamp 只读公开白名单",
                () -> assertEquals(200, tsResp.statusCode(), tsResp.body()),
                () -> assertEquals("ok", tsBody.path("code").asText()),
                () -> assertTrue(tsBody.path("data").asLong() > 1_700_000_000_000L)
        );

        // 2. IndexController GET /cache/{name}：类级 @IgnoreLogin 允许匿名清空全局 memoryCache 并泄露服务器主机名
        String sentinelCacheName = memoryCacheManager.getCacheNames().stream().findFirst().orElse("itSecSentinelCache");
        Cache cache = memoryCacheManager.getCache(sentinelCacheName);
        assertNotNull(cache, "memoryCacheManager 应提供可用缓存用于哨兵验证");
        String sentinelKey = "it-key-" + shortTag();
        cache.put(sentinelKey, "keep-alive");

        HttpResponse<String> indexCacheResp = httpGet("/cache/" + sentinelCacheName, Map.of());
        String localHostName = InetAddress.getLocalHost().getHostName();
        boolean sentinelSurvived = cache.get(sentinelKey) != null;
        boolean leakedHost = indexCacheResp.body() != null && indexCacheResp.body().contains(localHostName);

        assertEquals(401, indexCacheResp.statusCode(), "IndexController GET /cache/{name} 匿名访问必须返回 401");
        assertTrue(sentinelSurvived, "IndexController 匿名请求不得清空全局 memoryCache");
        assertFalse(leakedHost, "IndexController 匿名请求不得泄露服务器主机名");

        MultiTenantAuthFixture.Identity regularUser = auth.regularUser("idx-cache-user-" + shortTag());
        HttpResponse<String> indexCacheUserResp = httpGet("/cache/" + sentinelCacheName, regularUser.bearerHeaders());
        assertEquals(403, indexCacheUserResp.statusCode(), "IndexController GET /cache/{name} 普通用户访问必须返回 403");
        assertNotNull(cache.get(sentinelKey), "IndexController 普通用户请求不得清空全局 memoryCache");
        assertFalse(indexCacheUserResp.body() != null && indexCacheUserResp.body().contains(localHostName),
                "IndexController 普通用户请求不得泄露服务器主机名");
        cache.evict(sentinelKey);

        // 3. CacheController GET /clear：匿名 401，普通用户 403，管理员 302 正常重定向
        HttpResponse<String> cacheClearResp = httpGet("/clear", Map.of());
        assertEquals(401, cacheClearResp.statusCode(),
                "CacheController /clear 匿名访问必须返回 401 而非 " + cacheClearResp.statusCode());
        HttpResponse<String> cacheClearUserResp = httpGet("/clear", regularUser.bearerHeaders());
        assertEquals(403, cacheClearUserResp.statusCode(),
                "CacheController /clear 普通用户访问必须返回 403 而非 " + cacheClearUserResp.statusCode());
        MultiTenantAuthFixture.Identity adminUser = auth.admin("idx-cache-admin-" + shortTag());
        HttpResponse<String> cacheClearAdminResp = httpGet("/clear", adminUser.bearerHeaders());
        assertEquals(302, cacheClearAdminResp.statusCode(),
                "CacheController /clear 管理员访问必须保留 302 重定向而非 " + cacheClearAdminResp.statusCode());
        assertTrue(cacheClearAdminResp.headers().firstValue("location").orElse("").contains("/cache"),
                "CacheController /clear 重定向目标应包含 /cache");

        // 4. InitController GET /api/init：类级 @IgnoreLogin 在非云版无 Token 以 admin@admin.com 创建 FDM/MDM/ADM 与 LDP 文档
        List<Document> existingLdp = new ArrayList<>();
        mongoTemplate.getCollection("LiveDataPlatform").find(new Document("mode", "service")).into(existingLdp);
        boolean seededAdmin = false;
        ObjectId seededAdminId = null;
        ObjectId seededMongoDefId = null;
        try {
            if (!existingLdp.isEmpty()) {
                mongoTemplate.getCollection("LiveDataPlatform").deleteMany(new Document("mode", "service"));
            }
            if (mongoTemplate.getCollection(TmTestData.COLL_USER).countDocuments(new Document("username", "admin@admin.com")) == 0) {
                seededAdminId = new ObjectId();
                Date now = new Date();
                mongoTemplate.getCollection(TmTestData.COLL_USER).insertOne(new Document("_id", seededAdminId)
                        .append("userId", "it-init-admin-" + shortTag())
                        .append("customId", "it-init-admin-" + shortTag())
                        .append("username", "admin@admin.com")
                        .append("email", "admin@admin.com")
                        .append("password", "hash")
                        .append("role", 1)
                        .append("account_status", 1)
                        .append("createTime", now)
                        .append("last_updated", now));
                seededAdmin = true;
            }
            if (mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                    .countDocuments(new Document("type", "MongoDB").append("is_deleted", new Document("$ne", true))) == 0) {
                seededMongoDefId = seed.seedDatabaseType("mongodb", "it-mongo-hash-" + shortTag(), "MongoDB", "{}");
                mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                        new Document("_id", seededMongoDefId),
                        new Document("$set", new Document("scope", "public").append("is_deleted", false)));
            }
            long beforeConns = mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                    .countDocuments(new Document("name", new Document("$in", List.of("FDM", "MDM", "ADM"))).append("isInit", true));

            HttpResponse<String> initResp = httpGet("/api/init", Map.of());

            long afterConns = mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                    .countDocuments(new Document("name", new Document("$in", List.of("FDM", "MDM", "ADM"))).append("isInit", true));
            long afterLdp = mongoTemplate.getCollection("LiveDataPlatform")
                    .countDocuments(new Document("mode", "service").append("init", true));

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#104/TM-DEF-90",
                    "InitController(L33,L60-168) 类级 @IgnoreLogin 允许非云版匿名调用 GET /api/init 静默创建 FDM/MDM/ADM 数据源与 LDP 文档",
                    "InitController",
                    () -> {
                        assertEquals(401, initResp.statusCode(), "InitController GET /api/init 匿名访问必须返回 401");
                        assertEquals(beforeConns, afterConns, "InitController 匿名访问不得静默写入 FDM/MDM/ADM 连接");
                        assertEquals(0L, afterLdp, "InitController 匿名访问不得静默写入 LiveDataPlatform 文档");
                    });
        } finally {
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                    .deleteMany(new Document("name", new Document("$in", List.of("FDM", "MDM", "ADM"))).append("isInit", true));
            mongoTemplate.getCollection("LiveDataPlatform").deleteMany(new Document("mode", "service").append("init", true));
            if (!existingLdp.isEmpty()) {
                mongoTemplate.getCollection("LiveDataPlatform").insertMany(existingLdp);
            }
            if (seededAdmin && seededAdminId != null) {
                mongoTemplate.getCollection(TmTestData.COLL_USER).deleteOne(new Document("_id", seededAdminId));
            }
        }
    }

    @Test
    @DisplayName("TM-20.4-11 LoginUserResolver#isFreeAuth 免鉴权白名单方法与排除路径防绕过")
    void tm20_4_11_shouldEnforceFreeAuthWhitelistMethodsExclusionPathsAndDaasProfileGuard() {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity user = auth.regularUser("sec-fa-" + tag);

        // 1. 静态矩阵：仅 GET 4 条与 PATCH 2 条白名单允许，同路径改用 POST/PUT/DELETE 与 2 条黑名单均必返 false
        assertAll("isFreeAuth 方法与路径边界",
                () -> assertTrue(LoginUserResolver.isFreeAuth("/api/Javascript_functions/list", "GET")),
                () -> assertTrue(LoginUserResolver.isFreeAuth("/api/customNode/all", "GET")),
                () -> assertTrue(LoginUserResolver.isFreeAuth("/api/clusterStates/all", "GET")),
                () -> assertTrue(LoginUserResolver.isFreeAuth("/api/Workers/available", "GET")),
                () -> assertTrue(LoginUserResolver.isFreeAuth("/api/Javascript_functions/123", "PATCH")),
                () -> assertTrue(LoginUserResolver.isFreeAuth("/api/customNode/123", "PATCH")),
                // 非白名单方法禁止 freeAuth
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/Javascript_functions/123", "POST")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/Javascript_functions/123", "PUT")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/Javascript_functions/123", "DELETE")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/customNode/123", "POST")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/clusterStates/all", "PATCH")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/Workers/available", "POST")),
                // 例外黑名单必返 false
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/clusterStates/findAccessNodeInfo", "GET")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/Workers/getProcessInfo", "GET")),
                // 普通遗留路径必返 false
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/DataFlows", "GET")),
                () -> assertFalse(LoginUserResolver.isFreeAuth("/api/Jobs", "GET"))
        );

        // 2. 真实 LoginUserResolver#resolve 联动 ProductComponent：DAAS 白名单置 freeAuth，普通遗留与黑名单不置
        UserDetail resolvedAllowed = resolveViaServlet("GET", "/api/Workers/available", user.accessToken());
        UserDetail resolvedExcluded = resolveViaServlet("GET", "/api/Workers/getProcessInfo", user.accessToken());
        UserDetail resolvedLegacy = resolveViaServlet("GET", "/api/DataFlows", user.accessToken());
        UserDetail resolvedPostOnWl = resolveViaServlet("POST", "/api/Javascript_functions/create", user.accessToken());

        assertAll("DAAS 模式真实 resolve freeAuth 判定",
                () -> assertTrue(resolvedAllowed.isFreeAuth()),
                () -> assertFalse(resolvedExcluded.isFreeAuth()),
                () -> assertFalse(resolvedLegacy.isFreeAuth()),
                () -> assertFalse(resolvedPostOnWl.isFreeAuth())
        );

        // 3. 切至非 DAAS 模式（Cloud）后，即便是白名单 GET 路径也绝不置 freeAuth
        Object productComponent = ReflectionTestUtils.getField(loginUserResolver, "productComponent");
        assertNotNull(productComponent);
        Object origIsCloud = ReflectionTestUtils.getField(productComponent, "isCloud");
        try {
            ReflectionTestUtils.setField(productComponent, "isCloud", true);
            UserDetail cloudResolved = resolveViaServlet("GET", "/api/Workers/available", user.accessToken());
            assertFalse(cloudResolved.isFreeAuth(), "非 DAAS 模式严禁触发 freeAuth 绕过租户隔离");
        } finally {
            ReflectionTestUtils.setField(productComponent, "isCloud", origIsCloud);
        }
    }

    private UserDetail resolveViaServlet(String method, String uri, String accessToken) {
        MockHttpServletRequest req = new MockHttpServletRequest(method, uri);
        req.addHeader("Authorization", "Bearer " + accessToken);
        return loginUserResolver.resolve(req);
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
