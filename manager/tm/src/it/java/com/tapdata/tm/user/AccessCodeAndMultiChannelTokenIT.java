package com.tapdata.tm.user;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.testsupport.annotation.TmMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-11.1 验收组二：AccessCode 管理与多通道 Token 解析（10 条 L1 真 Mongo 用例，含种子项 {@code TM-06-01}，
 * 追踪 {@code tapdata/tapdata-baseit#58}）。
 */
@TmMongoL1
@DisplayName("TM-11.1 验收组二：AccessCode 管理与多通道 Token 解析")
class AccessCodeAndMultiChannelTokenIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient RAW_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @Autowired
    private LoginUserResolver loginUserResolver;

    @Test
    @DisplayName("TM-06-01（种子项）：受保护 REST API Bearer 放行、URL Token 兼容/拒绝模式与过期/篡改 Token 401")
    void tm06_01_protectedEndpointsBearerAndUrlTokenCompatRejectAndInvalidTokens() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm06-01");
        MultiTenantAuthFixture.Identity admin = auth.admin(tenantId);
        String token = admin.accessToken();

        // 1. 用户、连接、任务、Worker 与 ClusterState 五类受保护端点纯 Bearer 放行
        List<String> protectedPaths = List.of(
                "/api/users/self",
                "/api/Connections",
                "/api/Task",
                "/api/Workers",
                "/api/clusterStates"
        );
        for (String path : protectedPaths) {
            HttpResponse<String> resp = httpGet(path, bearerHeaders(token));
            assertEquals(200, resp.statusCode(), "纯 Bearer 访问 " + path + " 应返回 HTTP 200: " + resp.body());
            assertEquals("ok", parseJson(resp.body()).path("code").asText(), "纯 Bearer 访问 " + path + " 应返回 code=ok");
        }

        // 2. URL Token 兼容模式（COMPAT）放行
        withUrlTokenMode("COMPAT", () -> {
            HttpResponse<String> compatResp = httpGet("/api/users/self?access_token=" + token, Map.of("Accept-Language", "en-US"));
            assertEquals(200, compatResp.statusCode(), "COMPAT 模式 URL Token 应放行: " + compatResp.body());
            assertEquals("ok", parseJson(compatResp.body()).path("code").asText());
        });

        // 3. URL Token 拒绝模式（REJECT）返回 401 NotLogin
        withUrlTokenMode("REJECT", () -> {
            HttpResponse<String> rejectResp = httpGet("/api/users/self?access_token=" + token, Map.of("Accept-Language", "en-US"));
            assertEquals(401, rejectResp.statusCode(), "REJECT 模式 URL Token 应返回 HTTP 401: " + rejectResp.body());
            assertEquals("NotLogin", parseJson(rejectResp.body()).path("code").asText());
        });

        // 4. 过期 Token 返回 401 NotLogin
        Map<String, String> expiredHeaders = auth.expiredBearerHeaders(admin.user());
        HttpResponse<String> expiredResp = httpGet("/api/Task", expiredHeaders);
        assertEquals(401, expiredResp.statusCode(), "过期 Token 应返回 HTTP 401: " + expiredResp.body());
        assertEquals("NotLogin", parseJson(expiredResp.body()).path("code").asText());

        // 5. 篡改 Token 返回 401 NotLogin
        HttpResponse<String> tamperedResp = httpGet("/api/Task", bearerHeaders(token + "-tampered"));
        assertEquals(401, tamperedResp.statusCode(), "篡改 Token 应返回 HTTP 401: " + tamperedResp.body());
        assertEquals("NotLogin", parseJson(tamperedResp.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-13：多通道 Token 优先级验证（Bearer / access_token Header / JSON Body / Query）及无凭据 401")
    void tm11_1_13_multiChannelTokenExtractionAndNoCredentials401() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-13");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String token = user.accessToken();

        // 1. 无凭据访问受保护端点返回 401 NotLogin
        HttpResponse<String> noAuthResp = httpGet("/api/users/self", Map.of("Accept-Language", "en-US"));
        assertEquals(401, noAuthResp.statusCode(), "无凭据应返回 HTTP 401: " + noAuthResp.body());
        assertEquals("NotLogin", parseJson(noAuthResp.body()).path("code").asText());

        // 2. Authorization: Bearer 通道
        HttpResponse<String> bearerResp = httpGet("/api/users/self", bearerHeaders(token));
        assertEquals(200, bearerResp.statusCode(), "Bearer 通道应放行: " + bearerResp.body());
        assertEquals("ok", parseJson(bearerResp.body()).path("code").asText());

        // 3. access_token Header 通道
        Map<String, String> headerChannel = new LinkedHashMap<>();
        headerChannel.put("access_token", token);
        headerChannel.put("Accept-Language", "en-US");
        HttpResponse<String> headerResp = httpGet("/api/users/self", headerChannel);
        assertEquals(200, headerResp.statusCode(), "access_token Header 通道应放行: " + headerResp.body());
        assertEquals("ok", parseJson(headerResp.body()).path("code").asText());

        // 4. JSON Body access_token 通道（经 RequestFilter 缓存请求体）
        HttpResponse<String> bodyResp = httpPostJson(
                "/api/users/access-code/reveal",
                "{\"access_token\":\"" + token + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals(200, bodyResp.statusCode(), "JSON Body access_token 通道应放行: " + bodyResp.body());
        assertEquals("ok", parseJson(bodyResp.body()).path("code").asText());

        // 5. Query String 通道（COMPAT 模式）
        HttpResponse<String> queryResp = httpGet("/api/users/self?access_token=" + token, Map.of("Accept-Language", "en-US"));
        assertEquals(200, queryResp.statusCode(), "Query String 通道应放行: " + queryResp.body());
        assertEquals("ok", parseJson(queryResp.body()).path("code").asText());

        // 6. Header-wins 优先级：有效 Bearer + 不同的 Query Token 时忽略 Query，优先按 Bearer 放行
        HttpResponse<String> headerWinsResp = httpGet("/api/users/self?access_token=bogus-query-token", bearerHeaders(token));
        assertEquals(200, headerWinsResp.statusCode(), "存在 Bearer 时应忽略 Query Token（Header-wins）: " + headerWinsResp.body());
        assertEquals("ok", parseJson(headerWinsResp.body()).path("code").asText());
        assertTrue(headerWinsResp.headers().firstValue("Deprecation").isEmpty(),
                "Bearer 优先放行时不应打 Query Deprecation 响应头");
    }

    @Test
    @DisplayName("TM-11-1-14：多通道 Token 冲突返回 CONFLICT(401) 与畸形 Bearer 头返回 INVALID_BEARER(401)")
    void tm11_1_14_conflictingTokensAndMalformedBearerFailClosed401() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-14");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String tokenA = user.accessToken();
        String tokenB = seed.seedAccessToken(user.user());

        // 1. Bearer 与 access_token Header 携带两个不同 Token -> CONFLICT -> 401 NotLogin
        Map<String, String> conflictHeaders = new LinkedHashMap<>();
        conflictHeaders.put("Authorization", "Bearer " + tokenA);
        conflictHeaders.put("access_token", tokenB);
        conflictHeaders.put("Accept-Language", "en-US");
        HttpResponse<String> conflictResp = httpGet("/api/users/self", conflictHeaders);
        assertEquals(401, conflictResp.statusCode(), "多通道不同 Token 冲突应 fail-closed 返回 401: " + conflictResp.body());
        assertEquals("NotLogin", parseJson(conflictResp.body()).path("code").asText());

        // 2. Bearer 与 JSON Body 携带不同 Token -> CONFLICT -> 401 NotLogin
        HttpResponse<String> bodyConflictResp = httpPostJson(
                "/api/users/access-code/reveal",
                "{\"access_token\":\"" + tokenB + "\"}",
                bearerHeaders(tokenA)
        );
        assertEquals(401, bodyConflictResp.statusCode(), "Bearer 与 Body Token 冲突应返回 401: " + bodyConflictResp.body());
        assertEquals("NotLogin", parseJson(bodyConflictResp.body()).path("code").asText());

        // 3. 畸形 Authorization: Bearer 头（空值或含空白符）-> INVALID_BEARER -> 401 NotLogin
        Map<String, String> emptyBearer = new LinkedHashMap<>();
        emptyBearer.put("Authorization", "Bearer   ");
        emptyBearer.put("Accept-Language", "en-US");
        HttpResponse<String> emptyBearerResp = httpGet("/api/users/self", emptyBearer);
        assertEquals(401, emptyBearerResp.statusCode(), "空 Bearer 头应返回 401: " + emptyBearerResp.body());
        assertEquals("NotLogin", parseJson(emptyBearerResp.body()).path("code").asText());

        Map<String, String> spaceBearer = new LinkedHashMap<>();
        spaceBearer.put("Authorization", "Bearer " + tokenA + " extra-segment");
        spaceBearer.put("Accept-Language", "en-US");
        HttpResponse<String> spaceBearerResp = httpGet("/api/users/self", spaceBearer);
        assertEquals(401, spaceBearerResp.statusCode(), "含多余空格的 Bearer 头应返回 401: " + spaceBearerResp.body());
        assertEquals("NotLogin", parseJson(spaceBearerResp.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-15：Query String 兼容模式返回 Deprecation: true 与 X-Auth-Source: query，对照 REJECT 拒绝")
    void tm11_1_15_queryTokenDeprecationHeadersAndRejectMode() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-15");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String token = user.accessToken();

        withUrlTokenMode("COMPAT", () -> {
            HttpResponse<String> resp = httpGet("/api/users/self?access_token=" + token, Map.of("Accept-Language", "en-US"));
            assertEquals(200, resp.statusCode(), "COMPAT 模式 Query Token 应返回 200: " + resp.body());
            assertEquals("true", resp.headers().firstValue("Deprecation").orElse(""),
                    "Query Token 放行响应应包含 Deprecation: true 头");
            assertEquals("query", resp.headers().firstValue("X-Auth-Source").orElse(""),
                    "Query Token 放行响应应包含 X-Auth-Source: query 头");
        });

        withUrlTokenMode("REJECT", () -> {
            HttpResponse<String> rejectResp = httpGet("/api/users/self?access_token=" + token, Map.of("Accept-Language", "en-US"));
            assertEquals(401, rejectResp.statusCode(), "REJECT 模式 Query Token 应返回 HTTP 401: " + rejectResp.body());
            assertEquals("NotLogin", parseJson(rejectResp.body()).path("code").asText());
        });
    }

    @Test
    @DisplayName("TM-11-1-16：JSON 版 POST /api/users/generatetoken 正常换票、空码 AccessCode.Is.Null 与无效码 AccessCode.No.User")
    void tm11_1_16_jsonGenerateTokenSuccessEmptyAndInvalidCode() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-16");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String accessCode = user.user().getAccessCode();

        // 1. 正常换票签发 ACCESS_CODE 令牌
        HttpResponse<String> okResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + accessCode + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals(200, okResp.statusCode());
        JsonNode okJson = parseJson(okResp.body());
        assertEquals("ok", okJson.path("code").asText(), "有效 accesscode 应签发 Token: " + okResp.body());
        String issuedToken = okJson.path("data").path("id").asText();
        assertFalse(issuedToken.isBlank());
        seed.track(TmTestData.COLL_ACCESS_TOKEN, issuedToken);

        Document tokenDoc = seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, issuedToken);
        assertNotNull(tokenDoc, "签发的 ACCESS_CODE 令牌应落库 AccessToken 集合");
        assertEquals("access_code", tokenDoc.getString("authType"));

        // 用新签发的 Token 访问受保护端点
        HttpResponse<String> selfResp = httpGet("/api/users/self", bearerHeaders(issuedToken));
        assertEquals(200, selfResp.statusCode());

        // 2. 空码返 AccessCode.Is.Null
        HttpResponse<String> emptyResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals("AccessCode.Is.Null", parseJson(emptyResp.body()).path("code").asText(),
                "空 accesscode 应返回 AccessCode.Is.Null: " + emptyResp.body());

        // 3. 无效码返 AccessCode.No.User
        HttpResponse<String> invalidResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"non-existent-access-code-" + new ObjectId().toHexString() + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals("AccessCode.No.User", parseJson(invalidResp.body()).path("code").asText(),
                "无效 accesscode 应返回 AccessCode.No.User: " + invalidResp.body());
    }

    @Test
    @DisplayName("TM-11-1-17：表单版 POST /api/users/generatetoken 正常换票、空码/无效码与多参数/URL 编码边界")
    void tm11_1_17_formUrlEncodedGenerateTokenAndPayloadBoundary() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-17");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String accessCode = user.user().getAccessCode();

        // 1. 标准表单载荷 accesscode=<code > 正常换票
        HttpResponse<String> okResp = httpPostForm("/api/users/generatetoken", "accesscode=" + accessCode);
        assertEquals(200, okResp.statusCode());
        JsonNode okJson = parseJson(okResp.body());
        assertEquals("ok", okJson.path("code").asText(), "表单版有效 accesscode 应换票成功: " + okResp.body());
        String token = okJson.path("data").path("id").asText();
        assertFalse(token.isBlank());
        seed.track(TmTestData.COLL_ACCESS_TOKEN, token);

        // 2. 空码返回 AccessCode.Is.Null
        HttpResponse<String> emptyResp = httpPostForm("/api/users/generatetoken", "accesscode=");
        assertEquals("AccessCode.Is.Null", parseJson(emptyResp.body()).path("code").asText(),
                "表单版空码应返回 AccessCode.Is.Null: " + emptyResp.body());

        // 3. 无效码返回 AccessCode.No.User
        HttpResponse<String> invalidResp = httpPostForm("/api/users/generatetoken", "accesscode=invalid-form-code");
        assertEquals("AccessCode.No.User", parseJson(invalidResp.body()).path("code").asText(),
                "表单版无效码应返回 AccessCode.No.User: " + invalidResp.body());

        // 4. 边界行为：UserController L224 仅做 replace("accesscode=", "")，携带额外表单参数或未解码字符不会匹配到用户
        HttpResponse<String> multiParamResp = httpPostForm(
                "/api/users/generatetoken",
                "accesscode=" + URLEncoder.encode(accessCode, StandardCharsets.UTF_8) + "&extra=1"
        );
        assertEquals("AccessCode.No.User", parseJson(multiParamResp.body()).path("code").asText(),
                "表单版仅做字符串替换，携带多参数后缀时应返回 AccessCode.No.User: " + multiParamResp.body());
    }

    @Test
    @DisplayName("TM-11-1-18：已冻结、待审批与逻辑删除用户调用 generatetoken 换票拦截缺陷锁定")
    void tm11_1_18_frozenPendingDeletedUsersGenerateTokenDefect() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-18");
        MultiTenantAuthFixture.Identity frozen = auth.frozenUser(tenantId);
        MultiTenantAuthFixture.Identity pending = auth.unapprovedUser(tenantId);
        MultiTenantAuthFixture.Identity deleted = auth.regularUser(tenantId);
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(new ObjectId(deleted.user().getUserId()))),
                Update.update("isDeleted", true),
                TmTestData.COLL_USER
        );

        HttpResponse<String> frozenResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + frozen.user().getAccessCode() + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        JsonNode frozenJson = parseJson(frozenResp.body());
        trackTokenIfPresent(frozenJson);

        HttpResponse<String> pendingResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + pending.user().getAccessCode() + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        JsonNode pendingJson = parseJson(pendingResp.body());
        trackTokenIfPresent(pendingJson);

        HttpResponse<String> deletedResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + deleted.user().getAccessCode() + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        JsonNode deletedJson = parseJson(deletedResp.body());
        trackTokenIfPresent(deletedJson);

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-07",
                "AccessTokenServiceImpl#generateToken 仅按 accesscode 查询 User，未过滤 account_status!=1 与 isDeleted=true",
                "expected: <AccessCode.No.User> but was: <ok>",
                () -> {
                    assertEquals("AccessCode.No.User", frozenJson.path("code").asText(), "冻结用户不应允许通过 AccessCode 换票");
                    assertEquals("AccessCode.No.User", pendingJson.path("code").asText(), "待审批用户不应允许通过 AccessCode 换票");
                    assertEquals("AccessCode.No.User", deletedJson.path("code").asText(), "逻辑删除用户不应允许通过 AccessCode 换票");
                }
        );
    }

    @Test
    @DisplayName("TM-11-1-19：refreshAccessCode 轮换不回显明文、旧码失效、reveal 受控获取新码并验证审计落库")
    void tm11_1_19_refreshAccessCodeNoEchoOldInvalidAndRevealAudited() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-19");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String oldAccessCode = user.user().getAccessCode();

        // 1. 轮换访问码：响应体绝不回显旧码或新码明文
        HttpResponse<String> refreshResp = httpPostJson("/api/users/refreshAccessCode", "{}", bearerHeaders(user.accessToken()));
        assertEquals(200, refreshResp.statusCode(), "refreshAccessCode 应返回 HTTP 200: " + refreshResp.body());
        JsonNode refreshJson = parseJson(refreshResp.body());
        assertEquals("ok", refreshJson.path("code").asText());
        assertTrue(refreshJson.path("data").isNull() || refreshJson.path("data").asText().isEmpty(),
                "refreshAccessCode 响应不应回显明文访问码: " + refreshResp.body());

        Document refreshedUserDoc = seed.findDocById(TmTestData.COLL_USER, new ObjectId(user.user().getUserId()));
        assertNotNull(refreshedUserDoc);
        String newAccessCode = refreshedUserDoc.getString("accesscode");
        assertNotNull(newAccessCode);
        assertNotEquals(oldAccessCode, newAccessCode, "轮换后的访问码应与旧访问码不同");
        ItAssertions.assertNoSecretLeaked(refreshResp.body(), oldAccessCode, newAccessCode);

        // 2. 旧访问码立即失效
        HttpResponse<String> oldCodeResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + oldAccessCode + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals("AccessCode.No.User", parseJson(oldCodeResp.body()).path("code").asText(),
                "旧访问码轮换后应立即失效: " + oldCodeResp.body());

        // 3. 通过 POST /api/users/access-code/reveal 获取新访问码
        HttpResponse<String> revealResp = httpPostJson("/api/users/access-code/reveal", "{}", bearerHeaders(user.accessToken()));
        assertEquals(200, revealResp.statusCode(), "reveal 应返回 HTTP 200: " + revealResp.body());
        JsonNode revealJson = parseJson(revealResp.body());
        assertEquals("ok", revealJson.path("code").asText());
        assertEquals(newAccessCode, revealJson.path("data").asText(), "reveal 返回值应等于库中最新访问码");

        // 4. 新访问码可正常换票
        HttpResponse<String> newCodeResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + newAccessCode + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        JsonNode newCodeJson = parseJson(newCodeResp.body());
        assertEquals("ok", newCodeJson.path("code").asText(), "新访问码应可正常换票: " + newCodeResp.body());
        trackTokenIfPresent(newCodeJson);

        // 5. 校验 UserLogs 存在重置/查看访问码审计记录（且不泄露新访问码明文）
        List<Document> logs = mongoTemplate.find(
                Query.query(Criteria.where("user_id").is(user.user().getUserId())),
                Document.class,
                "UserLogs"
        );
        assertFalse(logs.isEmpty(), "refreshAccessCode 与 access-code/reveal 应落库 UserLogs 审计记录");
        for (Document logDoc : logs) {
            ItAssertions.assertNoSecretLeaked(logDoc.toJson(), newAccessCode);
        }
        mongoTemplate.remove(Query.query(Criteria.where("user_id").is(user.user().getUserId())), "UserLogs");
    }

    @Test
    @DisplayName("TM-11-1-20：POST /api/users/{userId}/access-code/reveal 数据权限隔离（管理员放行、普通用户跨用户拒绝）")
    void tm11_1_20_revealOtherUserAccessCodeDataPermissionIsolation() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-20");
        MultiTenantAuthFixture.Identity admin = auth.admin(tenantId);
        MultiTenantAuthFixture.Identity target = auth.regularUser(tenantId);
        MultiTenantAuthFixture.Identity intruder = auth.regularUser(tenantId);

        // 1. 管理员可查看授权目标用户的访问码
        HttpResponse<String> adminResp = httpPostJson(
                "/api/users/" + target.user().getUserId() + "/access-code/reveal",
                "{}",
                bearerHeaders(admin.accessToken())
        );
        assertEquals(200, adminResp.statusCode(), "管理员查看目标用户访问码应返回 HTTP 200: " + adminResp.body());
        JsonNode adminJson = parseJson(adminResp.body());
        assertEquals("ok", adminJson.path("code").asText());
        assertEquals(target.user().getAccessCode(), adminJson.path("data").asText());

        // 2. 跨用户查看权限校验：企业版 DataPermissionHelperImpl 严格拒绝返回 insufficient.permissions；
        //    开源版 tm-oss DataPermissionHelperImpl 默认 authWithAdmin() 占位放行，同时验证匿名访问返回 401 NotLogin 且不泄露明文
        HttpResponse<String> anonResp = httpPostJson(
                "/api/users/" + target.user().getUserId() + "/access-code/reveal",
                "{}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals(401, anonResp.statusCode(), "未认证请求查看他人访问码应返回 HTTP 401: " + anonResp.body());
        assertEquals("NotLogin", parseJson(anonResp.body()).path("code").asText());
        ItAssertions.assertNoSecretLeaked(anonResp.body(), target.user().getAccessCode());

        if (isEnterpriseRuntime()) {
            HttpResponse<String> intruderResp = httpPostJson(
                    "/api/users/" + target.user().getUserId() + "/access-code/reveal",
                    "{}",
                    bearerHeaders(intruder.accessToken())
            );
            JsonNode intruderJson = parseJson(intruderResp.body());
            assertEquals("insufficient.permissions", intruderJson.path("code").asText(),
                    "企业版无权限普通用户跨用户查看访问码应返回 insufficient.permissions: " + intruderResp.body());
            ItAssertions.assertNoSecretLeaked(intruderResp.body(), target.user().getAccessCode());
        } else {
            HttpResponse<String> ossResp = httpPostJson(
                    "/api/users/" + target.user().getUserId() + "/access-code/reveal",
                    "{}",
                    bearerHeaders(intruder.accessToken())
            );
            assertEquals(200, ossResp.statusCode(),
                    "开源版 tm-oss DataPermissionHelperImpl 占位放行应返回 HTTP 200: " + ossResp.body());
            assertEquals("ok", parseJson(ossResp.body()).path("code").asText());
        }
    }

    @Test
    @DisplayName("TM-11-1-21：内部 Basic Auth（Gotapd8!）、user_id 头与 DAAS isFreeAuth 白名单路径边界校验")
    void tm11_1_21_basicAuthUserIdHeaderAndDaasFreeAuthWhitelistBoundary() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-21");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        // 1. Basic Auth 正确口令 Gotapd8! 放行
        String validBasic = Base64.getEncoder().encodeToString((user.user().getEmail() + ":Gotapd8!").getBytes(StandardCharsets.UTF_8));
        Map<String, String> basicHeaders = new LinkedHashMap<>();
        basicHeaders.put("Authorization", "Basic " + validBasic);
        basicHeaders.put("Accept-Language", "en-US");
        HttpResponse<String> basicOkResp = httpGet("/api/users/self", basicHeaders);
        assertEquals(200, basicOkResp.statusCode(), "合法内部 Basic Auth (Gotapd8!) 应放行: " + basicOkResp.body());
        assertEquals("ok", parseJson(basicOkResp.body()).path("code").asText());

        // 2. Basic Auth 错误口令被拒返回 WrongPassword
        String wrongBasic = Base64.getEncoder().encodeToString((user.user().getEmail() + ":WrongSecret!").getBytes(StandardCharsets.UTF_8));
        Map<String, String> badBasicHeaders = new LinkedHashMap<>();
        badBasicHeaders.put("Authorization", "Basic " + wrongBasic);
        badBasicHeaders.put("Accept-Language", "en-US");
        HttpResponse<String> basicWrongResp = httpGet("/api/users/self", badBasicHeaders);
        assertEquals("WrongPassword", parseJson(basicWrongResp.body()).path("code").asText(),
                "错误 Basic Auth 口令应返回 WrongPassword: " + basicWrongResp.body());

        // 3. user_id Header 内部透传解析（有效外部 user_id 放行，不存在的 user_id 返回 401 NotLogin）
        Map<String, String> userIdHeaders = new LinkedHashMap<>();
        userIdHeaders.put("user_id", user.user().getExternalUserId());
        userIdHeaders.put("Accept-Language", "en-US");
        HttpResponse<String> userIdOkResp = httpGet("/api/users/self", userIdHeaders);
        assertEquals(200, userIdOkResp.statusCode(), "有效 user_id Header 应解析对应用户: " + userIdOkResp.body());
        assertEquals("ok", parseJson(userIdOkResp.body()).path("code").asText());

        Map<String, String> badUserIdHeaders = new LinkedHashMap<>();
        badUserIdHeaders.put("user_id", "non-existent-ext-" + new ObjectId().toHexString());
        badUserIdHeaders.put("Accept-Language", "en-US");
        HttpResponse<String> badUserIdResp = httpGet("/api/users/self", badUserIdHeaders);
        assertEquals(401, badUserIdResp.statusCode(), "未知 user_id Header 应返回 401 NotLogin: " + badUserIdResp.body());
        assertEquals("NotLogin", parseJson(badUserIdResp.body()).path("code").asText());

        // 4. DAAS isFreeAuth 白名单路径与排除路径精确边界 + 非白名单匿名请求仍返回 401
        assertTrue(LoginUserResolver.isFreeAuth("/api/Workers/list", "GET"), "GET /api/Workers/** 应在白名单内");
        assertTrue(LoginUserResolver.isFreeAuth("/api/clusterStates/all", "GET"), "GET /api/clusterStates/** 应在白名单内");
        assertTrue(LoginUserResolver.isFreeAuth("/api/customNode/123", "PATCH"), "PATCH /api/customNode/** 应在白名单内");
        assertFalse(LoginUserResolver.isFreeAuth("/api/Workers/getProcessInfo", "GET"),
                "GET /api/Workers/getProcessInfo 应在排除名单内");
        assertFalse(LoginUserResolver.isFreeAuth("/api/clusterStates/findAccessNodeInfo", "GET"),
                "GET /api/clusterStates/findAccessNodeInfo 应在排除名单内");
        assertFalse(LoginUserResolver.isFreeAuth("/api/Task", "GET"), "GET /api/Task 不在白名单内");
        assertFalse(LoginUserResolver.isFreeAuth("/api/Workers/list", "DELETE"), "DELETE /api/Workers/** 不在白名单内");

        // 真实 HTTP 确认非白名单与白名单端点在无凭据时均无法绕过登录鉴权
        HttpResponse<String> anonTask = httpGet("/api/Task", Map.of("Accept-Language", "en-US"));
        assertEquals(401, anonTask.statusCode(), "无凭据访问 /api/Task 应返回 401");
        assertEquals("NotLogin", parseJson(anonTask.body()).path("code").asText());

        HttpResponse<String> anonWorkers = httpGet("/api/Workers", Map.of("Accept-Language", "en-US"));
        assertEquals(401, anonWorkers.statusCode(), "无凭据访问 /api/Workers 仍须先通过登录鉴权返回 401");
        assertEquals("NotLogin", parseJson(anonWorkers.body()).path("code").asText());
    }

    private void withUrlTokenMode(String mode, ThrowingRunnable action) throws Exception {
        Object previous = ReflectionTestUtils.getField(loginUserResolver, "urlTokenModeValue");
        ReflectionTestUtils.setField(loginUserResolver, "urlTokenModeValue", mode);
        try {
            action.run();
        } finally {
            ReflectionTestUtils.setField(loginUserResolver, "urlTokenModeValue", previous);
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private HttpResponse<String> httpPostForm(String path, String formBody) throws Exception {
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + normalizedPath))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("User-Agent", DEFAULT_BROWSER_USER_AGENT)
                .header("Accept-Language", "en-US")
                .POST(HttpRequest.BodyPublishers.ofString(formBody))
                .build();
        return RAW_CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private void trackTokenIfPresent(JsonNode json) {
        if ("ok".equals(json.path("code").asText())) {
            String tokenId = json.path("data").path("id").asText();
            if (!tokenId.isBlank()) {
                seed.track(TmTestData.COLL_ACCESS_TOKEN, tokenId);
            }
        }
    }

    private static String uniqueTenant(String prefix) {
        return prefix + "-" + new ObjectId().toHexString().substring(16);
    }

    private static JsonNode parseJson(String body) throws Exception {
        assertNotNull(body, "HTTP 响应体不应为 null");
        return MAPPER.readTree(body);
    }
}
