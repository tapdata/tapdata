package com.tapdata.tm.user;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.accessToken.service.AccessTokenServiceImpl;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.testsupport.annotation.TmMongoL1;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-11.1 验收组三：单次会话挤占、滑动空闲超时与令牌生命周期（9 条 L1 真 Mongo 用例，追踪 {@code tapdata/tapdata-baseit#58}）。
 */
@TmMongoL1
@DisplayName("TM-11.1 验收组三：单次会话挤占、滑动空闲超时与令牌生命周期")
class SingleSessionAndIdleTimeoutIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String CAT_LOGIN = "Login";
    private static final String KEY_SINGLE_SESSION = "login.single.session";
    private static final String KEY_IDLE_TIMEOUT_MINUTES = "access.token.idle.timeout.minutes";

    @Autowired
    private AccessTokenServiceImpl accessTokenService;

    @Value("${access.token.ttl}")
    private Long configuredAccessTokenTtl;

    @BeforeEach
    void resetTtlCacheBefore() {
        invalidateAccessTokenTtlCache();
    }

    @AfterEach
    void resetTtlCacheAfter() {
        invalidateAccessTokenTtlCache();
    }

    @Test
    @DisplayName("TM-11-1-22：开启 loginSingleSessionEnable 后同用户二次登录使旧 USERNAME_LOGIN 令牌失效返 401，新令牌放行")
    void tm11_1_22_singleSessionEnabledEvictsPreviousUsernameLoginToken() throws Exception {
        seed.forceBuildProfile("DAAS");
        setSingleSessionEnabled(true);
        String tenantId = uniqueTenant("tm11-22");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        String token1 = loginAndTrack(user);
        assertEquals(200, httpGet("/api/users/self", bearerHeaders(token1)).statusCode());

        String token2 = loginAndTrack(user);
        assertNotEquals(token1, token2);

        // 旧令牌已从 MongoDB 移除且返回 401 NotLogin
        assertNull(seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token1), "单会话开启后二次登录应移除旧 USERNAME_LOGIN 令牌");
        HttpResponse<String> oldResp = httpGet("/api/users/self", bearerHeaders(token1));
        assertEquals(401, oldResp.statusCode(), "被挤占的旧令牌应返回 HTTP 401: " + oldResp.body());
        assertEquals("NotLogin", parseJson(oldResp.body()).path("code").asText());

        // 新令牌正常放行
        HttpResponse<String> newResp = httpGet("/api/users/self", bearerHeaders(token2));
        assertEquals(200, newResp.statusCode(), "新签发令牌应正常放行: " + newResp.body());
        assertEquals("ok", parseJson(newResp.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-23：开启 loginSingleSessionEnable 后二次密码登录仅清理 USERNAME_LOGIN，不误杀 ACCESS_CODE 令牌")
    void tm11_1_23_singleSessionEvictionPreservesAccessCodeToken() throws Exception {
        seed.forceBuildProfile("DAAS");
        setSingleSessionEnabled(true);
        String tenantId = uniqueTenant("tm11-23");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        // 通过 AccessCode 换取 ACCESS_CODE 令牌
        HttpResponse<String> acResp = httpPostJson(
                "/api/users/generatetoken",
                "{\"accesscode\":\"" + user.user().getAccessCode() + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        String accessCodeToken = parseJson(acResp.body()).path("data").path("id").asText();
        seed.track(TmTestData.COLL_ACCESS_TOKEN, accessCodeToken);

        String loginToken1 = loginAndTrack(user);
        String loginToken2 = loginAndTrack(user);

        // 第一次密码登录令牌被挤占，第二次密码登录令牌与 ACCESS_CODE 令牌均有效
        assertEquals(401, httpGet("/api/users/self", bearerHeaders(loginToken1)).statusCode());
        assertEquals(200, httpGet("/api/users/self", bearerHeaders(loginToken2)).statusCode());

        assertNotNull(seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, accessCodeToken),
                "单会话挤占不得删除该用户的 ACCESS_CODE 令牌");
        HttpResponse<String> acCheck = httpGet("/api/users/self", bearerHeaders(accessCodeToken));
        assertEquals(200, acCheck.statusCode(), "ACCESS_CODE 令牌在单会话挤占后仍应正常放行: " + acCheck.body());
        assertEquals("ok", parseJson(acCheck.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-24：关闭 loginSingleSessionEnable 时同用户多次登录多张 USERNAME_LOGIN 令牌共存")
    void tm11_1_24_singleSessionDisabledAllowsConcurrentUsernameLoginTokens() throws Exception {
        seed.forceBuildProfile("DAAS");
        setSingleSessionEnabled(false);
        String tenantId = uniqueTenant("tm11-24");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        String token1 = loginAndTrack(user);
        String token2 = loginAndTrack(user);
        assertNotEquals(token1, token2);

        assertNotNull(seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token1));
        assertNotNull(seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token2));

        HttpResponse<String> resp1 = httpGet("/api/users/self", bearerHeaders(token1));
        HttpResponse<String> resp2 = httpGet("/api/users/self", bearerHeaders(token2));
        assertEquals(200, resp1.statusCode(), "关闭单会话开关后 token1 应继续有效: " + resp1.body());
        assertEquals(200, resp2.statusCode(), "关闭单会话开关后 token2 应继续有效: " + resp2.body());
    }

    @Test
    @DisplayName("TM-11-1-25：USERNAME_LOGIN 令牌超过 TOKEN_IDLE_TIMEOUT_MINUTES 空闲阈值后访问被拒返 401")
    void tm11_1_25_usernameLoginTokenIdleTimeoutReturns401() throws Exception {
        seed.forceBuildProfile("DAAS");
        setIdleTimeoutMinutes(10);
        String tenantId = uniqueTenant("tm11-25");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        // 通过 seedRawBson 构造一条已空闲 11 分钟（超过 10 分钟阈值）的 USERNAME_LOGIN 令牌，避免真实 sleep
        String idleToken = "it-idle-expired-" + new ObjectId().toHexString();
        Date elevenMinAgo = new Date(System.currentTimeMillis() - Duration.ofMinutes(11).toMillis());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", idleToken)
                .append("ttl", 600L)
                .append("created", elevenMinAgo)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", elevenMinAgo)
                .append("authType", "username_login"));

        HttpResponse<String> resp = httpGet("/api/users/self", bearerHeaders(idleToken));
        assertEquals(401, resp.statusCode(), "空闲超过 10 分钟的 USERNAME_LOGIN 令牌应返回 HTTP 401: " + resp.body());
        assertEquals("NotLogin", parseJson(resp.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-26：TOKEN_IDLE_TIMEOUT_MINUTES 变更与 30 秒本地缓存窗口边界验证")
    void tm11_1_26_idleTimeoutSettingsChangeAnd30SecondCacheWindow() throws Exception {
        seed.forceBuildProfile("DAAS");
        setIdleTimeoutMinutes(30);
        String tenantId = uniqueTenant("tm11-26");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        // 构造空闲 10 分钟的 USERNAME_LOGIN 令牌（在 30 分钟内有效，在 5 分钟内过期）
        String token = "it-cache-window-" + new ObjectId().toHexString();
        Date tenMinAgo = new Date(System.currentTimeMillis() - Duration.ofMinutes(10).toMillis());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", token)
                .append("ttl", 1800L)
                .append("created", tenMinAgo)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", tenMinAgo)
                .append("authType", "username_login"));

        // 1. 首次被动验证（X-User-Activity: 0 避免刷新 last_updated），命中并缓存 30 分钟（1800s）
        HttpResponse<String> firstResp = httpGet("/api/users/self", passiveBearerHeaders(token));
        assertEquals(200, firstResp.statusCode(), "30 分钟阈值下空闲 10 分钟应放行: " + firstResp.body());

        // 2. 将库中 TOKEN_IDLE_TIMEOUT_MINUTES 收紧为 5 分钟，但不过期 30 秒本地缓存 -> 仍沿用旧缓存 1800s 放行
        seed.upsertSetting(CAT_LOGIN, KEY_IDLE_TIMEOUT_MINUTES, "5");
        HttpResponse<String> withinCacheResp = httpGet("/api/users/self", passiveBearerHeaders(token));
        assertEquals(200, withinCacheResp.statusCode(), "30 秒本地缓存窗口内仍应沿用旧阈值 30 分钟放行: " + withinCacheResp.body());

        // 3. 回拨 cachedTtlAt 至 31 秒前模拟 30 秒缓存到期 -> 新阈值 5 分钟接管，空闲 10 分钟立即被拒返回 401
        ReflectionTestUtils.setField(accessTokenService, "cachedTtlAt", System.currentTimeMillis() - 31_000L);
        HttpResponse<String> afterCacheExpireResp = httpGet("/api/users/self", passiveBearerHeaders(token));
        assertEquals(401, afterCacheExpireResp.statusCode(), "30 秒缓存过期后新阈值 5 分钟应接管并返回 HTTP 401: " + afterCacheExpireResp.body());
        assertEquals("NotLogin", parseJson(afterCacheExpireResp.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-27：滑动续期 TTL/10 节流保护：未达 TTL/10 阈值的主动请求放行且不重写 last_updated")
    void tm11_1_27_slidingRefreshThrottledWithinTenthTtlWindow() throws Exception {
        seed.forceBuildProfile("DAAS");
        setIdleTimeoutMinutes(10); // TTL = 600s, TTL/10 = 60s
        String tenantId = uniqueTenant("tm11-27");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        String token = "it-throttle-skip-" + new ObjectId().toHexString();
        Date thirtySecAgo = new Date(System.currentTimeMillis() - Duration.ofSeconds(30).toMillis());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", token)
                .append("ttl", 600L)
                .append("created", thirtySecAgo)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", thirtySecAgo)
                .append("authType", "username_login"));

        HttpResponse<String> resp = httpGet("/api/users/self", bearerHeaders(token));
        assertEquals(200, resp.statusCode(), "未达节流阈值的主动请求应放行: " + resp.body());

        Document after = seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token);
        assertNotNull(after);
        assertEquals(thirtySecAgo.getTime(), after.getDate("last_updated").getTime(),
                "距上次活跃 30s < TTL/10(60s)，节流保护不应重写数据库 last_updated");
    }

    @Test
    @DisplayName("TM-11-1-28：滑动续期越过 TTL/10 阈值：主动业务请求放行并推进 MongoDB 中 last_updated")
    void tm11_1_28_slidingRefreshUpdatesLastUpdatedBeyondTenthTtlWindow() throws Exception {
        seed.forceBuildProfile("DAAS");
        setIdleTimeoutMinutes(10); // TTL = 600s, TTL/10 = 60s
        String tenantId = uniqueTenant("tm11-28");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        String token = "it-throttle-refresh-" + new ObjectId().toHexString();
        Date ninetySecAgo = new Date(System.currentTimeMillis() - Duration.ofSeconds(90).toMillis());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", token)
                .append("ttl", 600L)
                .append("created", ninetySecAgo)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", ninetySecAgo)
                .append("authType", "username_login"));

        long beforeCall = System.currentTimeMillis();
        HttpResponse<String> resp = httpGet("/api/users/self", bearerHeaders(token));
        assertEquals(200, resp.statusCode(), "超过 TTL/10 的主动请求应放行: " + resp.body());

        Document after = seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token);
        assertNotNull(after);
        long updatedMs = after.getDate("last_updated").getTime();
        assertTrue(updatedMs > ninetySecAgo.getTime() && updatedMs >= beforeCall - 1_000L,
                "超过 TTL/10(60s) 的主动请求应推进 last_updated，old=" + ninetySecAgo.getTime() + ", new=" + updatedMs);
    }

    @Test
    @DisplayName("TM-11-1-29：被动轮询头 X-User-Activity: 0 即使越过 TTL/10 阈值仍放行但跳过 last_updated 刷新")
    void tm11_1_29_passivePollingHeaderSkipsLastUpdatedRefresh() throws Exception {
        seed.forceBuildProfile("DAAS");
        setIdleTimeoutMinutes(10); // TTL = 600s, TTL/10 = 60s
        String tenantId = uniqueTenant("tm11-29");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        String token = "it-passive-poll-" + new ObjectId().toHexString();
        Date ninetySecAgo = new Date(System.currentTimeMillis() - Duration.ofSeconds(90).toMillis());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", token)
                .append("ttl", 600L)
                .append("created", ninetySecAgo)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", ninetySecAgo)
                .append("authType", "username_login"));

        HttpResponse<String> resp = httpGet("/api/users/self", passiveBearerHeaders(token));
        assertEquals(200, resp.statusCode(), "携带 X-User-Activity: 0 的有效令牌应正常放行: " + resp.body());

        Document after = seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token);
        assertNotNull(after);
        assertEquals(ninetySecAgo.getTime(), after.getDate("last_updated").getTime(),
                "X-User-Activity: 0 被动轮询即使超过 TTL/10 也不得刷新 last_updated");
    }

    @Test
    @DisplayName("TM-11-1-30：ACCESS_CODE 绝对有效期验证（不受滑动空闲超时提前踢出、超绝对 TTL 返 401、篡改/不存在返 401）")
    void tm11_1_30_accessCodeAbsoluteTtlImmuneToIdleTimeoutAndInvalidReturns401() throws Exception {
        seed.forceBuildProfile("DAAS");
        setIdleTimeoutMinutes(5); // 滑动空闲阈值仅 5 分钟
        String tenantId = uniqueTenant("tm11-30");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        long absTtlSeconds = configuredAccessTokenTtl != null ? configuredAccessTokenTtl : 1_209_600L;

        // 1. created 仅在 1 分钟前（远未到绝对 TTL），但 last_updated 已回拨至 20 分钟前（远超 5 分钟滑动空闲阈值）
        //    ACCESS_CODE 应只看 created + access.token.ttl，不受 TOKEN_IDLE_TIMEOUT_MINUTES 提前踢出
        String validAcToken = "it-ac-abs-ok-" + new ObjectId().toHexString();
        Date oneMinAgo = new Date(System.currentTimeMillis() - Duration.ofMinutes(1).toMillis());
        Date twentyMinAgo = new Date(System.currentTimeMillis() - Duration.ofMinutes(20).toMillis());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", validAcToken)
                .append("ttl", absTtlSeconds)
                .append("created", oneMinAgo)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", twentyMinAgo)
                .append("authType", "access_code"));

        HttpResponse<String> immuneResp = httpGet("/api/users/self", passiveBearerHeaders(validAcToken));
        assertEquals(200, immuneResp.statusCode(),
                "ACCESS_CODE 令牌未超绝对 TTL 时不应被滑动空闲超时提前踢出: " + immuneResp.body());
        assertEquals("ok", parseJson(immuneResp.body()).path("code").asText());

        // 2. created 超过绝对 TTL（access.token.ttl + 60s），即使 last_updated 是刚刚也应返 401 NotLogin
        String expiredAcToken = "it-ac-abs-exp-" + new ObjectId().toHexString();
        Date now = new Date();
        Date beyondAbsTtl = new Date(System.currentTimeMillis() - (absTtlSeconds + 60L) * 1000L);
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", expiredAcToken)
                .append("ttl", absTtlSeconds)
                .append("created", beyondAbsTtl)
                .append("userId", new ObjectId(user.user().getUserId()))
                .append("last_updated", now)
                .append("authType", "access_code"));

        HttpResponse<String> expiredResp = httpGet("/api/users/self", bearerHeaders(expiredAcToken));
        assertEquals(401, expiredResp.statusCode(), "超过绝对 TTL 的 ACCESS_CODE 令牌应返回 HTTP 401: " + expiredResp.body());
        assertEquals("NotLogin", parseJson(expiredResp.body()).path("code").asText());

        // 3. 篡改令牌与不存在令牌统一返 401 NotLogin
        HttpResponse<String> tamperedResp = httpGet("/api/users/self", bearerHeaders(validAcToken + "x"));
        assertEquals(401, tamperedResp.statusCode());
        assertEquals("NotLogin", parseJson(tamperedResp.body()).path("code").asText());

        HttpResponse<String> missingResp = httpGet("/api/users/self", bearerHeaders("non-existent-token-" + new ObjectId().toHexString()));
        assertEquals(401, missingResp.statusCode());
        assertEquals("NotLogin", parseJson(missingResp.body()).path("code").asText());
    }

    private void setSingleSessionEnabled(boolean enabled) {
        // 先经 upsertSetting 登记快照以便 @AfterEach 自动还原，再设置 Settings.open 字段
        seed.upsertSetting(CAT_LOGIN, KEY_SINGLE_SESSION, String.valueOf(enabled));
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("category").is(CAT_LOGIN).and("key").is(KEY_SINGLE_SESSION)),
                Update.update("open", enabled),
                TmTestData.COLL_SETTINGS
        );
        seed.evictAllCaches();
    }

    private void setIdleTimeoutMinutes(long minutes) {
        seed.upsertSetting(CAT_LOGIN, KEY_IDLE_TIMEOUT_MINUTES, String.valueOf(minutes));
        invalidateAccessTokenTtlCache();
    }

    private void invalidateAccessTokenTtlCache() {
        ReflectionTestUtils.setField(accessTokenService, "cachedTtlSeconds", -1L);
        ReflectionTestUtils.setField(accessTokenService, "cachedTtlAt", 0L);
    }

    private String loginAndTrack(MultiTenantAuthFixture.Identity identity) throws Exception {
        HttpResponse<String> resp = httpPostJson("/api/users/login", identity.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        assertEquals(200, resp.statusCode(), "密码登录应返回 HTTP 200: " + resp.body());
        JsonNode json = parseJson(resp.body());
        assertEquals("ok", json.path("code").asText(), "密码登录应返回 code=ok: " + resp.body());
        String token = json.path("data").path("id").asText();
        assertFalse(token.isBlank());
        seed.track(TmTestData.COLL_ACCESS_TOKEN, token);
        return token;
    }

    private static Map<String, String> passiveBearerHeaders(String token) {
        Map<String, String> headers = new LinkedHashMap<>(bearerHeaders(token));
        headers.put("X-User-Activity", "0");
        return headers;
    }

    private static String uniqueTenant(String prefix) {
        return prefix + "-" + new ObjectId().toHexString().substring(16);
    }

    private static JsonNode parseJson(String body) throws Exception {
        assertNotNull(body, "HTTP 响应体不应为 null");
        return MAPPER.readTree(body);
    }
}
