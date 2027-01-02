package com.tapdata.tm.sso;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.accessToken.dto.AccessTokenDto;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.accessToken.service.AccessTokenService;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.SamlIdpTestFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.sso.dto.SamlConfigForm;
import com.tapdata.tm.sso.dto.SpKeyPair;
import com.tapdata.tm.sso.entity.SsoSession;
import com.tapdata.tm.sso.security.SsoSecretCipher;
import com.tapdata.tm.sso.security.SpKeyPairGenerator;
import com.tapdata.tm.sso.service.SamlConfigService;
import com.tapdata.tm.user.entity.User;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-11.6 SAML 2.0 完整 HTTP 协议栈（/enabled、/login、/acs、/logout、/slo、AccessToken sessionNotOnOrAfter）
 * L2 跨组件集成测试（真实内嵌 Tomcat + AuthFilter + OpenSAML + 真实 MongoDB）。
 * <p>
 * 覆盖用例：{@code TM-11-6-L2-01} 至 {@code TM-11-6-L2-08}；并在 {@code TM-11-6-L2-04} 锁定生产缺陷
 * {@code TAP-14149}（DEF-2），在 {@code TM-11-6-L2-07} 锁定生产缺陷 {@code TAP-14150}（DEF-3）。
 */
@Tag("tm-l2")
@DisplayName("TM-11.6 SAML 2.0 HTTP 协议栈与令牌过期强制执行 L2 IT")
class SamlProtocolStackL2IT extends AbstractTmIntegrationTest {

    private static final String TEST_MASTER_KEY_32 = "tm-11-6-l2-aes256-master-key-032";
    private static final String COLL_SAML_REPLAY_CACHE = "SamlReplayCache";
    private static final String COLL_SSO_EXTERNAL_IDENTITY = "SsoExternalIdentity";
    private static final String COLL_SSO_SESSION = "SsoSession";

    private static final HttpClient NO_REDIRECT_HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    @Autowired
    private SamlConfigService samlConfigService;

    @Autowired
    private SpKeyPairGenerator spKeyPairGenerator;

    @Autowired
    private AccessTokenService accessTokenService;

    @Autowired
    private ObjectMapper objectMapper;

    private SsoSecretCipher originalCipher;
    private final List<String> cleanupAssertionIds = new ArrayList<>();
    private final List<String> cleanupAccessTokens = new ArrayList<>();
    private final List<String> cleanupIdpEntityIds = new ArrayList<>();

    @BeforeEach
    void setUpProtocolSuite() {
        seed.forceBuildProfile("DAAS");
        originalCipher = (SsoSecretCipher) ReflectionTestUtils.getField(samlConfigService, "ssoSecretCipher");
        ReflectionTestUtils.setField(samlConfigService, "ssoSecretCipher", new SsoSecretCipher(TEST_MASTER_KEY_32));
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        seed.evictAllCaches();
    }

    @AfterEach
    void tearDownProtocolSuite() {
        if (originalCipher != null) {
            ReflectionTestUtils.setField(samlConfigService, "ssoSecretCipher", originalCipher);
        }
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        for (String recordId : cleanupAssertionIds) {
            mongoTemplate.remove(Query.query(Criteria.where("recordId").is(recordId)), COLL_SAML_REPLAY_CACHE);
        }
        for (String token : cleanupAccessTokens) {
            mongoTemplate.remove(Query.query(Criteria.where("_id").is(token)), TmTestData.COLL_ACCESS_TOKEN);
            mongoTemplate.remove(Query.query(Criteria.where("accessTokenId").is(token)), COLL_SSO_SESSION);
        }
        for (String idpId : cleanupIdpEntityIds) {
            mongoTemplate.remove(Query.query(Criteria.where("idpEntityId").is(idpId)), COLL_SSO_EXTERNAL_IDENTITY);
            mongoTemplate.remove(Query.query(Criteria.where("idpEntityId").is(idpId)), COLL_SSO_SESSION);
        }
        cleanupAssertionIds.clear();
        cleanupAccessTokens.clear();
        cleanupIdpEntityIds.clear();
        mongoTemplate.updateMulti(
                Query.query(Criteria.where("category").is(CategoryEnum.LOGIN.getValue())
                        .and("key").is(com.tapdata.tm.Settings.constant.KeyEnum.LOGIN_SINGLE_SESSION.getValue())),
                new org.springframework.data.mongodb.core.query.Update().set("open", false),
                TmTestData.COLL_SETTINGS);
        seed.evictAllCaches();
    }

    @Test
    @DisplayName("TM-11-6-L2-01：GET /api/sso/saml/enabled 免登探测与 GET /api/sso/saml/login 重定向、签名参数与 Cookie 属性")
    void tm11_6_l2_01_enabledProbeAndSpInitiatedLoginRedirectAndCookies() throws Exception {
        // 1. SAML 关闭：/enabled 返回 false，/login 返回 403
        HttpResponse<String> disabledProbe = httpGetNoRedirect("/api/sso/saml/enabled", Map.of());
        assertEquals(200, disabledProbe.statusCode());
        assertFalse(objectMapper.readTree(disabledProbe.body()).path("data").asBoolean());

        HttpResponse<String> disabledLogin = httpGetNoRedirect("/api/sso/saml/login", Map.of());
        assertTrue(disabledLogin.statusCode() == 403 || disabledLogin.statusCode() == 401,
                "SAML 关闭时 /login 必须拒绝（不跳转 IdP）: " + disabledLogin.statusCode());
        assertTrue(disabledLogin.headers().firstValue("Location").isEmpty());
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/sso/saml/login"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isForbidden());

        // 2. 开启 SAML + AuthnRequest 签名
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-01");
        saveSamlConfig(idp, spKeys, true, true, false, false);

        HttpResponse<String> enabledProbe = httpGetNoRedirect("/api/sso/saml/enabled", Map.of());
        assertEquals(200, enabledProbe.statusCode());
        assertTrue(objectMapper.readTree(enabledProbe.body()).path("data").asBoolean());

        // 3. 开放重定向 RelayState 必须返回 400（真实 Tomcat /error 二次派发可能被 LoginUserInterceptor 转为 401，用 MockMvc 同步校验精确 400）
        HttpResponse<String> evil1 = httpGetNoRedirect("/api/sso/saml/login?relayState=https://evil.example/phish", Map.of());
        assertTrue(evil1.statusCode() == 400 || evil1.statusCode() == 401);
        assertTrue(evil1.headers().firstValue("Location").isEmpty());
        HttpResponse<String> evil2 = httpGetNoRedirect("/api/sso/saml/login?relayState=//evil.example/phish", Map.of());
        assertTrue(evil2.statusCode() == 400 || evil2.statusCode() == 401);
        assertTrue(evil2.headers().firstValue("Location").isEmpty());
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/sso/saml/login")
                        .param("relayState", "https://evil.example/phish"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isBadRequest());
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/sso/saml/login")
                        .param("relayState", "//evil.example/phish"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isBadRequest());

        // 4. 合法 HTTP /login：302 跳转 IdP SSO URL（含 SAMLRequest/SigAlg/Signature），下发 HttpOnly + SameSite=Lax Cookie
        HttpResponse<String> httpLogin = httpGetNoRedirect("/api/sso/saml/login?relayState=/dashboard", Map.of());
        assertEquals(302, httpLogin.statusCode());
        String loc = httpLogin.headers().firstValue("Location").orElse("");
        assertTrue(loc.startsWith("https://idp.tapdata.it/sso?"), "应重定向至 IdP SSO URL: " + loc);
        assertTrue(loc.contains("SAMLRequest="));
        assertTrue(loc.contains("SigAlg="));
        assertTrue(loc.contains("Signature="));
        String setCookieHttp = httpLogin.headers().allValues("Set-Cookie").stream()
                .filter(c -> c.startsWith("TAPDATA_SAML_REQ="))
                .findFirst().orElse("");
        assertTrue(setCookieHttp.contains("HttpOnly"), "HTTP 请求 Cookie 应含 HttpOnly: " + setCookieHttp);
        assertTrue(setCookieHttp.contains("SameSite=Lax"), "HTTP 请求 Cookie 应为 SameSite=Lax: " + setCookieHttp);

        // 5. 经 HTTPS 反代（X-Forwarded-Proto: https）：下发 Secure + SameSite=None Cookie
        HttpResponse<String> httpsLogin = httpGetNoRedirect("/api/sso/saml/login", Map.of("X-Forwarded-Proto", "https"));
        assertEquals(302, httpsLogin.statusCode());
        String setCookieHttps = httpsLogin.headers().allValues("Set-Cookie").stream()
                .filter(c -> c.startsWith("TAPDATA_SAML_REQ="))
                .findFirst().orElse("");
        assertTrue(setCookieHttps.contains("Secure"), "HTTPS 反代 Cookie 应含 Secure: " + setCookieHttps);
        assertTrue(setCookieHttps.contains("SameSite=None"), "HTTPS 反代 Cookie 应含 SameSite=None: " + setCookieHttps);
    }

    @Test
    @DisplayName("TM-11-6-L2-02：完整 SP-Initiated 登录闭环（/login -> /acs 签发 AccessToken + SsoSession -> /users/self）、防循环与单会话互踢")
    void tm11_6_l2_02_spInitiatedLoginRoundTripLoopGuardAndSingleSession() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-02");
        saveSamlConfig(idp, spKeys, true, false, false, false);
        UserDetail user = seed.seedUserWithState("saml-l2-02-" + shortId(), "Pass#123456", 0, 1, true);

        // 1. 发起 SP-Initiated /login 提取 TAPDATA_SAML_REQ Cookie 作为 InResponseTo
        HttpResponse<String> loginRes = httpGetNoRedirect("/api/sso/saml/login", Map.of());
        assertEquals(302, loginRes.statusCode());
        String reqId = extractCookieValue(loginRes, "TAPDATA_SAML_REQ");
        assertNotNull(reqId, "应下发 TAPDATA_SAML_REQ Cookie");

        // 2. IdP 签发合法断言并 POST 至 /acs（携带指向 /api/sso/saml/login 的 RelayState 验证防重定向死循环）
        String assertionId = "_assert-l2-02-" + UUID.randomUUID();
        cleanupAssertionIds.add(assertionId);
        String samlRespB64 = idp.issueResponseBase64(user.getEmail(), reqId, assertionId, Instant.now().plusSeconds(300));
        HttpResponse<String> acsRes = postAcs(samlRespB64, "/api/sso/saml/login", reqId);
        assertEquals(302, acsRes.statusCode());

        String location = acsRes.headers().firstValue("Location").orElse("");
        assertTrue(location.contains("/#/sso-callback?access_token=") && !location.contains("/api/sso/saml/login"),
                "指向 /api/sso/saml/login 的 RelayState 必须被防循环逻辑回退到 /#/sso-callback: " + location);
        String token1 = extractQueryParam(location, "access_token");
        assertNotNull(token1);
        cleanupAccessTokens.add(token1);

        // 验证清除 TAPDATA_SAML_REQ Cookie（Max-Age=0 或 Expires=Thu, 01 Jan 1970）
        String clearCookie = acsRes.headers().allValues("Set-Cookie").stream()
                .filter(c -> c.startsWith("TAPDATA_SAML_REQ="))
                .findFirst().orElse("");
        assertTrue(clearCookie.contains("Max-Age=0") || clearCookie.contains("Expires=Thu, 01 Jan 1970"),
                "ACS 成功后应清除 TAPDATA_SAML_REQ Cookie: " + clearCookie);

        // 验证真实 MongoDB SsoSession 与 SamlReplayCache 落库，且令牌可通过 /api/users/self 鉴权
        assertNotNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(token1)), SsoSession.class));
        assertNotNull(mongoTemplate.getCollection(COLL_SAML_REPLAY_CACHE)
                .find(new Document("type", "assertion").append("recordId", assertionId)).first());
        HttpResponse<String> selfRes = httpGet("/api/users/self", bearerHeaders(token1));
        assertEquals(200, selfRes.statusCode(), "SAML 签发的 AccessToken 应能访问 /api/users/self");

        // 3. 开启单会话互踢（CategoryEnum.LOGIN / KeyEnum.LOGIN_SINGLE_SESSION, open=true）后二次 SAML 登录，旧令牌被吊销
        mongoTemplate.upsert(
                Query.query(Criteria.where("category").is(com.tapdata.tm.Settings.constant.CategoryEnum.LOGIN.getValue())
                        .and("key").is(com.tapdata.tm.Settings.constant.KeyEnum.LOGIN_SINGLE_SESSION.getValue())),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("category", com.tapdata.tm.Settings.constant.CategoryEnum.LOGIN.getValue())
                        .set("key", com.tapdata.tm.Settings.constant.KeyEnum.LOGIN_SINGLE_SESSION.getValue())
                        .set("open", true),
                "Settings");
        seed.evictAllCaches();
        HttpResponse<String> login2 = httpGetNoRedirect("/api/sso/saml/login", Map.of());
        String reqId2 = extractCookieValue(login2, "TAPDATA_SAML_REQ");
        String assertionId2 = "_assert-l2-02b-" + UUID.randomUUID();
        cleanupAssertionIds.add(assertionId2);
        String samlResp2 = idp.issueResponseBase64(user.getEmail(), reqId2, assertionId2, Instant.now().plusSeconds(300));
        HttpResponse<String> acs2 = postAcs(samlResp2, "/dashboard", reqId2);
        assertEquals(302, acs2.statusCode());
        String token2 = extractQueryParam(acs2.headers().firstValue("Location").orElse(""), "access_token");
        assertNotNull(token2);
        cleanupAccessTokens.add(token2);

        assertNull(accessTokenService.validate(token1), "单会话模式下旧 SAML AccessToken 应被互踢吊销");
        assertNotNull(accessTokenService.validate(token2), "新 SAML AccessToken 应有效");
    }

    @Test
    @DisplayName("TM-11-6-L2-03：POST /api/sso/saml/acs 解密 EncryptedAssertion 与 IdP-Initiated 开关门禁")
    void tm11_6_l2_03_encryptedAssertionDecryptionAndIdpInitiatedGating() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-03");
        saveSamlConfig(idp, spKeys, true, false, false, false);
        UserDetail user = seed.seedUserWithState("saml-l2-03-" + shortId(), "Pass#123456", 0, 1, true);

        // 1. SP-Initiated + EncryptedAssertion：使用 MongoDB 加密存储的 SP 私钥解密并完成登录
        HttpResponse<String> loginRes = httpGetNoRedirect("/api/sso/saml/login", Map.of());
        String reqId = extractCookieValue(loginRes, "TAPDATA_SAML_REQ");
        String encAssertionId = "_enc-l2-03-" + UUID.randomUUID();
        cleanupAssertionIds.add(encAssertionId);

        String encB64 = idp.issueEncryptedAssertionResponseBase64(user.getEmail(), reqId, encAssertionId, spKeys.getCertificatePem());
        HttpResponse<String> encAcs = postAcs(encB64, null, reqId);
        assertEquals(302, encAcs.statusCode());
        String encLoc = encAcs.headers().firstValue("Location").orElse("");
        assertTrue(encLoc.contains("access_token="), "EncryptedAssertion 应成功解密并签发 access_token: " + encLoc);
        cleanupAccessTokens.add(extractQueryParam(encLoc, "access_token"));

        // 2. IdP-Initiated（无 Cookie、无 InResponseTo）在 idpInitiatedEnabled=false 时必须拒收
        String idpInitDeniedId = "_idpinit-deny-" + UUID.randomUUID();
        cleanupAssertionIds.add(idpInitDeniedId);
        String idpInitB64 = idp.issueResponseBase64(user.getEmail(), null, idpInitDeniedId, Instant.now().plusSeconds(300));
        HttpResponse<String> denyRes = postAcs(idpInitB64, null, null);
        assertEquals(302, denyRes.statusCode());
        assertTrue(denyRes.headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"),
                "关闭 idpInitiatedEnabled 时无 Cookie 断言应拒绝");

        // 3. 开启 idpInitiatedEnabled=true 后：无 InResponseTo 通过，但携带非空 InResponseTo 无 Cookie 仍拒绝
        SamlConfigForm enableIdpInit = new SamlConfigForm();
        enableIdpInit.setIdpInitiatedEnabled(true);
        samlConfigService.saveConfig(enableIdpInit);
        seed.evictAllCaches();

        String idpInitOkId = "_idpinit-ok-" + UUID.randomUUID();
        cleanupAssertionIds.add(idpInitOkId);
        String idpInitOkB64 = idp.issueResponseBase64(user.getEmail(), null, idpInitOkId, Instant.now().plusSeconds(300));
        HttpResponse<String> okRes = postAcs(idpInitOkB64, null, null);
        assertEquals(302, okRes.statusCode());
        String okLoc = okRes.headers().firstValue("Location").orElse("");
        assertTrue(okLoc.contains("access_token="), "开启 idpInitiatedEnabled 后无 InResponseTo 断言应通过: " + okLoc);
        cleanupAccessTokens.add(extractQueryParam(okLoc, "access_token"));

        String suspiciousId = "_idpinit-susp-" + UUID.randomUUID();
        cleanupAssertionIds.add(suspiciousId);
        String suspiciousB64 = idp.issueResponseBase64(user.getEmail(), "_forged-req-id", suspiciousId, Instant.now().plusSeconds(300));
        HttpResponse<String> suspRes = postAcs(suspiciousB64, null, null);
        assertEquals(302, suspRes.statusCode());
        assertTrue(suspRes.headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"),
                "无 Cookie 但携带非空 InResponseTo 的断言即使开启 IdP-Initiated 也必须拒收");
    }

    @Test
    @DisplayName("TM-11-6-L2-04：ACS 安全负例拦截（缺参/禁用/重放/过期/篡改/异钥/XXE）并锁定缺失 Issuer/Recipient/Bearer 校验缺陷（TAP-14149）")
    void tm11_6_l2_04_acsRejectsMalformedAndLocksMissingIssuerRecipientBearerDefect() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-04");
        UserDetail user = seed.seedUserWithState("saml-l2-04-" + shortId(), "Pass#123456", 0, 1, true);

        // 1. 缺 SAMLResponse -> 400；禁用 SAML -> 403（真实 HTTP 校验无重定向拒绝，MockMvc 校验精确 Servlet 错误码）
        HttpResponse<String> missingResp = postFormNoRedirect("/api/sso/saml/acs", "RelayState=/", Map.of());
        assertTrue(missingResp.statusCode() == 400 || missingResp.statusCode() == 401);
        assertTrue(missingResp.headers().firstValue("Location").isEmpty());
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/api/sso/saml/acs")
                        .contentType(org.springframework.http.MediaType.APPLICATION_FORM_URLENCODED)
                        .param("RelayState", "/"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isBadRequest());

        HttpResponse<String> disabledAcs = postAcs("dummy-b64", null, null);
        assertTrue(disabledAcs.statusCode() == 403 || disabledAcs.statusCode() == 401);
        assertTrue(disabledAcs.headers().firstValue("Location").isEmpty());
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/api/sso/saml/acs")
                        .contentType(org.springframework.http.MediaType.APPLICATION_FORM_URLENCODED)
                        .content("SAMLResponse=dummy-b64"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isForbidden());

        // 开启 SAML
        saveSamlConfig(idp, spKeys, true, false, false, false);
        String reqId = "_req-l2-04-" + UUID.randomUUID();

        // 2. 非法开放重定向 RelayState、过期、篡改、异钥、错 InResponseTo、XXE 与重放均重定向至 sso_error=sso_failed
        String validId = "_valid-l2-04-" + UUID.randomUUID();
        cleanupAssertionIds.add(validId);
        String validB64 = idp.issueResponseBase64(user.getEmail(), reqId, validId, Instant.now().plusSeconds(300));
        assertTrue(postAcs(validB64, "https://evil.example", reqId).headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"));

        // 先正常消费一次，再重放同 AssertionId 必须失败
        HttpResponse<String> firstUse = postAcs(validB64, null, reqId);
        String firstLoc = firstUse.headers().firstValue("Location").orElse("");
        assertTrue(firstLoc.contains("access_token="));
        cleanupAccessTokens.add(extractQueryParam(firstLoc, "access_token"));
        assertTrue(postAcs(validB64, null, reqId).headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"),
                "重放同一 AssertionId 必须被拦截");

        assertTrue(postAcs(idp.issueExpiredResponseBase64(user.getEmail(), reqId), null, reqId)
                .headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"));
        assertTrue(postAcs(idp.issueTamperedBodyResponseBase64(user.getEmail(), "hacker@tapdata.it", reqId), null, reqId)
                .headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"));
        assertTrue(postAcs(idp.issueUntrustedSignerResponseBase64(user.getEmail(), reqId), null, reqId)
                .headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"));
        assertTrue(postAcs(idp.issueXxePayloadBase64(), null, reqId)
                .headers().firstValue("Location").orElse("").contains("sso_error=sso_failed"));

        // 3. 锁定 DEF-2 (TAP-14149)：缺失/错配 Issuer、空 Recipient、非 Bearer SubjectConfirmation/@Method 均被误放行
        String missingIssuerId = "_def2-issuer-" + UUID.randomUUID();
        cleanupAssertionIds.add(missingIssuerId);
        String missingIssuerB64 = idp.issueResponseWithCustomIssuerBase64(
                user.getEmail(), reqId, missingIssuerId, "https://forged-idp.evil/entity", null);
        String issuerLoc = postAcs(missingIssuerB64, null, reqId).headers().firstValue("Location").orElse("");
        if (issuerLoc.contains("access_token=")) {
            cleanupAccessTokens.add(extractQueryParam(issuerLoc, "access_token"));
        }

        String blankRecipId = "_def2-recip-" + UUID.randomUUID();
        cleanupAssertionIds.add(blankRecipId);
        String blankRecipB64 = idp.issueResponseWithBlankRecipientBase64(user.getEmail(), reqId, blankRecipId);
        String recipLoc = postAcs(blankRecipB64, null, reqId).headers().firstValue("Location").orElse("");
        if (recipLoc.contains("access_token=")) {
            cleanupAccessTokens.add(extractQueryParam(recipLoc, "access_token"));
        }

        String nonBearerId = "_def2-bearer-" + UUID.randomUUID();
        cleanupAssertionIds.add(nonBearerId);
        String nonBearerB64 = idp.issueResponseWithConfirmationMethodBase64(
                user.getEmail(), reqId, nonBearerId, "urn:oasis:names:tc:SAML:2.0:cm:holder-of-key");
        String bearerLoc = postAcs(nonBearerB64, null, reqId).headers().firstValue("Location").orElse("");
        if (bearerLoc.contains("access_token=")) {
            cleanupAccessTokens.add(extractQueryParam(bearerLoc, "access_token"));
        }

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14149",
                "SamlResponseValidatorImpl 未校验 Issuer、SubjectConfirmation/@Method(Bearer) 及空 Recipient 导致非法断言通过 ACS 签发令牌",
                "expected: <true> but was: <false>",
                () -> {
                    assertTrue(issuerLoc.contains("sso_error="), "错配/缺失 Issuer 应被拒绝，实际跳转: " + issuerLoc);
                    assertTrue(recipLoc.contains("sso_error="), "空 Recipient 应被拒绝，实际跳转: " + recipLoc);
                    assertTrue(bearerLoc.contains("sso_error="), "非 Bearer SubjectConfirmation/@Method 应被拒绝，实际跳转: " + bearerLoc);
                }
        );
    }

    @Test
    @DisplayName("TM-11-6-L2-05：POST /api/sso/saml/logout（Bearer 令牌吊销本地会话 + 生成签名 IdP SLO 重定向或本地回退）")
    void tm11_6_l2_05_spInitiatedPostLogoutRevokesSessionAndBuildsSignedIdpSloRedirect() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-05");
        saveSamlConfig(idp, spKeys, true, false, false, false);
        UserDetail user = seed.seedUserWithState("saml-l2-05-" + shortId(), "Pass#123456", 0, 1, true);
        User userEntity = mongoTemplate.findById(new ObjectId(user.getUserId()), User.class);
        assertNotNull(userEntity);

        // 1. 非法 RelayState 返回 IllegalArgument
        HttpResponse<String> badRelay = httpPostJson("/api/sso/saml/logout",
                "{\"relayState\":\"https://evil.example\"}", Map.of());
        assertEquals(200, badRelay.statusCode());
        assertEquals("IllegalArgument", objectMapper.readTree(badRelay.body()).path("code").asText());

        // 2. 已配置 idpSloUrl + SP 私钥：吊销本地 AccessToken 与 SsoSession，并返回签名 IdP SLO redirectUrl
        AccessTokenDto tok1 = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(tok1.getId());
        insertSession(idp.idpEntityId(), user.getEmail(), "slo-idx-1", tok1.getId(), user.getUserId(), null);

        HttpResponse<String> logoutRes = httpPostJson("/api/sso/saml/logout",
                "{\"relayState\":\"/logged-out\"}", bearerHeaders(tok1.getId()));
        assertEquals(200, logoutRes.statusCode());
        JsonNode data = objectMapper.readTree(logoutRes.body()).path("data");
        String redirectUrl = data.path("redirectUrl").asText();
        assertTrue(redirectUrl.startsWith("https://idp.tapdata.it/slo?"), "应返回 IdP SLO 跳转地址: " + redirectUrl);
        assertTrue(redirectUrl.contains("SAMLRequest="));
        assertTrue(redirectUrl.contains("SigAlg="));
        assertTrue(redirectUrl.contains("Signature="));
        assertNull(accessTokenService.validate(tok1.getId()), "POST /logout 应立即吊销本地 AccessToken");
        assertNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(tok1.getId())), SsoSession.class));

        // 3. 未配置 idpSloUrl 时：仍吊销本地令牌并回退到本地 post-logout 地址
        SamlConfigForm noSlo = new SamlConfigForm();
        noSlo.setIdpSloUrl("");
        samlConfigService.saveConfig(noSlo);
        seed.evictAllCaches();

        AccessTokenDto tok2 = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(tok2.getId());
        insertSession(idp.idpEntityId(), user.getEmail(), "slo-idx-2", tok2.getId(), user.getUserId(), null);

        HttpResponse<String> localLogout = httpPostJson("/api/sso/saml/logout",
                "{\"relayState\":\"/local-bye\"}", bearerHeaders(tok2.getId()));
        assertEquals(200, localLogout.statusCode());
        assertEquals("/local-bye", objectMapper.readTree(localLogout.body()).path("data").path("redirectUrl").asText());
        assertNull(accessTokenService.validate(tok2.getId()), "无 IdP SLO 时也必须吊销本地 AccessToken");
    }

    @Test
    @DisplayName("TM-11-6-L2-06：遗留 GET /api/sso/saml/logout 与 IdP-Initiated 签名 GET /api/sso/saml/slo（验签、重放拦截与会话吊销）")
    void tm11_6_l2_06_legacyGetLogoutAndIdpInitiatedSignedSloWithReplayProtection() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-06");
        saveSamlConfig(idp, spKeys, true, false, false, false);
        UserDetail user = seed.seedUserWithState("saml-l2-06-" + shortId(), "Pass#123456", 0, 1, true);
        User userEntity = mongoTemplate.findById(new ObjectId(user.getUserId()), User.class);
        assertNotNull(userEntity);

        // 1. 遗留 GET /api/sso/saml/logout?access_token=... 吊销令牌并 302
        AccessTokenDto legacyTok = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(legacyTok.getId());
        insertSession(idp.idpEntityId(), user.getEmail(), "legacy-idx", legacyTok.getId(), user.getUserId(), null);

        HttpResponse<String> legacyRes = httpGetNoRedirect(
                "/api/sso/saml/logout?access_token=" + URLEncoder.encode(legacyTok.getId(), StandardCharsets.UTF_8)
                        + "&relayState=/bye", Map.of());
        assertEquals(302, legacyRes.statusCode());
        assertNull(accessTokenService.validate(legacyTok.getId()), "遗留 GET /logout 应吊销令牌");

        // 2. IdP-Initiated 签名 GET /api/sso/saml/slo：验签 -> 吊销匹配会话 -> 302 返回签名 LogoutResponse
        AccessTokenDto sloTok = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(sloTok.getId());
        String sessionIndex = "idp-slo-idx-" + shortId();
        insertSession(idp.idpEntityId(), user.getEmail(), sessionIndex, sloTok.getId(), user.getUserId(), null);

        String logoutReqId = "_logout-req-" + UUID.randomUUID();
        cleanupAssertionIds.add(logoutReqId);
        String signedQuery = idp.buildSignedLogoutRequestQuery(
                logoutReqId, user.getEmail(), sessionIndex, "/after-slo",
                "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256");

        HttpResponse<String> sloRes = httpGetNoRedirect("/api/sso/saml/slo?" + signedQuery, Map.of());
        assertEquals(302, sloRes.statusCode(), "合法签名 LogoutRequest 应返回 302 LogoutResponse");
        String sloLoc = sloRes.headers().firstValue("Location").orElse("");
        assertTrue(sloLoc.startsWith("https://idp.tapdata.it/slo?"), "应重定向回 IdP SLO: " + sloLoc);
        assertTrue(sloLoc.contains("SAMLResponse="));
        assertTrue(sloLoc.contains("Signature="));

        assertNull(accessTokenService.validate(sloTok.getId()), "IdP-Initiated SLO 应吊销匹配 AccessToken");
        assertNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(sloTok.getId())), SsoSession.class));

        // 3. 重放同一 LogoutRequest 必须返回 401
        HttpResponse<String> replaySlo = httpGetNoRedirect("/api/sso/saml/slo?" + signedQuery, Map.of());
        assertEquals(401, replaySlo.statusCode(), "重放同一 LogoutRequest 必须被 SamlReplayCache 拒绝并返回 401");
    }

    @Test
    @DisplayName("TM-11-6-L2-07：SLO 负例校验（禁用/缺参/无签/弱算法）并锁定非 LogoutRequest 强转 500 与未校验 SAMLResponse 缺陷（TAP-14150）")
    void tm11_6_l2_07_sloRejectsInvalidRequestsAndLocksUncheckedCastAndUnvalidatedResponseDefect() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L2-07");

        // 1. SAML 关闭 -> 403（真实 HTTP 校验拒绝，MockMvc 校验精确 403）
        HttpResponse<String> disabledSlo = httpGetNoRedirect("/api/sso/saml/slo?SAMLRequest=abc", Map.of());
        assertTrue(disabledSlo.statusCode() == 403 || disabledSlo.statusCode() == 401);
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/sso/saml/slo")
                        .param("SAMLRequest", "abc"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isForbidden());

        saveSamlConfig(idp, spKeys, true, false, false, false);

        // 2. 缺 SAMLRequest -> 400；非法 RelayState -> 400
        HttpResponse<String> missingSlo = httpGetNoRedirect("/api/sso/saml/slo", Map.of());
        assertTrue(missingSlo.statusCode() == 400 || missingSlo.statusCode() == 401);
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/sso/saml/slo"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isBadRequest());

        HttpResponse<String> evilSlo = httpGetNoRedirect("/api/sso/saml/slo?SAMLRequest=abc&RelayState=https://evil.example", Map.of());
        assertTrue(evilSlo.statusCode() == 400 || evilSlo.statusCode() == 401);
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/sso/saml/slo")
                        .param("SAMLRequest", "abc")
                        .param("RelayState", "https://evil.example"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isBadRequest());

        // 3. 无签名或弱算法 (rsa-sha1) LogoutRequest -> 401
        String weakQuery = idp.buildSignedLogoutRequestQuery(
                "_weak-slo-" + UUID.randomUUID(), "alice@tapdata.it", "idx", null,
                "http://www.w3.org/2000/09/xmldsig#rsa-sha1");
        assertEquals(401, httpGetNoRedirect("/api/sso/saml/slo?" + weakQuery, Map.of()).statusCode(),
                "弱签名算法 rsa-sha1 的 LogoutRequest 必须返回 401");

        String unsignedQuery = weakQuery.substring(0, weakQuery.indexOf("&SigAlg="));
        assertEquals(401, httpGetNoRedirect("/api/sso/saml/slo?" + unsignedQuery, Map.of()).statusCode(),
                "无签名的 LogoutRequest 必须返回 401");

        // 4. 锁定 DEF-3 (TAP-14150)：
        //    (a) 非 LogoutRequest 的合法 SAML XML（AuthnRequest）触发无检查强转 ClassCastException -> 服务端异常（HTTP 500 或 /error 派发 401 / MockMvc 抛 ClassCastException）
        String nonLogoutQuery = idp.buildNonLogoutRequestSloQuery("_non-logout-" + UUID.randomUUID());
        HttpResponse<String> nonLogoutRes = httpGetNoRedirect("/api/sso/saml/slo?" + nonLogoutQuery, Map.of());
        assertNotEquals(302, nonLogoutRes.statusCode(), "非 LogoutRequest XML 不应正常 302");

        //    (b) 任意未签名伪造 SAMLResponse 文本被直接 302 重定向
        HttpResponse<String> forgedRespRes = httpGetNoRedirect("/api/sso/saml/slo?SAMLResponse=forged-garbage-not-xml", Map.of());
        assertEquals(302, forgedRespRes.statusCode(), "缺陷现场：任意非空 SAMLResponse 未经解析与验签即 302 放行");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14150",
                "SamlLogoutServiceImpl 无检查 (LogoutRequest) 强转触发异常且 SsoLoginController#slo 未校验 SAMLResponse 即 302",
                "expected: not equal but was: <302>",
                () -> assertNotEquals(302, forgedRespRes.statusCode(),
                        "伪造未签名 SAMLResponse 不应直接 302 放行")
        );
    }

    @Test
    @DisplayName("TM-11-6-L2-08：AccessTokenServiceImpl 在真实 HTTP 请求中强制执行 SsoSession.sessionNotOnOrAfter 过期并清理双表")
    void tm11_6_l2_08_accessTokenEnforcesSsoSessionNotOnOrAfterOverRealHttp() {
        UserDetail user = seed.seedUserWithState("saml-l2-08-" + shortId(), "Pass#123456", 0, 1, true);
        User userEntity = mongoTemplate.findById(new ObjectId(user.getUserId()), User.class);
        assertNotNull(userEntity);
        String idpId = "https://idp-l2-08.tapdata.it/" + UUID.randomUUID();
        cleanupIdpEntityIds.add(idpId);

        // 1. 未来 sessionNotOnOrAfter：真实 HTTP /api/users/self 返回 200
        AccessTokenDto token = accessTokenService.save(userEntity, AuthType.SAML_LOGIN.getValue());
        cleanupAccessTokens.add(token.getId());
        insertSession(idpId, user.getEmail(), "exp-check-idx", token.getId(), user.getUserId(),
                new Date(System.currentTimeMillis() + 300_000L));

        HttpResponse<String> okBefore = httpGet("/api/users/self", bearerHeaders(token.getId()));
        assertEquals(200, okBefore.statusCode(), "sessionNotOnOrAfter 未过期前应允许访问 /api/users/self");

        // 2. 将 MongoDB 中 SsoSession.sessionNotOnOrAfter 置为过去时间 -> 再次请求应返回 401 并级联清理双表
        //    当前锁定 DEF-4 (TAP-14193)：AccessTokenServiceImpl.java:147 调用 remove(accessTokenEntity) 因 AccessTokenEntity 缺少 @Id
        //    抛出 MappingException: No id property found，返回 200 SystemError 且双表残留。
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("accessTokenId").is(token.getId())),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("sessionNotOnOrAfter", new Date(System.currentTimeMillis() - 10_000L)),
                SsoSession.class);

        HttpResponse<String> expiredRes = httpGet("/api/users/self", bearerHeaders(token.getId()));
        assertTrue(expiredRes.body().contains("No id property found") || expiredRes.statusCode() == 401,
                "应触发过期拦截或复现 TAP-14193 MappingException 现场: " + expiredRes.body());

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14193",
                "AccessTokenServiceImpl#validateInternal(L147) 调用 remove(accessTokenEntity) 因 AccessTokenEntity 缺少 @Id 抛出 MappingException，返回 200 SystemError 且未清理 AccessToken/SsoSession",
                "expected: <401> but was: <200>",
                () -> {
                    assertEquals(401, expiredRes.statusCode(), "sessionNotOnOrAfter 过期后必须拒绝访问并返回 401, body=" + expiredRes.body());
                    assertNull(mongoTemplate.findById(token.getId(), com.tapdata.tm.accessToken.entity.AccessTokenEntity.class),
                            "过期触发校验后 AccessToken 应被立即删除");
                    assertNull(mongoTemplate.findOne(Query.query(Criteria.where("accessTokenId").is(token.getId())), SsoSession.class),
                            "过期触发校验后 SsoSession 应被立即删除");
                }
        );
    }

    private void saveSamlConfig(SamlIdpTestFixture idp, SpKeyPair spKeys, boolean enabled,
                                boolean signAuthnRequest, boolean idpInitiated, boolean jitEnabled) {
        cleanupIdpEntityIds.add(idp.idpEntityId());
        SamlConfigForm form = new SamlConfigForm();
        form.setEnabled(enabled);
        form.setSpEntityId(idp.spEntityId());
        form.setSpAcsUrl(idp.acsUrl());
        form.setSpSloUrl("https://tapdata.it/api/sso/saml/slo");
        form.setSpPrivateKey(spKeys.getPrivateKeyPem());
        form.setSpCertificate(spKeys.getCertificatePem());
        form.setIdpEntityId(idp.idpEntityId());
        form.setIdpSsoUrl("https://idp.tapdata.it/sso");
        form.setIdpSloUrl("https://idp.tapdata.it/slo");
        form.setIdpSigningCertificate(idp.idpCertificatePem());
        form.setWantAssertionsSigned(true);
        form.setSignAuthnRequest(signAuthnRequest);
        form.setClockSkewSeconds(120);
        form.setIdpInitiatedEnabled(idpInitiated);
        form.setJitProvisioningEnabled(jitEnabled);
        samlConfigService.saveConfig(form);
        seed.evictAllCaches();
    }

    private HttpResponse<String> postAcs(String samlResponseB64, String relayState, String reqCookie) {
        StringBuilder form = new StringBuilder();
        form.append("SAMLResponse=").append(URLEncoder.encode(samlResponseB64, StandardCharsets.UTF_8));
        if (relayState != null) {
            form.append("&RelayState=").append(URLEncoder.encode(relayState, StandardCharsets.UTF_8));
        }
        Map<String, String> headers = new LinkedHashMap<>();
        if (reqCookie != null) {
            headers.put("Cookie", "TAPDATA_SAML_REQ=" + reqCookie);
        }
        return postFormNoRedirect("/api/sso/saml/acs", form.toString(), headers);
    }

    private HttpResponse<String> httpGetNoRedirect(String path, Map<String, String> headers) {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + path))
                .timeout(Duration.ofSeconds(30))
                .header("User-Agent", DEFAULT_BROWSER_USER_AGENT)
                .GET();
        headers.forEach(req::header);
        try {
            return NO_REDIRECT_HTTP.send(req.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("HTTP GET failed: " + path, e);
        }
    }

    private HttpResponse<String> postFormNoRedirect(String path, String formBody, Map<String, String> headers) {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + path))
                .timeout(Duration.ofSeconds(30))
                .header("User-Agent", DEFAULT_BROWSER_USER_AGENT)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(formBody));
        headers.forEach(req::header);
        try {
            return NO_REDIRECT_HTTP.send(req.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("HTTP POST form failed: " + path, e);
        }
    }

    private void insertSession(String idpId, String nameId, String sessionIndex, String accessTokenId,
                               String userId, Date sessionNotOnOrAfter) {
        SsoSession s = new SsoSession();
        s.setIdpEntityId(idpId);
        s.setNameId(nameId);
        s.setSessionIndex(sessionIndex);
        s.setAccessTokenId(accessTokenId);
        s.setUserId(userId);
        s.setCreatedAt(new Date());
        s.setSessionNotOnOrAfter(sessionNotOnOrAfter);
        mongoTemplate.insert(s);
    }

    private static String extractCookieValue(HttpResponse<?> res, String name) {
        for (String setCookie : res.headers().allValues("Set-Cookie")) {
            if (setCookie.startsWith(name + "=")) {
                String rest = setCookie.substring(name.length() + 1);
                int semi = rest.indexOf(';');
                return semi >= 0 ? rest.substring(0, semi) : rest;
            }
        }
        return null;
    }

    private static String extractQueryParam(String url, String key) {
        int q = url.indexOf('?');
        if (q < 0) {
            return null;
        }
        for (String part : url.substring(q + 1).split("&")) {
            int eq = part.indexOf('=');
            if (eq > 0 && key.equals(part.substring(0, eq))) {
                return URLDecoder.decode(part.substring(eq + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
