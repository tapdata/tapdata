package com.tapdata.tm.user;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.utils.RC4Util;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.testsupport.InProcessSmtpServer;
import io.tapdata.testsupport.annotation.TmMongoL1;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-11.1 验收组一：用户 4 态生命周期、登录锁定、改密重置与账户停用（11 条 L1 真 Mongo 用例，追踪 {@code tapdata/tapdata-baseit#58}）。
 *
 * <p>严格通过真实 HTTP 经内嵌 Tomcat、{@code LoginUserInterceptor} 与 {@code LoginUserResolver} 验证生产行为，
 * 已实证的生产安全与边界缺陷一律使用 {@link ItAssertions#expectKnownDefectAssertion} 精确锁定。
 */
@TmMongoL1
@DisplayName("TM-11.1 验收组一：用户 4 态生命周期、登录锁定、改密重置与账户停用")
class UserLifecycleAndLockoutIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String RC4_KEY = "Gotapd8";

    @BeforeEach
    void initAppType() {
        CommonUtils.setProperty("app_type", "DAAS");
    }

    @Test
    @DisplayName("TM-11-1-01：正常激活用户经真实 HTTP 登录签发 USERNAME_LOGIN 令牌并访问 /self 与 /byToken")
    void tm11_1_01_activeUserLoginAndAccessSelfAndByToken() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-01");
        MultiTenantAuthFixture.Identity active = auth.regularUser(tenantId);

        HttpResponse<String> loginResp = httpPostJson("/api/users/login", active.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        assertEquals(200, loginResp.statusCode(), "正常登录应返回 HTTP 200: " + loginResp.body());
        JsonNode loginJson = parseJson(loginResp.body());
        assertEquals("ok", loginJson.path("code").asText(), "正常登录应返回 code=ok: " + loginResp.body());

        String tokenId = loginJson.path("data").path("id").asText();
        assertFalse(tokenId.isBlank(), "登录响应应包含签发的 token id");
        seed.track(TmTestData.COLL_ACCESS_TOKEN, tokenId);

        Document tokenDoc = seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, tokenId);
        assertNotNull(tokenDoc, "MongoDB AccessToken 集合应落库新签发令牌");
        assertEquals("username_login", tokenDoc.getString("authType"), "密码登录令牌 authType 应为 username_login");
        assertEquals(new ObjectId(active.user().getUserId()), tokenDoc.getObjectId("userId"));

        HttpResponse<String> selfResp = httpGet("/api/users/self", bearerHeaders(tokenId));
        assertEquals(200, selfResp.statusCode(), "/api/users/self 应返回 HTTP 200: " + selfResp.body());
        JsonNode selfJson = parseJson(selfResp.body());
        assertEquals("ok", selfJson.path("code").asText());
        assertEquals(active.user().getEmail(), selfJson.path("data").path("email").asText());

        HttpResponse<String> byTokenResp = httpGet("/api/users/byToken", bearerHeaders(tokenId));
        assertEquals(200, byTokenResp.statusCode(), "/api/users/byToken 应返回 HTTP 200: " + byTokenResp.body());
        JsonNode byTokenJson = parseJson(byTokenResp.body());
        assertEquals("ok", byTokenJson.path("code").asText());
        assertEquals(active.user().getEmail(), byTokenJson.path("data").path("email").asText());
    }

    @Test
    @DisplayName("TM-11-1-02：待审批、未验证邮箱与已冻结三类异常态禁登并校验精确错误码")
    void tm11_1_02_abnormalAccountStatesRejectedWithExactErrorCodes() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-02");
        MultiTenantAuthFixture.Identity unapproved = auth.unapprovedUser(tenantId);
        MultiTenantAuthFixture.Identity unverified = auth.unverifiedEmailUser(tenantId);
        MultiTenantAuthFixture.Identity frozen = auth.frozenUser(tenantId);

        HttpResponse<String> waitResp = httpPostJson("/api/users/login", unapproved.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        JsonNode waitJson = parseJson(waitResp.body());
        assertEquals("110500", waitJson.path("code").asText(), "待审批账号错误码应为 110500: " + waitResp.body());
        assertEquals("WAITING_APPROVE", waitJson.path("message").asText(), "待审批账号消息应为 WAITING_APPROVE: " + waitResp.body());

        HttpResponse<String> unvResp = httpPostJson("/api/users/login", unverified.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        JsonNode unvJson = parseJson(unvResp.body());
        assertEquals("110500", unvJson.path("code").asText(), "未验证邮箱账号错误码应为 110500: " + unvResp.body());
        assertEquals("EMAIL_NON_VERIFLED", unvJson.path("message").asText(), "未验证邮箱账号消息应为 EMAIL_NON_VERIFLED: " + unvResp.body());

        HttpResponse<String> frzResp = httpPostJson("/api/users/login", frozen.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        JsonNode frzJson = parseJson(frzResp.body());
        assertEquals("Account.disabled", frzJson.path("code").asText(), "已冻结账号错误码应为 Account.disabled: " + frzResp.body());
    }

    @Test
    @DisplayName("TM-11-1-03：连续 5 次输错密码在 10 分钟内触发锁定抛 Too.Many.Login.Failures，成功登录后清零 loginTimes")
    void tm11_1_03_fiveWrongPasswordsLockoutAndSuccessResetsLoginTimes() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-03");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        String wrongPayload = loginPayload(user.user().getEmail(), "WrongPass#999!");

        for (int i = 1; i <= 5; i++) {
            HttpResponse<String> resp = httpPostJson("/api/users/login", wrongPayload, Map.of("Accept-Language", "en-US"));
            JsonNode json = parseJson(resp.body());
            assertEquals("Incorrect.Password", json.path("code").asText(),
                    "第 " + i + " 次输错密码应返回 Incorrect.Password: " + resp.body());
        }

        // 第 6 次尝试（即使输入正确密码）仍在 10 分钟锁定窗口内，应抛 Too.Many.Login.Failures
        HttpResponse<String> lockedResp = httpPostJson("/api/users/login", user.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        JsonNode lockedJson = parseJson(lockedResp.body());
        assertEquals("Too.Many.Login.Failures", lockedJson.path("code").asText(),
                "10 分钟锁定窗口内登录应返回 Too.Many.Login.Failures: " + lockedResp.body());

        // 回拨 loginTime 至 11 分钟前模拟 10 分钟冷却窗口过期，再以正确密码登录应成功并清零 loginTimes
        ObjectId userId = new ObjectId(user.user().getUserId());
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(userId)),
                Update.update("loginTime", new Date(System.currentTimeMillis() - Duration.ofMinutes(11).toMillis())),
                TmTestData.COLL_USER
        );

        HttpResponse<String> okResp = httpPostJson("/api/users/login", user.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        JsonNode okJson = parseJson(okResp.body());
        assertEquals("ok", okJson.path("code").asText(), "冷却过期后正确密码登录应成功: " + okResp.body());
        seed.track(TmTestData.COLL_ACCESS_TOKEN, okJson.path("data").path("id").asText());

        Document userDoc = seed.findDocById(TmTestData.COLL_USER, userId);
        assertNotNull(userDoc);
        assertEquals(0, userDoc.getInteger("loginTimes"), "登录成功后 MongoDB 中 loginTimes 应清零为 0");
    }

    @Test
    @DisplayName("TM-11-1-04：10 分钟冷却窗口过期后首次误输 loginTimes % 6 + 1 置为 6 导致立即二次锁定缺陷锁定")
    void tm11_1_04_expiredLockoutWindowFirstWrongPasswordRelocksImmediatelyDefect() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-04");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        ObjectId userId = new ObjectId(user.user().getUserId());

        // 预设已达 5 次失败且上次失败时间为 11 分钟前（10 分钟冷却窗口已完全过期）
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(userId)),
                new Update()
                        .set("loginTimes", 5)
                        .set("loginTime", new Date(System.currentTimeMillis() - Duration.ofMinutes(11).toMillis())),
                TmTestData.COLL_USER
        );

        // 窗外首次输错密码：正常期望重置为 1 次失败，不应触发 10 分钟二次锁定
        HttpResponse<String> firstWrong = httpPostJson(
                "/api/users/login", loginPayload(user.user().getEmail(), "WrongAfterCooldown#1"), Map.of("Accept-Language", "en-US"));
        assertEquals("Incorrect.Password", parseJson(firstWrong.body()).path("code").asText());

        // 随后以正确密码重试：若计数器正确重置为 1，此处应登录成功；当前缺陷将其置为 5 % 6 + 1 = 6 导致立即二次锁定
        HttpResponse<String> retryWithCorrect = httpPostJson("/api/users/login", user.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        JsonNode retryJson = parseJson(retryWithCorrect.body());
        if ("ok".equals(retryJson.path("code").asText())) {
            seed.track(TmTestData.COLL_ACCESS_TOKEN, retryJson.path("data").path("id").asText());
        }

        Document userDoc = seed.findDocById(TmTestData.COLL_USER, userId);
        assertNotNull(userDoc);
        assertEquals(6, userDoc.getInteger("loginTimes"), "缺陷现场：窗外首次输错后 loginTimes 被计算为 5 % 6 + 1 = 6");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-01",
                "UserController#doLogin 冷却窗口过期后首次误输未归零计数，按 loginTimes % 6 + 1 置为 6 导致立即二次锁定",
                "expected: <ok> but was: <Too.Many.Login.Failures>",
                () -> assertEquals("ok", retryJson.path("code").asText(), "窗外仅误输 1 次后输入正确密码不应被二次锁定")
        );
    }

    @Test
    @DisplayName("TM-11-1-05：POST /api/users/logout 立即清除对应 AccessToken，后续携带该令牌返回 401")
    void tm11_1_05_logoutDeletesAccessTokenAndSubsequentRequestReturns401() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-05");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        HttpResponse<String> loginResp = httpPostJson("/api/users/login", user.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        String token = parseJson(loginResp.body()).path("data").path("id").asText();
        seed.track(TmTestData.COLL_ACCESS_TOKEN, token);

        HttpResponse<String> beforeLogout = httpGet("/api/users/self", bearerHeaders(token));
        assertEquals(200, beforeLogout.statusCode());

        HttpResponse<String> logoutResp = httpPostJson("/api/users/logout", "{}", bearerHeaders(token));
        assertEquals(200, logoutResp.statusCode(), "登出接口应返回 HTTP 200: " + logoutResp.body());
        JsonNode logoutJson = parseJson(logoutResp.body());
        assertEquals("ok", logoutJson.path("code").asText());
        assertEquals(1L, logoutJson.path("data").asLong(), "登出应删除 1 条 AccessToken 记录");
        assertNull(seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, token), "登出后 MongoDB 中 AccessToken 文档应已被物理删除");

        HttpResponse<String> afterLogout = httpGet("/api/users/self", bearerHeaders(token));
        assertEquals(401, afterLogout.statusCode(), "登出后继续携带旧 Token 应返回 HTTP 401: " + afterLogout.body());
        assertEquals("NotLogin", parseJson(afterLogout.body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-11-1-06：管理员 PATCH 冻结在线用户后，锁定既有会话未撤销且 LoginUserResolver 未拦截的缺陷")
    void tm11_1_06_freezingOnlineUserLeavesSessionActiveDefect() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-06");
        MultiTenantAuthFixture.Identity admin = auth.admin(tenantId);
        MultiTenantAuthFixture.Identity victim = auth.regularUser(tenantId);

        // 在线用户登录获取真实会话 Token
        HttpResponse<String> loginResp = httpPostJson("/api/users/login", victim.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        String victimToken = parseJson(loginResp.body()).path("data").path("id").asText();
        seed.track(TmTestData.COLL_ACCESS_TOKEN, victimToken);

        // 管理员通过 PATCH /api/users/{id} 冻结目标用户（account_status=0）
        HttpResponse<String> freezeResp = httpPatchJson(
                "/api/users/" + victim.user().getUserId(),
                "{\"account_status\":0}",
                bearerHeaders(admin.accessToken())
        );
        assertEquals(200, freezeResp.statusCode(), "管理员冻结用户应成功: " + freezeResp.body());
        assertEquals("ok", parseJson(freezeResp.body()).path("code").asText());

        Document frozenDoc = seed.findDocById(TmTestData.COLL_USER, new ObjectId(victim.user().getUserId()));
        assertNotNull(frozenDoc);
        assertEquals(0, frozenDoc.getInteger("account_status"), "数据库 account_status 应已更新为 0");

        // 新登录已明确被拒
        HttpResponse<String> reloginResp = httpPostJson("/api/users/login", victim.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        assertEquals("Account.disabled", parseJson(reloginResp.body()).path("code").asText());

        // 既有会话访问受保护接口：期望返回 401 且库中令牌已撤销，实际缺陷导致仍返回 200
        HttpResponse<String> existingSessionResp = httpGet("/api/users/self", bearerHeaders(victimToken));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-02",
                "UserServiceImpl#updateUserSetting 冻结用户未撤销 AccessToken，且 LoginUserResolver 未校验 account_status",
                "expected: <401> but was: <200>",
                () -> assertEquals(401, existingSessionResp.statusCode(), "冻结用户后既有会话应立即失效返回 401")
        );
    }

    @Test
    @DisplayName("TM-11-1-07：管理员 DELETE 逻辑删除在线用户并清理角色映射后，锁定既有会话仍可鉴权的缺陷")
    void tm11_1_07_deletingOnlineUserLeavesSessionActiveDefect() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-07");
        MultiTenantAuthFixture.Identity admin = auth.admin(tenantId);
        MultiTenantAuthFixture.Identity victim = auth.userWithPermissions(tenantId, DataPermissionEnumsName.V2_USER_MANAGEMENT);

        HttpResponse<String> loginResp = httpPostJson("/api/users/login", victim.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        String victimToken = parseJson(loginResp.body()).path("data").path("id").asText();
        seed.track(TmTestData.COLL_ACCESS_TOKEN, victimToken);

        // 管理员逻辑删除在线用户
        HttpResponse<String> delResp = httpRequest("DELETE", "/api/users/" + victim.user().getUserId(), null, bearerHeaders(admin.accessToken()));
        assertEquals(200, delResp.statusCode(), "管理员删除用户应成功: " + delResp.body());
        assertEquals("ok", parseJson(delResp.body()).path("code").asText());

        Document deletedUser = seed.findDocById(TmTestData.COLL_USER, new ObjectId(victim.user().getUserId()));
        assertNotNull(deletedUser);
        assertEquals(Boolean.TRUE, deletedUser.getBoolean("isDeleted"), "逻辑删除应写入 isDeleted=true");

        long remainingMappings = mongoTemplate.count(
                Query.query(Criteria.where("principalId").is(victim.user().getUserId()).and("principalType").is("USER")),
                TmTestData.COLL_ROLE_MAPPING
        );
        assertEquals(0L, remainingMappings, "逻辑删除应同步清理用户的 RoleMapping 记录");

        // 既有会话访问受保护接口：期望返回 401，当前缺陷仍放行返回 200
        HttpResponse<String> existingSessionResp = httpGet("/api/users/self", bearerHeaders(victimToken));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-03",
                "UserServiceImpl#delete 逻辑删除用户未撤销既有 AccessToken，且 LoginUserResolver 未拦截 isDeleted=true",
                "expected: <401> but was: <200>",
                () -> assertEquals(401, existingSessionResp.statusCode(), "逻辑删除用户后既有会话应立即失效返回 401")
        );
    }

    @Test
    @DisplayName("TM-11-1-08：在线用户修改密码后旧密码拒登、新密码可正常登录，并核查错误旧密码拦截与既有会话行为")
    void tm11_1_08_changePasswordRejectsOldAllowsNewAndChecksSessionBehavior() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-08");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        HttpResponse<String> loginResp = httpPostJson("/api/users/login", user.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        String oldSessionToken = parseJson(loginResp.body()).path("data").path("id").asText();
        seed.track(TmTestData.COLL_ACCESS_TOKEN, oldSessionToken);

        // 1. 错误旧密码被拒返回 Incorrect.Password
        HttpResponse<String> wrongOldResp = httpPostJson(
                "/api/users/change-password",
                "{\"oldPassword\":\"WrongOld#000\",\"newPassword\":\"NewPass#2026!\"}",
                bearerHeaders(oldSessionToken)
        );
        assertEquals("Incorrect.Password", parseJson(wrongOldResp.body()).path("code").asText(),
                "错误旧密码修改密码应返回 Incorrect.Password: " + wrongOldResp.body());

        // 2. 正确旧密码修改为新密码
        String newPassword = "NewPass#2026!";
        HttpResponse<String> changeResp = httpPostJson(
                "/api/users/change-password",
                "{\"oldPassword\":\"" + user.plainPassword() + "\",\"newPassword\":\"" + newPassword + "\"}",
                bearerHeaders(oldSessionToken)
        );
        assertEquals(200, changeResp.statusCode(), "修改密码应返回 HTTP 200: " + changeResp.body());
        JsonNode changeJson = parseJson(changeResp.body());
        assertEquals("ok", changeJson.path("code").asText());
        assertEquals(1L, changeJson.path("data").asLong());

        // 3. 旧密码拒登
        HttpResponse<String> oldPwdLogin = httpPostJson("/api/users/login", user.loginPayloadJson(), Map.of("Accept-Language", "en-US"));
        assertEquals("Incorrect.Password", parseJson(oldPwdLogin.body()).path("code").asText(), "改密后旧密码应拒登");

        // 4. 新密码登录成功
        HttpResponse<String> newPwdLogin = httpPostJson(
                "/api/users/login", loginPayload(user.user().getEmail(), newPassword), Map.of("Accept-Language", "en-US"));
        JsonNode newLoginJson = parseJson(newPwdLogin.body());
        assertEquals("ok", newLoginJson.path("code").asText(), "改密后新密码应可正常登录: " + newPwdLogin.body());
        seed.track(TmTestData.COLL_ACCESS_TOKEN, newLoginJson.path("data").path("id").asText());

        // 5. 核查当前改密流程对既有会话的处理：UserServiceImpl#changePassword 仅更新 password 字段，不撤销既有 Token
        assertNotNull(seed.findDocById(TmTestData.COLL_ACCESS_TOKEN, oldSessionToken),
                "当前 changePassword 实现不会删除既有 AccessToken 记录");
        HttpResponse<String> oldTokenCheck = httpGet("/api/users/self", bearerHeaders(oldSessionToken));
        assertEquals(200, oldTokenCheck.statusCode(), "既有会话在当前实现下仍可访问 /api/users/self");
    }

    @Test
    @DisplayName("TM-11-1-09：POST /api/users/sendValidateCode 空邮箱、未知邮箱校验及验证码发信落库验证")
    void tm11_1_09_sendValidateCodeValidationAndPersistence() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-09");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);

        // 1. 空邮箱返回 Email.Not.Exist
        HttpResponse<String> emptyEmailResp = httpPostJson(
                "/api/users/sendValidateCode", "{\"email\":\"\"}", Map.of("Accept-Language", "en-US"));
        assertEquals("Email.Not.Exist", parseJson(emptyEmailResp.body()).path("code").asText(),
                "空邮箱应返回 Email.Not.Exist: " + emptyEmailResp.body());

        // 2. 未知邮箱：findOneByEmail 抛出 User.email.Found（在到达 UserController L600 User.Not.Exist 前拦截）
        HttpResponse<String> unknownEmailResp = httpPostJson(
                "/api/users/sendValidateCode",
                "{\"email\":\"nonexistent-" + new ObjectId().toHexString() + "@tapdata.it\"}",
                Map.of("Accept-Language", "en-US")
        );
        String unknownCode = parseJson(unknownEmailResp.body()).path("code").asText();
        assertTrue("User.email.Found".equals(unknownCode) || "User.Not.Exist".equals(unknownCode),
                "未知邮箱应返回精确业务错误码 User.email.Found 或 User.Not.Exist，实际: " + unknownEmailResp.body());

        // 3. 合法邮箱配合进程内 SMTP 发信并验证 validateCode 与 validateCodeSendTime 写入 MongoDB
        try (InProcessSmtpServer smtp = InProcessSmtpServer.start()) {
            seed.seedSmtpSettings(
                    smtp.host(),
                    smtp.port(),
                    "it-smtp-user",
                    "it-smtp-pass",
                    "noreply@tapdata.it",
                    user.user().getEmail(),
                    "[TapData-IT] "
            );

            HttpResponse<String> sendResp = httpPostJson(
                    "/api/users/sendValidateCode",
                    "{\"email\":\"" + user.user().getEmail() + "\"}",
                    Map.of("Accept-Language", "en-US")
            );
            assertEquals(200, sendResp.statusCode(), "合法邮箱发送验证码应返回 HTTP 200: " + sendResp.body());
            assertEquals("ok", parseJson(sendResp.body()).path("code").asText(), "发送验证码应返回 code=ok: " + sendResp.body());

            Document userDoc = seed.findDocById(TmTestData.COLL_USER, new ObjectId(user.user().getUserId()));
            assertNotNull(userDoc);
            String savedCode = userDoc.getString("validateCode");
            assertNotNull(savedCode, "MongoDB User 文档应写入 validateCode");
            assertTrue(savedCode.matches("\\d{6}"), "验证码应为 6 位数字，实际: " + savedCode);
            assertNotNull(userDoc.getDate("validateCodeSendTime"), "MongoDB User 文档应写入 validateCodeSendTime");

            InProcessSmtpServer.CapturedEmail captured = smtp.awaitEmail(
                    e -> e.body() != null && e.body().contains(savedCode),
                    Duration.ofSeconds(5)
            );
            assertTrue(captured.recipients().contains(user.user().getEmail()), "邮件收件人应为目标用户邮箱");
        }
    }

    @Test
    @DisplayName("TM-11-1-10：POST /api/users/reset 正常重置、错误/过期验证码拒绝，及未过滤已删账号与空验证码 NPE 缺陷锁定")
    void tm11_1_10_resetPasswordNormalExpiredWrongAndKnownDefects() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-10");
        MultiTenantAuthFixture.Identity user = auth.regularUser(tenantId);
        ObjectId userId = new ObjectId(user.user().getUserId());

        // 1. 写入有效验证码，测试错误验证码被拒 ValidateCode.Not.Incorrect
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(userId)),
                new Update().set("validateCode", "654321").set("validateCodeSendTime", new Date()),
                TmTestData.COLL_USER
        );
        HttpResponse<String> wrongCodeResp = httpPostJson(
                "/api/users/reset",
                "{\"email\":\"" + user.user().getEmail() + "\",\"validateCode\":\"000000\",\"newPassword\":\"ResetPass#1\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals("ValidateCode.Not.Incorrect", parseJson(wrongCodeResp.body()).path("code").asText(),
                "错误验证码应返回 ValidateCode.Not.Incorrect: " + wrongCodeResp.body());

        // 2. 过期验证码（回拨 validateCodeSendTime 至 6 分钟前，超过 5 分钟有效期）被拒 ValidateCode.Is.expired
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(userId)),
                Update.update("validateCodeSendTime", new Date(System.currentTimeMillis() - Duration.ofMinutes(6).toMillis())),
                TmTestData.COLL_USER
        );
        HttpResponse<String> expiredCodeResp = httpPostJson(
                "/api/users/reset",
                "{\"email\":\"" + user.user().getEmail() + "\",\"validateCode\":\"654321\",\"newPassword\":\"ResetPass#1\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals("ValidateCode.Is.expired", parseJson(expiredCodeResp.body()).path("code").asText(),
                "过期验证码应返回 ValidateCode.Is.expired: " + expiredCodeResp.body());

        // 3. 有效验证码正常重置密码并清理 validateCode
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(userId)),
                new Update().set("validateCode", "888999").set("validateCodeSendTime", new Date()),
                TmTestData.COLL_USER
        );
        String resetPwd = "ResetOk#2026!";
        HttpResponse<String> resetOkResp = httpPostJson(
                "/api/users/reset",
                "{\"email\":\"" + user.user().getEmail() + "\",\"validateCode\":\"888999\",\"newPassword\":\"" + resetPwd + "\"}",
                Map.of("Accept-Language", "en-US")
        );
        assertEquals(200, resetOkResp.statusCode());
        assertEquals("ok", parseJson(resetOkResp.body()).path("code").asText(), "有效验证码重置应成功: " + resetOkResp.body());

        Document afterReset = seed.findDocById(TmTestData.COLL_USER, userId);
        assertNotNull(afterReset);
        assertNull(afterReset.get("validateCode"), "重置成功后应 unset validateCode");

        HttpResponse<String> loginWithResetPwd = httpPostJson(
                "/api/users/login", loginPayload(user.user().getEmail(), resetPwd), Map.of("Accept-Language", "en-US"));
        JsonNode resetLoginJson = parseJson(loginWithResetPwd.body());
        assertEquals("ok", resetLoginJson.path("code").asText(), "重置后的新密码应可正常登录");
        seed.track(TmTestData.COLL_ACCESS_TOKEN, resetLoginJson.path("data").path("id").asText());

        // 4. 缺陷锁定：validateCode 为 null 时 UserServiceImpl#reset L706 直接调用 validateCode.equals(...) 触发 NPE -> SystemError
        HttpResponse<String> nullCodeResp = httpPostJson(
                "/api/users/reset",
                "{\"email\":\"" + user.user().getEmail() + "\",\"newPassword\":\"ResetNull#2026!\"}",
                Map.of("Accept-Language", "en-US")
        );
        String nullCodeError = parseJson(nullCodeResp.body()).path("code").asText();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-04",
                "UserServiceImpl#reset 未对 validateCode 判空，传入 null 时直接抛 NullPointerException 返回 SystemError",
                "expected: <ValidateCode.Not.Incorrect> but was: <SystemError>",
                () -> assertEquals("ValidateCode.Not.Incorrect", nullCodeError, "缺少 validateCode 应返回精确业务错误码而非 SystemError(NPE)")
        );

        // 5. 缺陷锁定：已逻辑删除用户（isDeleted=true）仍可被 reset 查到并重置密码
        MultiTenantAuthFixture.Identity deletedUser = auth.regularUser(tenantId);
        ObjectId deletedUserId = new ObjectId(deletedUser.user().getUserId());
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("_id").is(deletedUserId)),
                new Update()
                        .set("isDeleted", true)
                        .set("validateCode", "123456")
                        .set("validateCodeSendTime", new Date()),
                TmTestData.COLL_USER
        );
        HttpResponse<String> resetDeletedResp = httpPostJson(
                "/api/users/reset",
                "{\"email\":\"" + deletedUser.user().getEmail() + "\",\"validateCode\":\"123456\",\"newPassword\":\"DeletedReset#2026!\"}",
                Map.of("Accept-Language", "en-US")
        );
        String deletedResetCode = parseJson(resetDeletedResp.body()).path("code").asText();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-05",
                "UserServiceImpl#reset 查询 User 未过滤 isDeleted=true，导致已逻辑删除账号仍可重置密码",
                "expected: <User.Not.Exist> but was: <ok>",
                () -> assertEquals("User.Not.Exist", deletedResetCode, "已逻辑删除账号重置密码应被拒绝返回 User.Not.Exist")
        );
    }

    @Test
    @DisplayName("TM-11-1-11：用户创建角色绑定（含非 create 来源错绑调用者缺陷锁定）与 batchUpdateListtags 权限及持久化校验")
    void tm11_1_11_createUserRoleBindingAndBatchUpdateListtags() throws Exception {
        seed.forceBuildProfile("DAAS");
        String tenantId = uniqueTenant("tm11-11");
        MultiTenantAuthFixture.Identity admin = auth.admin(tenantId);
        seed.seedUserPermissions(admin.user(), DataPermissionEnumsName.V2_USER_MANAGEMENT);
        MultiTenantAuthFixture.Identity regular = auth.regularUser(tenantId);

        // 1. 准备一个带 register_user_default=true 的角色，验证非 "create" 来源创建用户时角色错绑给调用者（UserServiceImpl L542-557）
        ObjectId defaultRoleId = new ObjectId();
        seed.seedRawBson(TmTestData.COLL_ROLE, new Document("_id", defaultRoleId)
                .append("name", "it-default-reg-role-" + new ObjectId().toHexString().substring(16))
                .append("register_user_default", true)
                .append("customId", tenantId)
                .append("createAt", new Date())
                .append("last_updated", new Date()));

        String newEmail = "it-created-" + new ObjectId().toHexString().substring(16) + "@tapdata.it";
        String createPayload = "{"
                + "\"email\":\"" + newEmail + "\","
                + "\"username\":\"it-created-user\","
                + "\"password\":\"Created#2026!\","
                + "\"account_status\":1,"
                + "\"emailVerified\":true,"
                + "\"source\":\"register\""
                + "}";
        HttpResponse<String> createResp = httpPostJson("/api/users", createPayload, bearerHeaders(admin.accessToken()));
        assertEquals(200, createResp.statusCode(), "管理员创建用户应成功: " + createResp.body());
        JsonNode createJson = parseJson(createResp.body());
        assertEquals("ok", createJson.path("code").asText(), "创建用户应返回 code=ok: " + createResp.body());

        String createdUserId = createJson.path("data").path("id").asText();
        assertFalse(createdUserId.isBlank(), "创建用户响应应包含新用户 id");
        seed.track(TmTestData.COLL_USER, new ObjectId(createdUserId));

        // 清理测试可能产生的 RoleMapping
        long misboundToCaller = mongoTemplate.count(
                Query.query(Criteria.where("principalType").is("USER")
                        .and("principalId").is(admin.user().getUserId())
                        .and("roleId").is(defaultRoleId)),
                TmTestData.COLL_ROLE_MAPPING
        );
        long boundToNewUser = mongoTemplate.count(
                Query.query(Criteria.where("principalType").is("USER")
                        .and("principalId").is(createdUserId)
                        .and("roleId").is(defaultRoleId)),
                TmTestData.COLL_ROLE_MAPPING
        );
        // 清理错绑的 RoleMapping（避免污染其他断言）
        mongoTemplate.remove(
                Query.query(Criteria.where("roleId").is(defaultRoleId)),
                TmTestData.COLL_ROLE_MAPPING
        );

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#58/TM-DEF-06",
                "UserServiceImpl#save 非 create 来源将 register_user_default 角色错绑到调用者 userDetail.getUserId() 而非新建用户",
                "expected: <0> but was: <1>",
                () -> {
                    assertEquals(0L, misboundToCaller, "默认角色不应错误绑定到管理员调用者");
                    assertEquals(1L, boundToNewUser, "默认角色应绑定到新建用户");
                }
        );

        // 重复邮箱创建用户应被拒返回 User.Already.Exists；企业版下无 V2_USER_MANAGEMENT 权限普通用户应被拒绝返回 401 NotAuthorized
        HttpResponse<String> duplicateResp = httpPostJson("/api/users", createPayload, bearerHeaders(admin.accessToken()));
        assertEquals("User.Already.Exists", parseJson(duplicateResp.body()).path("code").asText(),
                "重复邮箱创建用户应返回 User.Already.Exists: " + duplicateResp.body());
        if (isEnterpriseRuntime()) {
            HttpResponse<String> unauthCreateResp = httpPostJson("/api/users", createPayload, bearerHeaders(regular.accessToken()));
            assertEquals(401, unauthCreateResp.statusCode(),
                    "企业版无 V2_USER_MANAGEMENT 权限普通用户创建用户应返回 HTTP 401: " + unauthCreateResp.body());
            assertEquals("NotAuthorized", parseJson(unauthCreateResp.body()).path("code").asText());
        }

        // 2. PATCH /api/users/batchUpdateListtags：管理员授权更新持久化校验，无权限/匿名请求按版本校验拦截
        String tagId = new ObjectId().toHexString();
        String tagPayload = "{\"id\":[\"" + regular.user().getUserId() + "\"],\"listtags\":[{\"id\":\"" + tagId + "\",\"value\":\"it-tag-group\"}]}";

        HttpResponse<String> adminTagResp = httpPatchJson("/api/users/batchUpdateListtags", tagPayload, bearerHeaders(admin.accessToken()));
        assertEquals(200, adminTagResp.statusCode(), "管理员批量更新用户标签应返回 HTTP 200: " + adminTagResp.body());
        assertEquals("ok", parseJson(adminTagResp.body()).path("code").asText());

        Document taggedUser = seed.findDocById(TmTestData.COLL_USER, new ObjectId(regular.user().getUserId()));
        assertNotNull(taggedUser);
        List<?> listtags = taggedUser.getList("listtags", Document.class);
        assertNotNull(listtags, "MongoDB User 文档应持久化 listtags");
        assertEquals(1, listtags.size());
        assertEquals("it-tag-group", ((Document) listtags.get(0)).getString("value"));

        String unauthTagPayload = "{\"id\":[\"" + admin.user().getUserId() + "\"],\"listtags\":[{\"id\":\"" + tagId + "\",\"value\":\"hijack\"}]}";
        if (isEnterpriseRuntime()) {
            // 企业版 DataPermissionHelperImpl 严格执行数据权限拦截
            HttpResponse<String> unauthTagResp = httpPatchJson("/api/users/batchUpdateListtags", unauthTagPayload, bearerHeaders(regular.accessToken()));
            assertEquals("insufficient.permissions", parseJson(unauthTagResp.body()).path("code").asText(),
                    "企业版无权限普通用户修改他人标签应被拒绝返回 insufficient.permissions: " + unauthTagResp.body());
        } else {
            // 开源版 tm-oss DataPermissionHelperImpl 为直通占位，验证未鉴权访问返回 401 NotLogin
            HttpResponse<String> anonTagResp = httpPatchJson("/api/users/batchUpdateListtags", unauthTagPayload, Map.of("Accept-Language", "en-US"));
            assertEquals(401, anonTagResp.statusCode(), "匿名请求 batchUpdateListtags 应返回 401: " + anonTagResp.body());
            assertEquals("NotLogin", parseJson(anonTagResp.body()).path("code").asText());
        }
    }

    private static String uniqueTenant(String prefix) {
        return prefix + "-" + new ObjectId().toHexString().substring(16);
    }

    private static String loginPayload(String email, String plainPassword) {
        try {
            String encrypted = RC4Util.encrypt(RC4_KEY, plainPassword);
            return "{\"email\":\"" + email + "\",\"password\":\"" + encrypted + "\"}";
        } catch (Exception e) {
            throw new IllegalStateException("RC4 加密登录密码失败", e);
        }
    }

    private static JsonNode parseJson(String body) throws Exception {
        assertNotNull(body, "HTTP 响应体不应为 null");
        return MAPPER.readTree(body);
    }
}
