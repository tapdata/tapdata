package com.tapdata.tm.it;

import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.Settings.constant.KeyEnum;
import com.tapdata.tm.Settings.dto.TestResponseDto;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.SamlIdpTestFixture;
import com.tapdata.tm.it.harness.TestLicenseHarness;
import com.tapdata.tm.sso.dto.SamlAuthenticatedSubject;
import com.tapdata.tm.sso.dto.SamlConfig;
import com.tapdata.tm.sso.service.SamlResponseValidator;
import com.tapdata.tm.sso.service.SamlValidationException;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.dto.TestLdapDto;
import com.tapdata.tm.user.service.UserService;
import io.tapdata.testsupport.InProcessLdapServer;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 包 5 外部协议与契约桩真库实测 IT（{@code C-06}）：
 * <ol>
 *   <li>嵌入式 LDAP（{@link InProcessLdapServer}）真连生产 {@link UserService#testLoginByLdap} 与 {@link UserService#loginByLdap}（含真实 MongoDB {@code Settings} 配置读取、错密码 {@code AD.Login.WrongPassword}、未知账号 {@code AD.Account.Not.Exists}）；</li>
 *   <li>内存自签 SAML IdP（{@link SamlIdpTestFixture}）真连生产 {@link SamlResponseValidator} + 真实 MongoDB {@code SamlReplayCacheServiceImpl} 重放拦截、过期/篡改/异钥/XXE 拒收；</li>
 *   <li>可控 License 桩（{@link TestLicenseHarness}）真连生产 {@link TaskService#start} 触发 {@code Task.LicenseScheduleLimit} 并自动还原。</li>
 * </ol>
 */
@Tag("tm-l2")
@DisplayName("包 5 TM 外部协议与契约桩 L2 实测（LDAP / SAML 真库重放 / License 配额拦截）")
class TmExternalProtocolHarnessIT extends AbstractTmIntegrationTest {

    @Autowired
    private UserService userService;

    @Autowired
    private SamlResponseValidator samlResponseValidator;

    @Autowired
    private TaskService taskService;

    @Test
    @DisplayName("C-06 LDAP 契约闭环：testLoginByLdap 连通性与 loginByLdap 正例/错密/未知账号")
    void shouldVerifyRealLdapConnectivityAndLoginViaInProcessLdapServer() {
        try (InProcessLdapServer ldap = InProcessLdapServer.start()) {
            ldap.addUser("alice", "AlicePass#2026", "Alice TapData");

            // 1. 连通性探测正例
            TestLdapDto okDto = new TestLdapDto();
            okDto.setLdap_Server_Host(ldap.tmHostPrefix());
            okDto.setLdap_Server_Port(String.valueOf(ldap.port()));
            okDto.setLdap_Bind_DN(ldap.bindDn());
            okDto.setLdap_Bind_Password(ldap.bindPassword());
            okDto.setLdap_SSL_Enable(false);
            TestResponseDto okResp = userService.testLoginByLdap(okDto);
            assertTrue(okResp.isResult(), "合法 LDAP 凭据连通性测试应通过: " + okResp.getStack());

            // 2. 连通性探测错密码负例
            TestLdapDto badBind = new TestLdapDto();
            badBind.setLdap_Server_Host(ldap.tmHostPrefix());
            badBind.setLdap_Server_Port(String.valueOf(ldap.port()));
            badBind.setLdap_Bind_DN(ldap.bindDn());
            badBind.setLdap_Bind_Password("wrong-admin-pwd");
            badBind.setLdap_SSL_Enable(false);
            TestResponseDto badResp = userService.testLoginByLdap(badBind);
            assertFalse(badResp.isResult(), "错误管理员密码连通性测试应返回 false");

            // 3. 将嵌入式 LDAP 配置写入真实 MongoDB Settings 集合并验证完整 loginByLdap 链路
            upsertLdapSetting("ldap.server.host", ldap.tmHostPrefix(), false);
            upsertLdapSetting("ldap.server.port", String.valueOf(ldap.port()), false);
            upsertLdapSetting("ldap.bind.dn", ldap.bindDn(), false);
            upsertLdapSetting("ldap.bind.password", ldap.bindPassword(), false);
            upsertLdapSetting("ldap.base.dn", ldap.baseDn(), false);
            upsertLdapSetting(KeyEnum.LDAP_SSL_ENABLE.getValue(), "false", false);

            assertTrue(userService.loginByLdap("alice", "AlicePass#2026"),
                    "合法 AD 用户通过 loginByLdap 登录应返回 true");

            BizException wrongPwd = assertThrows(BizException.class,
                    () -> userService.loginByLdap("alice", "wrong-user-pwd"));
            assertEquals("AD.Login.WrongPassword", wrongPwd.getErrorCode(),
                    "错误密码应抛出 AD.Login.WrongPassword: " + wrongPwd.getErrorCode());

            BizException notExists = assertThrows(BizException.class,
                    () -> userService.loginByLdap("ghost_user", "any-pwd"));
            assertEquals("AD.Account.Not.Exists", notExists.getErrorCode(),
                    "不存在的用户应抛出 AD.Account.Not.Exists: " + notExists.getErrorCode());
        }
    }

    @Test
    @DisplayName("C-06 SAML 2.0 真库重放与验签闭环：合法通过、同 AssertionId 真 Mongo 重放拒收、过期/篡改/异钥/XXE 拦截")
    void shouldValidateSamlResponsesAndEnforceMongoReplayCache() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SamlConfig config = idp.buildSamlConfig();
        String reqId = "_req-" + UUID.randomUUID();
        String assertionId = "_assert-it-" + UUID.randomUUID();

        // 1. 合法签名 SAMLResponse 应通过验签并提取主体
        String validB64 = idp.issueResponseBase64("alice@tapdata.it", reqId, assertionId, Instant.now().plusSeconds(300));
        SamlAuthenticatedSubject subject = samlResponseValidator.validate(config, validB64, reqId);
        assertEquals("alice@tapdata.it", subject.getNameId());
        assertEquals(idp.idpEntityId(), subject.getIdpEntityId());
        // 清理真实 MongoDB SamlReplayCache 集合中落库的追踪记录（按实际 _id 追踪，避免字符串 key 与 ObjectId _id 不匹配泄漏）
        Document replayDoc = mongoTemplate.getCollection("SamlReplayCache")
                .find(new Document("type", "assertion").append("recordId", assertionId))
                .first();
        assertNotNull(replayDoc, "合法 SAMLResponse 验签后应在 SamlReplayCache 落库");
        seed.track("SamlReplayCache", replayDoc.get("_id"));

        // 2. 重放同一 AssertionId 应被真实 MongoDB SamlReplayCacheServiceImpl 唯一键拦截
        assertThrows(SamlValidationException.class,
                () -> samlResponseValidator.validate(config, validB64, reqId),
                "重放同一 SAML Assertion 必须被真实 Mongo 重放缓存拒绝");

        // 3. 过期断言拒绝
        String expiredB64 = idp.issueExpiredResponseBase64("alice@tapdata.it", reqId);
        assertThrows(SamlValidationException.class,
                () -> samlResponseValidator.validate(config, expiredB64, reqId));

        // 4. 篡改断言正文拒绝
        String tamperedB64 = idp.issueTamperedBodyResponseBase64("alice@tapdata.it", "admin@tapdata.it", reqId);
        assertThrows(SamlValidationException.class,
                () -> samlResponseValidator.validate(config, tamperedB64, reqId));

        // 5. 异钥伪造签名拒绝
        String untrustedB64 = idp.issueUntrustedSignerResponseBase64("alice@tapdata.it", reqId);
        assertThrows(SamlValidationException.class,
                () -> samlResponseValidator.validate(config, untrustedB64, reqId));

        // 6. XXE 外部实体注入拒绝
        assertThrows(SamlValidationException.class,
                () -> samlResponseValidator.validate(config, idp.issueXxePayloadBase64(), reqId));
    }

    @Test
    @DisplayName("C-06 License 契约桩闭环：denyAll 触发真实 Task.LicenseScheduleLimit，close 后自动还原放行")
    void shouldInterceptTaskStartWhenLicenseQuotaExceededAndRestoreOnClose() {
        seed.forceBuildProfile("DAAS");
        UserDetail admin = seed.seedAdminUser("ext-lic-" + System.nanoTime());
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("lic-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("lic-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), admin);
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("lic-task"), "edit", srcConn, tgtConn, List.of("orders"), admin);

        // 1. 挂载 License 桩设为 denyAll → 真实 TaskService#start 必须抛 Task.LicenseScheduleLimit
        try (TestLicenseHarness license = TestLicenseHarness.attach(taskService).denyAll()) {
            BizException ex = assertThrows(BizException.class, () -> taskService.start(taskId, admin));
            assertEquals("Task.LicenseScheduleLimit", ex.getErrorCode(),
                    "配额超限时 TaskService#start 应精确抛出 Task.LicenseScheduleLimit");
            assertEquals(1, license.checkCount(), "License 校验必须真实执行 1 次");
            assertEquals(List.of(taskId.toHexString()), license.checkedTaskIds());
        }

        // 2. 退出 try-with-resources 后已还原原始 DefaultLicenseService（不再触发 Task.LicenseScheduleLimit）
        // 由于无在线引擎，启动会推进过 License 校验并在调度阶段因无在线 Worker 报其它错误或进入 schedule_failed，绝不再报 LicenseScheduleLimit
        try {
            taskService.start(taskId, admin);
        } catch (BizException ex) {
            assertNotEquals("Task.LicenseScheduleLimit", ex.getErrorCode(),
                    "TestLicenseHarness.close() 后不应残留 License 拒绝状态");
        }
    }

    private void upsertLdapSetting(String key, String value, boolean open) {
        String id = "it-ldap-" + key;
        Document doc = new Document("_id", id)
                .append("category", CategoryEnum.LDAP.getValue())
                .append("key", key)
                .append("value", value)
                .append("default_value", value)
                .append("open", open);
        mongoTemplate.getCollection("Settings").deleteMany(
                new Document("category", CategoryEnum.LDAP.getValue()).append("key", key));
        mongoTemplate.getCollection("Settings").insertOne(doc);
        seed.track("Settings", id);
    }
}
