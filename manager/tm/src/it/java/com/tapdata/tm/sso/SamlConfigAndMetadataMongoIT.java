package com.tapdata.tm.sso;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.Settings.constant.KeyEnum;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.init.PatchType;
import com.tapdata.tm.init.PatchTypeEnums;
import com.tapdata.tm.init.PatchVersion;
import io.tapdata.utils.AppType;
import com.tapdata.tm.init.patches.daas.V4_24_5_SsoExternalIdentity_Index;
import com.tapdata.tm.init.patches.daas.V4_24_6_SamlReplayCache_TTL_Index;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.SamlIdpTestFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.sso.dto.IdpMetadata;
import com.tapdata.tm.sso.dto.MetadataImportRequest;
import com.tapdata.tm.sso.dto.SamlConfig;
import com.tapdata.tm.sso.dto.SamlConfigForm;
import com.tapdata.tm.sso.dto.SamlValidationResult;
import com.tapdata.tm.sso.dto.SpKeyPair;
import com.tapdata.tm.sso.entity.SsoExternalIdentity;
import com.tapdata.tm.sso.security.SamlPemUtil;
import com.tapdata.tm.sso.security.SsoSecretCipher;
import com.tapdata.tm.sso.security.SpKeyPairGenerator;
import com.tapdata.tm.sso.service.SamlConfigService;
import com.tapdata.tm.sso.service.SamlMetadataService;
import com.tapdata.tm.sso.service.SamlReplayCacheService;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MvcResult;

import java.security.PrivateKey;
import java.util.Date;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-11.6 SAML 2.0 配置持久化、AES-256-GCM 密钥轮换、配置校验、IdP/SP 元数据与索引补丁 L1 真实 MongoDB 集成测试。
 * <p>
 * 覆盖用例：{@code TM-11-6-L1-01}（承接种子 {@code TM-06-14}）至 {@code TM-11-6-L1-05}。
 */
@Tag("tm-l1")
@DisplayName("TM-11.6 SAML 配置、密钥加密、元数据与索引补丁 L1 MongoDB IT")
class SamlConfigAndMetadataMongoIT extends AbstractTmIntegrationTest {

    private static final String TEST_MASTER_KEY_32 = "tm-11-6-it-aes256-master-key-032";
    private static final String COLL_SSO_EXTERNAL_IDENTITY = "SsoExternalIdentity";
    private static final String COLL_SAML_REPLAY_CACHE = "SamlReplayCache";

    @Autowired
    private SamlConfigService samlConfigService;

    @Autowired
    private SamlMetadataService samlMetadataService;

    @Autowired
    private SamlReplayCacheService samlReplayCacheService;

    @Autowired
    private SpKeyPairGenerator spKeyPairGenerator;

    @Autowired
    private ObjectMapper objectMapper;

    private SsoSecretCipher originalCipher;
    private UserDetail admin;

    @BeforeEach
    void setUpSamlConfigSuite() {
        seed.forceBuildProfile("DAAS");
        originalCipher = (SsoSecretCipher) ReflectionTestUtils.getField(samlConfigService, "ssoSecretCipher");
        ReflectionTestUtils.setField(samlConfigService, "ssoSecretCipher", new SsoSecretCipher(TEST_MASTER_KEY_32));
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        seed.evictAllCaches();
        admin = seed.seedAdminUser("saml-cfg-admin-" + UUID.randomUUID().toString().substring(0, 8));
    }

    @AfterEach
    void tearDownSamlConfigSuite() {
        if (originalCipher != null) {
            ReflectionTestUtils.setField(samlConfigService, "ssoSecretCipher", originalCipher);
        }
        mongoTemplate.remove(Query.query(Criteria.where("category").is(CategoryEnum.SAML.getValue())), TmTestData.COLL_SETTINGS);
        seed.evictAllCaches();
    }

    @Test
    @DisplayName("TM-11-6-L1-01 (TM-06-14)：SAML 安全配置持久化、脱敏回显与省略可选加密/证书字段不覆盖原值")
    void tm11_6_l1_01_configPersistenceAndOmittedFieldsPreserved() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP L1-01");

        SamlConfigForm initial = new SamlConfigForm();
        initial.setEnabled(true);
        initial.setSpEntityId(idp.spEntityId());
        initial.setSpAcsUrl(idp.acsUrl());
        initial.setSpSloUrl("https://tapdata.it/api/sso/saml/slo");
        initial.setSpPrivateKey(spKeys.getPrivateKeyPem());
        initial.setSpCertificate(spKeys.getCertificatePem());
        initial.setIdpEntityId(idp.idpEntityId());
        initial.setIdpSsoUrl("https://idp.tapdata.it/sso");
        initial.setIdpSloUrl("https://idp.tapdata.it/slo");
        initial.setIdpSigningCertificate(idp.idpCertificatePem());
        initial.setWantAssertionsSigned(true);
        initial.setSignAuthnRequest(true);
        initial.setClockSkewSeconds(90);
        initial.setIdpInitiatedEnabled(true);
        initial.setJitProvisioningEnabled(true);
        initial.setLoginRedirectUrl("/#/custom-home");
        initial.setClaimUsername("username");
        initial.setClaimEmail("mail");
        initial.setClaimDisplayName("displayName");
        initial.setClaimGroups("groups");

        mockMvc.perform(asUser(post("/api/sso/saml/config/save")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(initial)), admin))
                .andExpect(status().isOk());
        seed.evictAllCaches();

        // 验证 GET 脱敏视图：不回显私钥原文，仅返回 spPrivateKeyConfigured=true
        MvcResult getRes = mockMvc.perform(asUser(get("/api/sso/saml/config"), admin))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode data = objectMapper.readTree(getRes.getResponse().getContentAsString()).path("data");
        assertTrue(data.path("enabled").asBoolean());
        assertEquals(idp.spEntityId(), data.path("spEntityId").asText());
        assertEquals(idp.idpEntityId(), data.path("idpEntityId").asText());
        assertTrue(data.path("spPrivateKeyConfigured").asBoolean(), "已配置私钥时 spPrivateKeyConfigured 应为 true");
        assertTrue(data.path("spPrivateKey").isMissingNode(), "脱敏视图绝不可回显 spPrivateKey 字段");
        assertFalse(getRes.getResponse().getContentAsString().contains("BEGIN PRIVATE KEY"),
                "GET /api/sso/saml/config 响应体不可泄露 PEM 私钥内容");

        // 验证 MongoDB Settings 真实落库结构：布尔项存 open，文本项存 value
        Document enabledDoc = mongoTemplate.getCollection(TmTestData.COLL_SETTINGS)
                .find(new Document("category", CategoryEnum.SAML.getValue())
                        .append("key", KeyEnum.SAML_LOGIN_ENABLE.getValue()))
                .first();
        assertNotNull(enabledDoc);
        assertEquals(Boolean.TRUE, enabledDoc.getBoolean("open"));

        // 二次保存省略 spPrivateKey / spCertificate / idpSigningCertificate 等可选字段，仅更新 clockSkewSeconds 与 loginRedirectUrl
        SamlConfigForm partialUpdate = new SamlConfigForm();
        partialUpdate.setClockSkewSeconds(180);
        partialUpdate.setLoginRedirectUrl("/#/updated-home");

        mockMvc.perform(asUser(post("/api/sso/saml/config/save")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(partialUpdate)), admin))
                .andExpect(status().isOk());
        seed.evictAllCaches();

        SamlConfig reloaded = samlConfigService.getConfig();
        assertEquals(180, reloaded.getClockSkewSeconds(), "显式提交的 clockSkewSeconds 应更新");
        assertEquals("/#/updated-home", reloaded.getLoginRedirectUrl(), "显式提交的 loginRedirectUrl 应更新");
        assertTrue(reloaded.isEnabled(), "省略的布尔开关 enabled 应保持原值 true");
        assertEquals(spKeys.getPrivateKeyPem(), reloaded.getSpPrivateKey(), "省略 spPrivateKey 时不得覆盖原有加密私钥");
        assertEquals(spKeys.getCertificatePem(), reloaded.getSpCertificate(), "省略 spCertificate 时不得覆盖原有 SP 证书");
        assertEquals(idp.idpCertificatePem(), reloaded.getIdpSigningCertificate(), "省略 idpSigningCertificate 时不得覆盖原有 IdP 证书");
    }

    @Test
    @DisplayName("TM-11-6-L1-02：AES-256-GCM 私钥落库加密、generate-keypair 密钥轮换与无主密钥拦截")
    void tm11_6_l1_02_aesGcmPrivateKeyEncryptionAndKeypairRotation() throws Exception {
        SamlConfigForm spMeta = new SamlConfigForm();
        spMeta.setSpEntityId("https://tapdata.it/sp-rotate");
        samlConfigService.saveConfig(spMeta);
        seed.evictAllCaches();

        // 1. 首次调用 POST /api/sso/saml/config/generate-keypair
        MvcResult firstRes = mockMvc.perform(asUser(post("/api/sso/saml/config/generate-keypair"), admin))
                .andExpect(status().isOk())
                .andReturn();
        String firstBody = firstRes.getResponse().getContentAsString();
        JsonNode firstData = objectMapper.readTree(firstBody).path("data");
        String firstCert = firstData.path("spCertificate").asText();
        assertTrue(firstCert.contains("BEGIN CERTIFICATE"), "generate-keypair 应返回 SP PEM 证书");
        assertFalse(firstBody.contains("BEGIN PRIVATE KEY"), "generate-keypair 绝不可返回私钥原文");
        seed.evictAllCaches();

        // 核验 MongoDB 密文 != 明文 PEM，且能被 SsoSecretCipher 正确解密为可用 RSA 私钥
        Document firstStored = mongoTemplate.getCollection(TmTestData.COLL_SETTINGS)
                .find(new Document("category", CategoryEnum.SAML.getValue())
                        .append("key", KeyEnum.SAML_SP_PRIVATE_KEY.getValue()))
                .first();
        assertNotNull(firstStored);
        String firstCiphertext = firstStored.getString("value");
        assertNotNull(firstCiphertext);
        assertFalse(firstCiphertext.contains("BEGIN PRIVATE KEY"), "MongoDB 中的 SP 私钥必须是 AES-256-GCM 密文");

        String firstDecrypted = samlConfigService.getConfig().getSpPrivateKey();
        assertNotNull(firstDecrypted);
        PrivateKey parsedKey = SamlPemUtil.parsePrivateKey(firstDecrypted);
        assertEquals("RSA", parsedKey.getAlgorithm());

        // 2. 再次调用 generate-keypair 轮换密钥对，密文与证书均应更新
        MvcResult secondRes = mockMvc.perform(asUser(post("/api/sso/saml/config/generate-keypair"), admin))
                .andExpect(status().isOk())
                .andReturn();
        String secondCert = objectMapper.readTree(secondRes.getResponse().getContentAsString())
                .path("data").path("spCertificate").asText();
        seed.evictAllCaches();

        Document secondStored = mongoTemplate.getCollection(TmTestData.COLL_SETTINGS)
                .find(new Document("category", CategoryEnum.SAML.getValue())
                        .append("key", KeyEnum.SAML_SP_PRIVATE_KEY.getValue()))
                .first();
        assertNotNull(secondStored);
        assertNotEquals(firstCert, secondCert, "轮换后的 SP 证书应与旧证书不同");
        assertNotEquals(firstCiphertext, secondStored.getString("value"), "轮换后的 SP 私钥密文应更新");

        // 3. 无主密钥（SSO_MASTER_KEY 未配置）时禁止写入私钥，且读取返回 null
        ReflectionTestUtils.setField(samlConfigService, "ssoSecretCipher", new SsoSecretCipher(""));
        SamlConfigForm keyForm = new SamlConfigForm();
        keyForm.setSpPrivateKey(firstDecrypted);
        assertThrows(IllegalStateException.class, () -> samlConfigService.saveConfig(keyForm),
                "未配置 SSO_MASTER_KEY 时写入私钥必须抛出 IllegalStateException");
        assertNull(samlConfigService.getConfig().getSpPrivateKey(),
                "未配置 SSO_MASTER_KEY 时解密私钥应安全返回 null");
    }

    @Test
    @DisplayName("TM-11-6-L1-03：SAML 配置校验与测试接口（必填项、URL、X.509 证书、弱签名算法与告警）")
    void tm11_6_l1_03_configValidationAndTestRules() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();

        // 1. 缺必填项 + 非法 URL + 坏证书 + 弱算法 + 关闭 wantAssertionsSigned 告警
        SamlConfigForm invalid = new SamlConfigForm();
        invalid.setSpEntityId("");
        invalid.setSpAcsUrl("ftp://bad-scheme.example/acs");
        invalid.setSpSloUrl("https://user:pass@tapdata.it/slo#frag");
        invalid.setIdpEntityId(idp.idpEntityId());
        invalid.setIdpSsoUrl("https://idp.tapdata.it/sso");
        invalid.setIdpSigningCertificate("NOT-A-VALID-CERT");
        invalid.setSignatureAlgorithm("http://www.w3.org/2000/09/xmldsig#rsa-sha1");
        invalid.setWantAssertionsSigned(false);

        MvcResult invalidRes = mockMvc.perform(asUser(post("/api/sso/saml/config/validate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalid)), admin))
                .andExpect(status().isOk())
                .andReturn();
        SamlValidationResult invalidResult = objectMapper.treeToValue(
                objectMapper.readTree(invalidRes.getResponse().getContentAsString()).path("data"),
                SamlValidationResult.class);
        assertFalse(invalidResult.isValid());
        assertTrue(invalidResult.getErrors().stream().anyMatch(e -> e.contains("spEntityId")));
        assertTrue(invalidResult.getErrors().stream().anyMatch(e -> e.contains("SP ACS URL")));
        assertTrue(invalidResult.getErrors().stream().anyMatch(e -> e.contains("SP SLO URL")));
        assertTrue(invalidResult.getErrors().stream().anyMatch(e -> e.contains("X.509")));
        assertTrue(invalidResult.getErrors().stream().anyMatch(e -> e.contains("Weak signature algorithm")));
        assertFalse(invalidResult.getWarnings().isEmpty(), "wantAssertionsSigned=false 应产生安全告警");

        // 2. 合法配置通过 /validate 与 /test
        SamlConfigForm valid = new SamlConfigForm();
        valid.setSpEntityId(idp.spEntityId());
        valid.setSpAcsUrl(idp.acsUrl());
        valid.setSpSloUrl("https://tapdata.it/api/sso/saml/slo");
        valid.setIdpEntityId(idp.idpEntityId());
        valid.setIdpSsoUrl("https://idp.tapdata.it/sso");
        valid.setIdpSloUrl("https://idp.tapdata.it/slo");
        valid.setIdpSigningCertificate(idp.idpCertificatePem());
        valid.setSignatureAlgorithm("http://www.w3.org/2001/04/xmldsig-more#rsa-sha256");
        valid.setWantAssertionsSigned(true);

        MvcResult testRes = mockMvc.perform(asUser(post("/api/sso/saml/config/test")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(valid)), admin))
                .andExpect(status().isOk())
                .andReturn();
        SamlValidationResult validResult = objectMapper.treeToValue(
                objectMapper.readTree(testRes.getResponse().getContentAsString()).path("data"),
                SamlValidationResult.class);
        assertTrue(validResult.isValid(), "合法配置应通过 /test 校验: " + validResult.getErrors());
        assertTrue(validResult.getErrors().isEmpty());
        assertTrue(validResult.getWarnings().isEmpty());
    }

    @Test
    @DisplayName("TM-11-6-L1-04：IdP 元数据解析（含 XXE 拒收与缺节点校验）与 SP 元数据 XML 导出")
    void tm11_6_l1_04_idpMetadataImportXxeRejectionAndSpMetadataExport() throws Exception {
        SamlIdpTestFixture idp = SamlIdpTestFixture.create();
        String idpXml = idp.buildIdpMetadataXml("https://idp.tapdata.it/sso/redirect", "https://idp.tapdata.it/slo/redirect");

        // 1. 合法 IdP Metadata 导入优先提取 HTTP-Redirect SSO/SLO 与签名证书
        MetadataImportRequest req = new MetadataImportRequest();
        req.setMetadataXml(idpXml);
        MvcResult importRes = mockMvc.perform(asUser(post("/api/sso/saml/config/import-idp-metadata")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)), admin))
                .andExpect(status().isOk())
                .andReturn();
        IdpMetadata parsed = objectMapper.treeToValue(
                objectMapper.readTree(importRes.getResponse().getContentAsString()).path("data"),
                IdpMetadata.class);
        assertEquals(idp.idpEntityId(), parsed.getIdpEntityId());
        assertEquals("https://idp.tapdata.it/sso/redirect", parsed.getIdpSsoUrl());
        assertEquals("https://idp.tapdata.it/slo/redirect", parsed.getIdpSloUrl());
        assertNotNull(parsed.getIdpSigningCertificate());
        assertFalse(parsed.getIdpSigningCertificate().contains("BEGIN CERTIFICATE"));

        // 2. XXE 外部实体注入必须被安全解析器拒收
        String xxeMetadata = "<?xml version=\"1.0\"?>"
                + "<!DOCTYPE EntityDescriptor [ <!ENTITY xxe SYSTEM \"file:///etc/passwd\"> ]>"
                + "<md:EntityDescriptor xmlns:md=\"urn:oasis:names:tc:SAML:2.0:metadata\" entityID=\"&xxe;\">"
                + "<md:IDPSSODescriptor protocolSupportEnumeration=\"urn:oasis:names:tc:SAML:2.0:protocol\"/>"
                + "</md:EntityDescriptor>";
        assertThrows(IllegalArgumentException.class, () -> samlMetadataService.parseIdpMetadata(xxeMetadata),
                "含 DOCTYPE/XXE 的 IdP 元数据必须拒绝解析");
        assertThrows(IllegalArgumentException.class, () -> samlMetadataService.parseIdpMetadata("<root/>"),
                "缺少 EntityDescriptor 的 XML 必须拒绝解析");

        // 3. SP 元数据导出（验证 KeyDescriptor signing/encryption 与 SingleLogoutService 在 ACS 之前）
        SpKeyPair spKeys = spKeyPairGenerator.generate("CN=TapData SP Export");
        SamlConfigForm spForm = new SamlConfigForm();
        spForm.setSpEntityId(idp.spEntityId());
        spForm.setSpAcsUrl(idp.acsUrl());
        spForm.setSpSloUrl("https://tapdata.it/api/sso/saml/slo");
        spForm.setSpCertificate(spKeys.getCertificatePem());
        spForm.setSignAuthnRequest(true);
        spForm.setWantAssertionsSigned(true);
        samlConfigService.saveConfig(spForm);
        seed.evictAllCaches();

        MvcResult exportRes = mockMvc.perform(asUser(get("/api/sso/saml/config/export-sp-metadata"), admin))
                .andExpect(status().isOk())
                .andReturn();
        String spXml = objectMapper.readTree(exportRes.getResponse().getContentAsString()).path("data").asText();
        assertTrue(spXml.contains("entityID=\"" + idp.spEntityId() + "\""));
        assertTrue(spXml.contains("AuthnRequestsSigned=\"true\""));
        assertTrue(spXml.contains("use=\"signing\""));
        assertTrue(spXml.contains("use=\"encryption\""));
        int sloIdx = spXml.indexOf("<md:SingleLogoutService");
        int acsIdx = spXml.indexOf("<md:AssertionConsumerService");
        assertTrue(sloIdx > 0 && acsIdx > sloIdx, "SingleLogoutService 必须位于 AssertionConsumerService 之前");

        // 4. 缺少 spEntityId/spAcsUrl 时构建 SP 元数据抛出 IllegalStateException
        assertThrows(IllegalStateException.class, () -> samlMetadataService.buildSpMetadata(SamlConfig.builder().build()));
    }

    @Test
    @DisplayName("TM-11-6-L1-05：索引补丁 V4_24_5（SsoExternalIdentity 唯一键）与 V4_24_6（SamlReplayCache 唯一键 + TTL）真库验证")
    void tm11_6_l1_05_indexPatchesCreateUniqueAndTtlIndexes() {
        // 幂等执行两个启动索引补丁
        PatchType patchType = new PatchType(AppType.DAAS, PatchTypeEnums.Script);
        new V4_24_5_SsoExternalIdentity_Index(patchType, PatchVersion.valueOf("4.24-5")).run();
        new V4_24_6_SamlReplayCache_TTL_Index(patchType, PatchVersion.valueOf("4.24-6")).run();

        // 1. 验证 SsoExternalIdentity 唯一复合索引 unq_sso_idp_nameId 生效
        List<Document> idIndexes = mongoTemplate.getCollection(COLL_SSO_EXTERNAL_IDENTITY).listIndexes().into(new java.util.ArrayList<>());
        boolean hasUniqueIdentityIdx = idIndexes.stream().anyMatch(idx ->
                "unq_sso_idp_nameId".equals(idx.getString("name")) && Boolean.TRUE.equals(idx.getBoolean("unique")));
        assertTrue(hasUniqueIdentityIdx, "SsoExternalIdentity 应存在唯一索引 unq_sso_idp_nameId: " + idIndexes);

        String idpId = "https://idp-idx.tapdata.it/" + UUID.randomUUID();
        String nameId = "idx-user-" + UUID.randomUUID() + "@tapdata.it";
        SsoExternalIdentity first = new SsoExternalIdentity();
        first.setIdpEntityId(idpId);
        first.setNameId(nameId);
        first.setTapdataUserId(new org.bson.types.ObjectId().toHexString());
        mongoTemplate.insert(first);
        seed.track(COLL_SSO_EXTERNAL_IDENTITY, first.getId());

        SsoExternalIdentity duplicate = new SsoExternalIdentity();
        duplicate.setIdpEntityId(idpId);
        duplicate.setNameId(nameId);
        duplicate.setTapdataUserId(new org.bson.types.ObjectId().toHexString());
        assertThrows(DuplicateKeyException.class, () -> mongoTemplate.insert(duplicate),
                "相同 (idpEntityId, nameId) 二次插入必须被唯一索引拦截");

        // 2. 验证 SamlReplayCache 唯一复合索引 unq_saml_replay_type_record 与 expiresAt TTL 索引生效
        List<Document> replayIndexes = mongoTemplate.getCollection(COLL_SAML_REPLAY_CACHE).listIndexes().into(new java.util.ArrayList<>());
        boolean hasUniqueReplayIdx = replayIndexes.stream().anyMatch(idx ->
                "unq_saml_replay_type_record".equals(idx.getString("name")) && Boolean.TRUE.equals(idx.getBoolean("unique")));
        boolean hasTtlIdx = replayIndexes.stream().anyMatch(idx -> {
            Document key = idx.get("key", Document.class);
            Number ttl = idx.get("expireAfterSeconds", Number.class);
            return key != null && key.containsKey("expiresAt") && ttl != null && ttl.longValue() == 0L;
        });
        assertTrue(hasUniqueReplayIdx, "SamlReplayCache 应存在唯一索引 unq_saml_replay_type_record: " + replayIndexes);
        assertTrue(hasTtlIdx, "SamlReplayCache 应存在 expiresAt expireAfterSeconds=0 的 TTL 索引: " + replayIndexes);

        String recordId = "_replay-idx-" + UUID.randomUUID();
        Date expiresAt = new Date(System.currentTimeMillis() + 300_000L);
        assertTrue(samlReplayCacheService.recordIfFirstUse("assertion", recordId, expiresAt));
        assertFalse(samlReplayCacheService.recordIfFirstUse("assertion", recordId, expiresAt),
                "同一 (type, recordId) 二次记录应返回 false 拦截重放");
        Document replayDoc = mongoTemplate.getCollection(COLL_SAML_REPLAY_CACHE)
                .find(new Document("type", "assertion").append("recordId", recordId))
                .first();
        assertNotNull(replayDoc);
        seed.track(COLL_SAML_REPLAY_CACHE, replayDoc.get("_id"));
    }
}
