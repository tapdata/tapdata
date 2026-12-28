package com.tapdata.tm.ds.tls;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.MongoClientSettings;
import com.tapdata.tm.agent.dto.AgentGroupDto;
import com.tapdata.tm.agent.dto.AgentToGroupDto;
import com.tapdata.tm.agent.dto.GroupDto;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.externalStorage.ExternalStorageType;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.init.SSLFileUtil;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.sso.dto.SamlConfigForm;
import com.tapdata.tm.sso.dto.SamlValidationResult;
import com.tapdata.tm.sso.service.SamlValidationService;
import com.tapdata.tm.user.service.UserServiceImpl;
import com.tapdata.tm.ws.dto.MessageInfo;
import com.tapdata.tm.ws.dto.WebSocketContext;
import com.tapdata.tm.ws.enums.MessageType;
import com.tapdata.tm.ws.handler.TestConnectionHandler;
import com.tapdata.tm.ws.handler.TestExternalStorageHandler;
import io.tapdata.mongodb.utils.SSLUtil;
import io.tapdata.testsupport.crypto.TestTlsMaterials;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.testsupport.util.TestTempDir;
import org.bouncycastle.openssl.PKCS8Generator;
import org.bouncycastle.openssl.jcajce.JcaPKCS8Generator;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8EncryptorBuilder;
import org.bouncycastle.operator.OutputEncryptor;
import org.bouncycastle.util.io.pem.PemWriter;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import java.io.ByteArrayInputStream;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.PrivateKey;
import java.security.Security;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-06.6（tapdata/tapdata-baseit#36，PR 改动触发，L2 跨组件）：
 * WS 数据源与外存测连掩码 SSL 凭据还原下发、仅服务端自定义 CA 单向 TLS 握手与过期/非信任证书拒连、
 * PEM/加密 PKCS8 私钥与 MongoDB SSLUtil 单向 CA 护栏、SAML X.509 与弱签名算法校验，
 * 以及批量修改连接 Agent 组后 WS 测连优先引擎路由切换与离线回落。
 */
@Tag("tm-l2")
@DisplayName("TM-06.6 单向自定义 CA TLS、证书/PKCS8 校验、SAML 弱算法与 WS 测连路由（L2 跨组件）")
class TlsCertificatesAndWsConnectionRoutingCrossComponentIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private TestConnectionHandler testConnectionHandler;

    @Autowired
    private TestExternalStorageHandler testExternalStorageHandler;

    @Autowired
    private DataSourceService dataSourceService;

    @Autowired
    private ExternalStorageService externalStorageService;

    @Autowired
    private AgentGroupService agentGroupService;

    @Autowired
    private UserServiceImpl userServiceImpl;

    @Autowired
    private SamlValidationService samlValidationService;

    private final List<ObjectId> cleanupAgentGroups = new ArrayList<>();
    private final List<String> cleanupMqParties = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
    }

    @AfterEach
    void tearDownExtras() {
        for (ObjectId gid : cleanupAgentGroups) {
            mongoTemplate.getCollection("AgentGroup").deleteMany(new Document("_id", gid));
        }
        cleanupAgentGroups.clear();
        if (!cleanupMqParties.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("$or", List.of(
                    new Document("sender", new Document("$in", cleanupMqParties)),
                    new Document("receiver", new Document("$in", cleanupMqParties))
            )));
            cleanupMqParties.clear();
        }
    }

    @Test
    @DisplayName("TM-06.6-09 WS 数据源测连掩码 SSL 凭据还原下发引擎（不污染原请求）与无权/缺凭据拦截")
    void tm06_6_09_shouldRestoreMaskedSslForAgentWithoutMutatingRequestAndRejectUnauthorizedOrMissing() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        MultiTenantAuthFixture.Identity owner = tenants.tenantA();
        MultiTenantAuthFixture.Identity intruder = tenants.tenantB();

        String engineId = "eng-ws09-" + tag;
        cleanupMqParties.add(engineId);
        seed.seedOnlineWorker(engineId, owner.user());
        String dbType = seedSimpleDbDef("ItMongoTest_" + tag);

        String realKey = "-----BEGIN PRIVATE KEY-----\nWS09-KEY-" + tag + "\n-----END PRIVATE KEY-----";
        String realPass = "Ws09Pass#" + tag;
        String realUri = "mongodb://u09:RealPwd09@127.0.0.1:27017/db09";

        DataSourceConnectionDto connDto = new DataSourceConnectionDto();
        connDto.setName(seed.uniqueName("ws09-conn"));
        connDto.setDatabase_type(dbType);
        connDto.setConnection_type("source_and_target");
        connDto.setPdkType("pdk");
        connDto.setPdkHash("hash-" + dbType);
        connDto.setSslKey(realKey);
        connDto.setSslPass(realPass);
        connDto.setDatabase_uri(realUri);
        connDto.setConfig(new LinkedHashMap<>(Map.of("sslKey", realKey, "sslPass", realPass, "uri", realUri)));
        DataSourceConnectionDto saved = dataSourceService.add(connDto, owner.user());
        seed.track(TmTestData.COLL_CONNECTIONS, saved.getId());

        // 1. 合法 View 权限发送 TEST_CONNECTION 带掩码 SSL + 脱敏 Mongo URI -> 下发引擎副本已还原，原请求对象保持 '******'
        String senderOk = "browser-ok-" + tag;
        cleanupMqParties.add(senderOk);
        Map<String, Object> submittedConfig = new LinkedHashMap<>();
        submittedConfig.put("sslKey", "******");
        submittedConfig.put("sslPass", "******");
        submittedConfig.put("uri", "mongodb://u09:******@127.0.0.1:27017/db09");
        Map<String, Object> reqData = new LinkedHashMap<>();
        reqData.put("id", saved.getId().toHexString());
        reqData.put("database_type", "mongodb");
        reqData.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        reqData.put("accessNodeProcessId", engineId);
        reqData.put("config", submittedConfig);
        reqData.put("sslKey", "******");
        reqData.put("sslPass", "******");

        MessageInfo msgOk = new MessageInfo();
        msgOk.setType(MessageType.TEST_CONNECTION.getType());
        msgOk.setData(reqData);
        testConnectionHandler.handleMessage(new WebSocketContext("sess-ok-" + tag, senderOk, owner.user().getUserId(), msgOk));

        List<Document> sentToEngine = seed.findMessageQueueDocs(engineId);
        assertEquals(1, sentToEngine.size(), "测连指令必须投递到目标引擎队列");
        Document enginePayload = sentToEngine.get(0).get("data", Document.class);
        Document engineConfig = enginePayload.get("config", Document.class);
        assertAll("下发引擎副本还原真实凭据且原请求 Map 不被污染",
                () -> assertEquals(realKey, engineConfig.getString("sslKey")),
                () -> assertEquals(realPass, engineConfig.getString("sslPass")),
                () -> assertEquals(realUri, engineConfig.getString("uri")),
                () -> assertEquals(realKey, enginePayload.getString("sslKey")),
                () -> assertEquals("******", reqData.get("sslKey"), "原请求 Map 顶层 sslKey 不得被污染"),
                () -> assertEquals("******", submittedConfig.get("sslKey"), "原请求 config.sslKey 不得被污染")
        );

        // 2. 跨租户无权用户发送 TEST_CONNECTION -> 回传 invalid + Connection info not found / Stored SSL credential is unavailable，不下发引擎
        String intruderEngine = "eng-ws09-intr-" + tag;
        seed.seedOnlineWorker(intruderEngine, intruder.user());
        String senderIntr = "browser-intr-" + tag;
        cleanupMqParties.addAll(List.of(intruderEngine, senderIntr));
        Map<String, Object> intrData = new LinkedHashMap<>();
        intrData.put("id", saved.getId().toHexString());
        intrData.put("database_type", "mongodb");
        intrData.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        intrData.put("accessNodeProcessId", intruderEngine);
        intrData.put("config", new LinkedHashMap<>(Map.of("sslKey", "******")));
        MessageInfo msgIntr = new MessageInfo();
        msgIntr.setType(MessageType.TEST_CONNECTION.getType());
        msgIntr.setData(intrData);
        testConnectionHandler.handleMessage(new WebSocketContext("sess-intr-" + tag, senderIntr, intruder.user().getUserId(), msgIntr));

        assertTrue(seed.findMessageQueueDocs(intruderEngine).isEmpty(), "无权测连绝不能下发引擎队列");
        List<Document> intrReplies = seed.findMessageQueueDocs(senderIntr);
        assertEquals(1, intrReplies.size());
        String intrReplyJson = intrReplies.get(0).toJson();
        assertTrue(intrReplyJson.contains("invalid") && (intrReplyJson.contains("Connection info not found")
                || intrReplyJson.contains("Stored SSL credential is unavailable")), intrReplyJson);

        // 3. 己方连接但库中缺失 SSL 凭据却传 '******' -> 回传 Stored SSL credential is unavailable 且不下发引擎
        ObjectId noSslConnId = seed.seedConnection(seed.uniqueName("ws09-nossl"), dbType, "hash-" + dbType,
                Map.of("host", "127.0.0.1"), owner.user());
        String senderMissing = "browser-miss-" + tag;
        cleanupMqParties.add(senderMissing);
        Map<String, Object> missData = new LinkedHashMap<>();
        missData.put("id", noSslConnId.toHexString());
        missData.put("database_type", dbType);
        missData.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        missData.put("accessNodeProcessId", engineId);
        missData.put("config", new LinkedHashMap<>(Map.of("sslKey", "******")));
        MessageInfo msgMiss = new MessageInfo();
        msgMiss.setType(MessageType.TEST_CONNECTION.getType());
        msgMiss.setData(missData);
        testConnectionHandler.handleMessage(new WebSocketContext("sess-miss-" + tag, senderMissing, owner.user().getUserId(), msgMiss));

        assertEquals(1, seed.findMessageQueueDocs(engineId).size(), "库缺凭据时不得新增下发引擎消息");
        List<Document> missReplies = seed.findMessageQueueDocs(senderMissing);
        assertEquals(1, missReplies.size());
        assertTrue(missReplies.get(0).toJson().contains("Stored SSL credential is unavailable"), missReplies.get(0).toJson());
    }

    @Test
    @DisplayName("TM-06.6-10 WS 外部存储测连自定义 CA/SSL 参数装配、脱敏还原透传与未知外存报错")
    void tm06_6_10_shouldAssembleExternalStorageSslRestoreMaskedFieldsAndRejectUnknownStorage() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls10-" + tag);
        TestTlsMaterials.TlsBundle pki = TestTlsMaterials.defaultSelfSignedPki();
        String engineId = "eng-ws10-" + tag;
        seed.seedOnlineWorker(engineId, admin.user());
        seedMongoDbDefinitionForExternalStorage(admin.user());

        String realUri = "mongodb://esuser:RealEsPwd" + tag + "@127.0.0.1:27017/esdb";
        String realCa = pki.caCertPem();
        String realKey = pki.clientKeyPem();
        String realPass = "EsPass#" + tag;
        String realToken = "EsTok#" + tag;

        // 1. 新建态（无 id）wrapMessageInfo 正确透传全部 SSL 布尔与证书字段
        Map<String, Object> newCfg = new LinkedHashMap<>();
        newCfg.put("type", ExternalStorageType.mongodb.name());
        newCfg.put("uri", realUri);
        newCfg.put("ssl", true);
        newCfg.put("sslCA", realCa);
        newCfg.put("sslKey", realKey);
        newCfg.put("sslPass", realPass);
        newCfg.put("accessToken", realToken);
        newCfg.put("sslValidate", true);
        newCfg.put("checkServerIdentity", true);

        MessageInfo wrappedNew = testExternalStorageHandler.wrapMessageInfo(admin.user(), newCfg, MessageType.TEST_CONNECTION);
        assertNotNull(wrappedNew);
        @SuppressWarnings("unchecked")
        Map<String, Object> newConnCfg = (Map<String, Object>) wrappedNew.getData().get("config");
        assertAll("新建态外存测连透传全部 SSL/CA 字段",
                () -> assertEquals(Boolean.TRUE, newConnCfg.get("ssl")),
                () -> assertEquals(realCa, newConnCfg.get("sslCA")),
                () -> assertEquals(realKey, newConnCfg.get("sslKey")),
                () -> assertEquals(realPass, newConnCfg.get("sslPass")),
                () -> assertEquals(Boolean.TRUE, newConnCfg.get("sslValidate")),
                () -> assertEquals(Boolean.TRUE, newConnCfg.get("checkServerIdentity"))
        );

        // 2. 已存在态提交 MASK_PWD -> replaceMaskPwdIfNeed 还原真实值并转交 TestConnectionHandler 下发引擎队列
        ExternalStorageDto ext = new ExternalStorageDto();
        ext.setName(seed.uniqueName("ws10-es"));
        ext.setType(ExternalStorageType.mongodb.name());
        ext.setUri(realUri);
        ext.setSsl(true);
        ext.setSslCA(realCa);
        ext.setSslKey(realKey);
        ext.setSslPass(realPass);
        ext.setAccessToken(realToken);
        ext.setSslValidate(true);
        ext.setCheckServerIdentity(false);
        ExternalStorageDto savedExt = externalStorageService.save(ext, admin.user());
        seed.track(TmTestData.COLL_EXTERNAL_STORAGE, savedExt.getId());

        Map<String, Object> existingMaskedReq = new LinkedHashMap<>();
        existingMaskedReq.put("id", savedExt.getId().toHexString());
        existingMaskedReq.put("type", ExternalStorageType.mongodb.name());
        existingMaskedReq.put("uri", "mongodb://esuser:" + ExternalStorageDto.MASK_PWD + "@127.0.0.1:27017/esdb");
        existingMaskedReq.put("ssl", true);
        existingMaskedReq.put("sslCA", ExternalStorageDto.MASK_PWD);
        existingMaskedReq.put("sslKey", ExternalStorageDto.MASK_PWD);
        existingMaskedReq.put("sslPass", ExternalStorageDto.MASK_PWD);
        existingMaskedReq.put("accessToken", ExternalStorageDto.MASK_PWD);

        MessageInfo wrappedExisting = testExternalStorageHandler.wrapMessageInfo(
                admin.user(), existingMaskedReq, MessageType.TEST_CONNECTION);
        @SuppressWarnings("unchecked")
        Map<String, Object> restoredCfg = (Map<String, Object>) wrappedExisting.getData().get("config");
        assertAll("已存在态外存测连自动还原脱敏 SSL/Token/URI 密码",
                () -> assertEquals(realUri, restoredCfg.get("uri")),
                () -> assertEquals(realCa, restoredCfg.get("sslCA")),
                () -> assertEquals(realKey, restoredCfg.get("sslKey")),
                () -> assertEquals(realPass, restoredCfg.get("sslPass")),
                () -> assertEquals(realToken, restoredCfg.get("accessToken"))
        );

        // 3. 未知 externalStorageId -> handleMessage 回传 NotFoundStorage 失败消息
        String senderUnknown = "es-unknown-" + tag;
        cleanupMqParties.add(senderUnknown);
        MessageInfo unknownMsg = new MessageInfo();
        unknownMsg.setType(MessageType.TEST_EXTERNAL_STORAGE.getType());
        unknownMsg.setData(new LinkedHashMap<>(Map.of("id", new ObjectId().toHexString(), "type", "mongodb")));
        testExternalStorageHandler.handleMessage(new WebSocketContext("sess-es-" + tag, senderUnknown, admin.user().getUserId(), unknownMsg));

        List<Document> errDocs = seed.findMessageQueueDocs(senderUnknown);
        assertEquals(1, errDocs.size());
        String errJson = errDocs.get(0).toJson();
        assertTrue(errJson.contains("NotFoundStorage") && errJson.contains("invalid"), errJson);
    }

    @Test
    @DisplayName("TM-06.6-11 仅服务端自定义 CA 单向 TLS 握手成功 vs 过期证书与陌生 CA 严格拒连（TestTlsMaterials）")
    void tm06_6_11_shouldEstablishServerOnlyCustomCaTlsAndRejectExpiredOrUntrustedServerCert() throws Exception {
        TestTlsMaterials.TlsBundle trustedPki = TestTlsMaterials.defaultSelfSignedPki();
        TestTlsMaterials.TlsBundle strangerPki = TestTlsMaterials.generateSelfSignedPki("Stranger-IT-CA", "localhost");

        // 调用生产 UserServiceImpl#createSSLContext 仅载入自定义 CA PEM（KeyManager=null 免客户端私钥）
        SSLContext clientCtx = ReflectionTestUtils.invokeMethod(
                userServiceImpl, "createSSLContext",
                new ByteArrayInputStream(trustedPki.caCertPem().getBytes(StandardCharsets.UTF_8)));
        assertNotNull(clientCtx);

        // 1. 合法服务端证书 -> 单向自定义 CA TLS 握手成功返回 200
        try (InProcessHttpMockServer goodTls = InProcessHttpMockServer.startHttps(trustedPki.serverSslContext(), false)) {
            goodTls.whenGet("/tls-ok", InProcessHttpMockServer.ResponseSpec.json(200, "{\"tls\":\"ok\"}"));
            HttpsURLConnection conn = (HttpsURLConnection) URI.create("https://127.0.0.1:" + goodTls.port() + "/tls-ok")
                    .toURL().openConnection();
            conn.setSSLSocketFactory(clientCtx.getSocketFactory());
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(5000);
            assertEquals(200, conn.getResponseCode(), "仅服务端自定义 CA 合法证书必须 TLS 握手成功");
            conn.disconnect();
        }

        // 2. 服务端切换为已过期证书 -> 严格抛 SSLHandshakeException（链含 CertificateExpiredException）拒连
        try (InProcessHttpMockServer expiredTls = InProcessHttpMockServer.startHttps(trustedPki.expiredServerSslContext(), false)) {
            HttpsURLConnection conn = (HttpsURLConnection) URI.create("https://127.0.0.1:" + expiredTls.port() + "/expired")
                    .toURL().openConnection();
            conn.setSSLSocketFactory(clientCtx.getSocketFactory());
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(5000);
            SSLHandshakeException ex = assertThrows(SSLHandshakeException.class, conn::getResponseCode);
            assertTrue(causeChainContains(ex, "CertificateExpiredException") || causeChainContains(ex, "NotAfter"),
                    "已过期服务端证书必须被校验证书有效期拒绝: " + ex);
            conn.disconnect();
        }

        // 3. 服务端切换为陌生 CA 签发证书 -> 严格抛 SSLHandshakeException 拒连，绝不退化为 TrustAll
        try (InProcessHttpMockServer untrustedTls = InProcessHttpMockServer.startHttps(strangerPki.serverSslContext(), false)) {
            HttpsURLConnection conn = (HttpsURLConnection) URI.create("https://127.0.0.1:" + untrustedTls.port() + "/stranger")
                    .toURL().openConnection();
            conn.setSSLSocketFactory(clientCtx.getSocketFactory());
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(5000);
            assertThrows(SSLHandshakeException.class, conn::getResponseCode,
                    "陌生 CA 签发的服务端证书必须被拒绝，严禁退化为 TrustAll");
            conn.disconnect();
        }
    }

    @Test
    @DisplayName("TM-06.6-12 PEM 校验、加密 PKCS8 私钥解密与 MongoDB SSLUtil 单向 CA 现状护栏（TAP-13104）")
    void tm06_6_12_shouldValidatePemDecryptPkcs8KeyAndGuardMongoSslUtilCaOnlyBranch() throws Exception {
        TestTlsMaterials.TlsBundle pki = TestTlsMaterials.defaultSelfSignedPki();
        String keyPass = "Pkcs8Secret#2026";
        String encryptedPkcs8Pem = encryptPrivateKeyToPkcs8Pem(pki.clientKey(), keyPass);

        try (TestTempDir tmp = TestTempDir.create("ssl-files")) {
            Path caFile = tmp.path().resolve("ca.pem");
            Path clientCombinedPem = tmp.path().resolve("client-combined.pem");
            Path encryptedKeyFile = tmp.path().resolve("enc-key.pem");
            Path brokenFile = tmp.path().resolve("broken.pem");

            Files.writeString(caFile, pki.caCertPem(), StandardCharsets.UTF_8);
            Files.writeString(clientCombinedPem, pki.clientCertPem() + "\n" + pki.clientKeyPem(), StandardCharsets.UTF_8);
            Files.writeString(encryptedKeyFile, encryptedPkcs8Pem, StandardCharsets.UTF_8);
            Files.writeString(brokenFile, "NOT A PEM FILE", StandardCharsets.UTF_8);

            // 1. SSLFileUtil 接受标准证书/私钥（含加密 PKCS8）并拒收损坏/缺头尾/不存在文件
            assertAll("SSLFileUtil PEM 校验",
                    () -> assertNotNull(SSLFileUtil.readAndValidateCertificate(caFile.toString())),
                    () -> assertNotNull(SSLFileUtil.readAndValidatePrivateKey(clientCombinedPem.toString())),
                    () -> assertNotNull(SSLFileUtil.readAndValidatePrivateKey(encryptedKeyFile.toString())),
                    () -> assertNull(SSLFileUtil.readAndValidateCertificate(brokenFile.toString())),
                    () -> assertNull(SSLFileUtil.readAndValidatePrivateKey(brokenFile.toString())),
                    () -> assertNull(SSLFileUtil.readAndValidateCertificate(tmp.path().resolve("absent.pem").toString()))
            );

            // 2. SSLUtil#createSSLContext / createPrivateKey 正确解密口令保护 PKCS8 私钥，错口令明确抛错
            String strippedEncKey = SSLUtil.retrivePrivateKey(encryptedKeyFile.toFile());
            List<String> clientCerts = SSLUtil.retriveCertificates(clientCombinedPem.toFile());
            List<String> caCerts = SSLUtil.retriveCertificates(caFile.toFile());

            SSLContext mtlsCtx = SSLUtil.createSSLContext(strippedEncKey, clientCerts, caCerts, keyPass);
            assertNotNull(mtlsCtx, "正确口令解密 PKCS8 私钥并构造 SSLContext 必须成功");
            Exception wrongPwdEx = assertThrows(Exception.class,
                    () -> SSLUtil.createSSLContext(strippedEncKey, clientCerts, caCerts, "WrongPassword!"));
            assertTrue(wrongPwdEx.getMessage() != null && wrongPwdEx.getMessage().contains("Failed to decrypt private key"),
                    "错误私钥口令必须明确抛错: " + wrongPwdEx.getMessage());

            // 3. MongoDB SSLUtil#mongoClientSettings：双证书与 tlsAllowInvalidCertificates=true 分支生效
            MongoClientSettings dualSettings = SSLUtil.mongoClientSettings(
                    true, clientCombinedPem.toString(), caFile.toString(), null, "mongodb://127.0.0.1:27017/test");
            assertTrue(dualSettings.getSslSettings().isEnabled());
            assertNotNull(dualSettings.getSslSettings().getContext());

            MongoClientSettings allowInvalidSettings = SSLUtil.mongoClientSettings(
                    true, null, null, null, "mongodb://127.0.0.1:27017/test?tlsAllowInvalidCertificates=true");
            assertTrue(allowInvalidSettings.getSslSettings().isEnabled());
            assertTrue(allowInvalidSettings.getSslSettings().isInvalidHostNameAllowed());
            assertNotNull(allowInvalidSettings.getSslSettings().getContext());

            // 4. TAP-13104 回归护栏：仅传 caPath 缺 keyPath 时，SSLUtil.java:260 要求两者皆非空导致单向 CA TLS 静默未启用
            MongoClientSettings caOnlySettings = SSLUtil.mongoClientSettings(
                    true, null, caFile.toString(), null, "mongodb://127.0.0.1:27017/test");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#36/TM-DEF-TBD-5B-16",
                    "io.tapdata.mongodb.utils.SSLUtil#mongoClientSettings(L260) 仅支持 keyPath&&caPath 同时非空，仅传 caPath 单向 TLS 静默不生效(TAP-13104)",
                    "单向 CA TLS",
                    () -> {
                        assertTrue(caOnlySettings.getSslSettings().isEnabled(),
                                "仅传 caPath（免客户端私钥）时单向 CA TLS 必须启用");
                        assertNotNull(caOnlySettings.getSslSettings().getContext(),
                                "仅传 caPath 时单向 CA TLS 必须装配自定义 TrustManager SSLContext");
                    });
        }
    }

    @Test
    @DisplayName("TM-06.6-13 SAML X.509 证书（PEM 与裸 Base64）校验、非法证书拦截与弱签名算法（SHA-1/MD5）拒绝")
    void tm06_6_13_shouldValidateSamlX509PemAndBareBase64RejectWeakAlgorithmsAndWarnUnsigned() {
        TestTlsMaterials.TlsBundle pki = TestTlsMaterials.defaultSelfSignedPki();
        String pemCert = pki.serverCertPem();
        String bareBase64 = pemCert
                .replace("-----BEGIN CERTIFICATE-----", "")
                .replace("-----END CERTIFICATE-----", "")
                .replaceAll("\\s+", "");

        // 1. 标准 PEM 与裸 Base64 两种形态均通过校验
        SamlValidationResult pemRes = samlValidationService.validate(validSamlForm(pemCert, "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256", true));
        SamlValidationResult bareRes = samlValidationService.validate(validSamlForm(bareBase64, "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256", true));
        assertAll("标准 PEM 与裸 Base64 合法证书均通过",
                () -> assertTrue(pemRes.isValid(), "errors=" + pemRes.getErrors()),
                () -> assertTrue(pemRes.getWarnings().isEmpty()),
                () -> assertTrue(bareRes.isValid(), "errors=" + bareRes.getErrors())
        );

        // 2. 截断/非法证书精确报错 'is not a valid X.509 certificate'
        SamlValidationResult badCertRes = samlValidationService.validate(validSamlForm("INVALID_TRUNCATED_CERT==", null, true));
        assertFalse(badCertRes.isValid());
        assertTrue(badCertRes.getErrors().stream().anyMatch(e -> e.contains("is not a valid X.509 certificate")),
                "errors=" + badCertRes.getErrors());

        // 3. 弱签名算法（sha1 / rsa-sha1 / md5 / dsa-sha1）全部报错 'Weak signature algorithm is not allowed'
        for (String weakAlg : List.of(
                "http://www.w3.org/2000/09/xmldsig#rsa-sha1",
                "http://www.w3.org/2000/09/xmldsig#dsa-sha1",
                "sha1",
                "md5")) {
            SamlValidationResult weakRes = samlValidationService.validate(validSamlForm(pemCert, weakAlg, true));
            assertFalse(weakRes.isValid(), "弱算法 " + weakAlg + " 必须被拒");
            assertTrue(weakRes.getErrors().stream().anyMatch(e -> e.contains("Weak signature algorithm is not allowed")),
                    "weakAlg=" + weakAlg + ", errors=" + weakRes.getErrors());
        }

        // 4. wantAssertionsSigned=false 产出安全 warning 但不阻断 valid
        SamlValidationResult unsignedRes = samlValidationService.validate(validSamlForm(pemCert, null, false));
        assertTrue(unsignedRes.isValid());
        assertTrue(unsignedRes.getWarnings().stream().anyMatch(w -> w.contains("Assertion signing is disabled")),
                "warnings=" + unsignedRes.getWarnings());
    }

    @Test
    @DisplayName("TM-06.6-14 批量修改连接 Agent 组与优先级后 WS 测连路由实时切换与优先引擎离线回落（TAP-12827）")
    void tm06_6_14_shouldRouteWsTestConnectionToPriorityEngineAndFallbackWhenPriorityOffline() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls14-" + tag);
        String priEngine = "eng-pri-" + tag;
        String bakEngine = "eng-bak-" + tag;
        cleanupMqParties.addAll(List.of(priEngine, bakEngine, "sender-online-" + tag, "sender-fallback-" + tag));
        ObjectId priWorkerId = seed.seedOnlineWorker(priEngine, admin.user());
        seed.seedOnlineWorker(bakEngine, admin.user());
        String groupId = seedAgentGroup("grp-14-" + tag, List.of(priEngine, bakEngine), admin.user());

        ObjectId connId = seed.seedConnection(seed.uniqueName("ws14-conn"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1"), admin.user());

        // 1. 经真实 HTTP PATCH /api/Connections/batch-agent-settings 将连接切至引擎组并设 priorityProcessId=priEngine
        String patchBody = MAPPER.writeValueAsString(Map.of(
                "requestId", "req-14-" + tag,
                "connectionIds", List.of(connId.toHexString()),
                "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name(),
                        "accessNodeProcessId", groupId,
                        "priorityProcessId", priEngine
                )
        ));
        HttpResponse<String> patchResp = httpPatchJson("/api/Connections/batch-agent-settings", patchBody, admin.bearerHeaders());
        assertEquals(1L, MAPPER.readTree(patchResp.body()).path("data").path("updatedCount").asLong(), patchResp.body());

        Document updatedConn = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertEquals(groupId, updatedConn.getString("accessNodeProcessId"));
        assertEquals(priEngine, updatedConn.getString("priorityProcessId"));

        // 2. 双引擎均在线时触发 WS TEST_CONNECTION -> 精确投递至优先引擎 priEngine 队列
        sendGroupTestConnection(connId, updatedConn, admin.user(), "sender-online-" + tag);
        assertEquals(1, seed.findMessageQueueDocs(priEngine).size(), "优先引擎在线时必须精确投递至 priEngine");
        assertEquals(0, seed.findMessageQueueDocs(bakEngine).size(), "优先引擎在线时不应发往备选引擎");

        // 3. 将 priEngine 回拨离线（ping_time 10 分钟前）后再次发 TEST_CONNECTION -> 自动回落至组内在线 bakEngine
        seed.backdateEpochMillis(TmTestData.COLL_WORKERS, priWorkerId, "ping_time", Duration.ofMinutes(10));
        sendGroupTestConnection(connId, updatedConn, admin.user(), "sender-fallback-" + tag);
        assertEquals(1, seed.findMessageQueueDocs(priEngine).size(), "离线优先引擎不应收到新测连消息");
        assertEquals(1, seed.findMessageQueueDocs(bakEngine).size(), "优先引擎离线时必须自动回落至组内其他在线引擎 bakEngine");
    }

    private void sendGroupTestConnection(ObjectId connId, Document connDoc, UserDetail user, String sender) throws Exception {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("id", connId.toHexString());
        data.put("database_type", "Mysql");
        data.put("accessNodeType", connDoc.getString("accessNodeType"));
        data.put("accessNodeProcessId", connDoc.getString("accessNodeProcessId"));
        data.put("priorityProcessId", connDoc.getString("priorityProcessId"));
        MessageInfo msg = new MessageInfo();
        msg.setType(MessageType.TEST_CONNECTION.getType());
        msg.setData(data);
        testConnectionHandler.handleMessage(new WebSocketContext("sess-" + sender, sender, user.getUserId(), msg));
    }

    private String seedAgentGroup(String name, List<String> agentIds, UserDetail owner) {
        GroupDto groupDto = new GroupDto();
        groupDto.setName(name);
        AgentGroupDto created = agentGroupService.createGroup(groupDto, owner);
        Document raw = mongoTemplate.getCollection("AgentGroup").find(new Document("groupId", created.getGroupId())).first();
        if (raw != null) {
            cleanupAgentGroups.add(raw.getObjectId("_id"));
        }
        AgentToGroupDto toGroup = new AgentToGroupDto();
        toGroup.setGroupId(List.of(created.getGroupId()));
        toGroup.setAgentId(agentIds);
        agentGroupService.batchOperator(toGroup, owner);
        return created.getGroupId();
    }

    private String seedSimpleDbDef(String dbType) {
        ObjectId id = seed.seedDatabaseType("pdk-" + dbType, "hash-" + dbType, dbType, "{}");
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("scope", "public")
                        .append("is_deleted", false)
                        .append("pdkAPIBuildNumber", 10)
                        .append("properties", new Document("connection", new Document("properties", new Document(
                                "uri", new Document("type", "string")))))));
        return dbType;
    }

    private void seedMongoDbDefinitionForExternalStorage(UserDetail owner) {
        if (mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                .countDocuments(new Document("type", "MongoDB").append("is_deleted", new Document("$ne", true))) == 0) {
            ObjectId id = seed.seedDatabaseType("mongodb", "it-mongo-es-hash-" + shortTag(), "MongoDB", "{}");
            mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                    new Document("_id", id),
                    new Document("$set", new Document("scope", "public")
                            .append("is_deleted", false)
                            .append("latest", true)
                            .append("pdkAPIBuildNumber", 10)
                            .append("authentication", "All")
                            .append("tags", List.of("All"))
                            .append("user_id", owner.getUserId())
                            .append("customId", owner.getCustomerId())));
        }
    }

    private static String encryptPrivateKeyToPkcs8Pem(PrivateKey key, String password) throws Exception {
        if (Security.getProvider("BC") == null) {
            Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
        }
        OutputEncryptor encryptor = new JceOpenSSLPKCS8EncryptorBuilder(PKCS8Generator.AES_256_CBC)
                .setProvider("BC")
                .setPassword(password.toCharArray())
                .build();
        JcaPKCS8Generator gen = new JcaPKCS8Generator(key, encryptor);
        StringWriter sw = new StringWriter();
        try (PemWriter pw = new PemWriter(sw)) {
            pw.writeObject(gen.generate());
        }
        return sw.toString();
    }

    private static SamlConfigForm validSamlForm(String cert, String sigAlg, boolean wantAssertionsSigned) {
        SamlConfigForm form = new SamlConfigForm();
        form.setSpEntityId("https://sp.tapdata.it/saml");
        form.setSpAcsUrl("https://sp.tapdata.it/api/auth/saml/acs");
        form.setIdpEntityId("https://idp.example.com/saml");
        form.setIdpSsoUrl("https://idp.example.com/sso");
        form.setIdpSigningCertificate(cert);
        form.setSignatureAlgorithm(sigAlg);
        form.setWantAssertionsSigned(wantAssertionsSigned);
        return form;
    }

    private static boolean causeChainContains(Throwable t, String keyword) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur.getClass().getName().contains(keyword)
                    || (cur.getMessage() != null && cur.getMessage().contains(keyword))) {
                return true;
            }
        }
        return false;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
