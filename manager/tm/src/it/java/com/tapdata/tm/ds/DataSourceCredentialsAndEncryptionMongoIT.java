package com.tapdata.tm.ds;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.utils.AES256Util;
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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ds.DataSourceItFixture.COLL_MODULES;
import static com.tapdata.tm.ds.DataSourceItFixture.agentHeaders;
import static com.tapdata.tm.ds.DataSourceItFixture.browserHeaders;
import static com.tapdata.tm.ds.DataSourceItFixture.copyWithAuthType;
import static com.tapdata.tm.ds.DataSourceItFixture.parseJson;
import static com.tapdata.tm.ds.DataSourceItFixture.seedBrowserToken;
import static com.tapdata.tm.ds.DataSourceItFixture.seedPdkDefinition;
import static com.tapdata.tm.ds.DataSourceItFixture.shortTag;
import static com.tapdata.tm.ds.DataSourceItFixture.toJson;
import static com.tapdata.tm.ds.DataSourceItFixture.urlEncode;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-06.2（tapdata/tapdata-baseit#32，PR 必跑，14 条原子用例）：
 * 敏感凭据加密落盘、非 ACCESS_CODE/非 Agent 脱敏分流、编辑留空与掩码回填保真、
 * sslKey/sslPass 嵌套同步、点路径并发乐观锁及 MongoDB URI 编码保真闭环。
 */
@Tag("tm-l1")
@DisplayName("TM-06.2 敏感凭据加密、脱敏分流、留空保真与 sslKey/sslPass 闭环（L1 真 Mongo）")
class DataSourceCredentialsAndEncryptionMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    @Autowired
    private DataSourceRepository dataSourceRepository;

    private MultiTenantAuthFixture.Identity adminA;
    private MultiTenantAuthFixture.Identity adminB;
    private String browserTokenA;
    private String browserTokenB;
    private String mysqlType;
    private String mysqlPdkHash;
    private String mongoType;
    private String mongoPdkHash;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        String tag = shortTag();
        adminA = auth.admin("tm062a-" + tag);
        adminB = auth.admin("tm062b-" + tag);
        browserTokenA = seedBrowserToken(seed, adminA.user());
        browserTokenB = seedBrowserToken(seed, adminB.user());

        mysqlType = "ItSecMysql_" + tag;
        mysqlPdkHash = "pdk-sec-mysql-" + tag;
        seedPdkDefinition(seed, "it-sec-mysql-" + tag, mysqlPdkHash, mysqlType, "MySQL Sec " + tag,
                DataSourceItFixture.defaultMysqlProperties(), null, adminA.user());

        mongoType = "mongodb";
        mongoPdkHash = "pdk-sec-mongo-" + tag;
        seedPdkDefinition(seed, "it-sec-mongo-" + tag, mongoPdkHash, mongoType, "Mongo Sec " + tag,
                DataSourceItFixture.defaultMongoProperties(), null, adminA.user());
    }

    @AfterEach
    void tearDownSideEffects() {
        DataSourceItFixture.cleanupUserSideEffects(mongoTemplate, adminA, adminB);
    }

    // ==================== TM-04-03 ====================

    @Test
    @DisplayName("TM-04-03 查询凭据脱敏（密码/Mongo URI 掩码/缺 spec 清 config）与 Agent UA 明文分流")
    void tm04_03_shouldMaskCredentialsForBrowserReturnPlaintextForAgentAndClearConfigWhenSpecMissing() {
        String rawPwd = "DbPass!2026#Sec";
        String rawSslKey = "BEGIN-KEY-ALPHA-0403";
        String mongoPwd = "MongoPass2026Sec";
        String rawMongoUri = "mongodb://muser:" + mongoPwd + "@10.1.0.10:27017/appdb?authSource=admin";

        // 1. 创建 MySQL 连接与 MongoDB 连接
        ObjectId mysqlId = createMysqlViaBrowser("SecMysql_" + shortTag(), rawPwd, rawSslKey, "SslPass!0403");
        ObjectId mongoId = createMongoViaBrowser("SecMongo_" + shortTag(), rawMongoUri);

        // 2. 浏览器（非 Agent、非 ACCESS_CODE）查询 MySQL 与 MongoDB：全脱敏且零泄露
        String browserMysqlBody = httpGet("/api/Connections/" + mysqlId.toHexString() + "?noSchema=true",
                browserHeaders(browserTokenA)).body();
        JsonNode browserMysql = parseJson(browserMysqlBody);
        assertEquals("ok", browserMysql.path("code").asText());
        JsonNode pwdNode = browserMysql.path("data").path("config").path("password");
        assertTrue(pwdNode.isMissingNode() || pwdNode.isNull(), "密码字段必须被 hiddenMqPasswd 置 null/省略");
        assertEquals("******", browserMysql.path("data").path("config").path("sslKey").asText());
        JsonNode sslPassNode = browserMysql.path("data").path("config").path("sslPass");
        assertTrue(sslPassNode.isMissingNode() || sslPassNode.isNull() || "******".equals(sslPassNode.asText()),
                "sslPass 必须被置空或掩码为 ******: " + browserMysqlBody);
        assertNoSecretLeak(browserMysqlBody, rawPwd, rawSslKey, "SslPass!0403");

        String browserMongoBody = httpGet("/api/Connections/" + mongoId.toHexString() + "?noSchema=true",
                browserHeaders(browserTokenA)).body();
        JsonNode browserMongo = parseJson(browserMongoBody);
        assertTrue(browserMongo.path("data").path("config").path("uri").asText().contains(":******@"),
                "Mongo config.uri 密码必须掩码为 ******: " + browserMongoBody);
        assertTrue(browserMongo.path("data").path("database_uri").asText().contains(":*********@"),
                "Mongo database_uri 密码必须掩码为 *********: " + browserMongoBody);
        assertNoSecretLeak(browserMongoBody, mongoPwd);

        // 3. Agent UA + ACCESS_CODE 查询：正常拿到明文密码与明文 URI
        JsonNode agentMysql = parseJson(httpGet("/api/Connections/" + mysqlId.toHexString() + "?noSchema=true",
                agentHeaders(adminA.accessToken())).body());
        JsonNode agentMongo = parseJson(httpGet("/api/Connections/" + mongoId.toHexString() + "?noSchema=true",
                agentHeaders(adminA.accessToken())).body());
        assertAll("Agent UA + ACCESS_CODE 获取明文配置",
                () -> assertEquals(rawPwd, agentMysql.path("data").path("config").path("password").asText()),
                () -> assertEquals(rawSslKey, agentMysql.path("data").path("config").path("sslKey").asText()),
                () -> assertEquals(rawMongoUri, agentMongo.path("data").path("config").path("uri").asText())
        );

        // 4. 缺 PDK spec 时（更新响应）清空返回 config 防止未知密码字段泄漏，但库内密文完好
        ObjectId orphanSpecConnId = createMysqlViaBrowser("OrphanSpec_" + shortTag(), rawPwd, rawSslKey, "SslPass!0403");
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", orphanSpecConnId),
                new Document("$set", new Document("pdkHash", "deleted-spec-" + shortTag())));
        Map<String, Object> patchNoConfig = new LinkedHashMap<>();
        patchNoConfig.put("id", orphanSpecConnId.toHexString());
        patchNoConfig.put("name", "OrphanSpecRenamed_" + shortTag());
        String orphanRespBody = httpPatchJson("/api/Connections", toJson(patchNoConfig), browserHeaders(browserTokenA)).body();
        JsonNode orphanResp = parseJson(orphanRespBody);
        assertEquals("ok", orphanResp.path("code").asText(), orphanRespBody);
        assertTrue(orphanResp.path("data").path("config").isMissingNode() || orphanResp.path("data").path("config").isNull(),
                "缺失 PDK 定义时编辑响应必须清空 config 防泄漏: " + orphanRespBody);
        assertNoSecretLeak(orphanRespBody, rawPwd, rawSslKey);
        DataSourceConnectionDto stillInDb = dataSourceService.findById(orphanSpecConnId, adminA.user());
        assertEquals(rawPwd, stillInDb.getConfig().get("password"), "清空响应 config 不得影响已落库密文");
    }

    // ==================== TM-04-04 ====================

    @Test
    @DisplayName("TM-04-04 编辑数据源留空/传 ****** 回填原密码 vs 传新密码覆写加密落库")
    void tm04_04_shouldPreserveOldSecretWhenBlankOrMaskedAndOverwriteWhenNewSecretProvided() {
        String oldPwd = "InitDbPwd#0404";
        String oldSslPass = "InitSslPass#0404";
        String connName = "KeepSecret_" + shortTag();
        ObjectId connId = createMysqlViaBrowser(connName, oldPwd, "InitSslKey#0404", oldSslPass);

        // 1. 改非敏感项（port=3307），password 留空、sslKey/sslPass 传 ****** -> 自动保留原密码与原 SSL
        Map<String, Object> keepPatch = new LinkedHashMap<>();
        keepPatch.put("id", connId.toHexString());
        keepPatch.put("name", connName);
        keepPatch.put("database_type", mysqlType);
        keepPatch.put("config", new LinkedHashMap<>(Map.of(
                "host", "10.1.0.2", "port", 3307, "database", "app", "user", "root",
                "password", "", "sslKey", "******", "sslPass", "******")));
        JsonNode rKeep = parseJson(httpPatchJson("/api/Connections", toJson(keepPatch), browserHeaders(browserTokenA)).body());
        assertEquals("ok", rKeep.path("code").asText(), rKeep.toString());

        DataSourceConnectionDto afterKeep = dataSourceService.findById(connId, adminA.user());
        assertAll("留空与掩码回填保留旧凭据",
                () -> assertEquals(3307, ((Number) afterKeep.getConfig().get("port")).intValue()),
                () -> assertEquals(oldPwd, afterKeep.getConfig().get("password")),
                () -> assertEquals("InitSslKey#0404", afterKeep.getConfig().get("sslKey")),
                () -> assertEquals(oldSslPass, afterKeep.getConfig().get("sslPass"))
        );

        // 2. 传入新密码与新 sslPass -> 覆写并加密落库
        String newPwd = "RotatedDbPwd#9999";
        String newSslPass = "RotatedSslPass#9999";
        Map<String, Object> rotatePatch = new LinkedHashMap<>();
        rotatePatch.put("id", connId.toHexString());
        rotatePatch.put("name", connName);
        rotatePatch.put("database_type", mysqlType);
        rotatePatch.put("config", new LinkedHashMap<>(Map.of(
                "host", "10.1.0.2", "port", 3308, "database", "app", "user", "root",
                "password", newPwd, "sslKey", "******", "sslPass", newSslPass)));
        JsonNode rRotate = parseJson(httpPatchJson("/api/Connections", toJson(rotatePatch), browserHeaders(browserTokenA)).body());
        assertEquals("ok", rRotate.path("code").asText(), rRotate.toString());

        DataSourceConnectionDto afterRotate = dataSourceService.findById(connId, adminA.user());
        Document rawDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertAll("新凭据覆写并加密落库",
                () -> assertEquals(newPwd, afterRotate.getConfig().get("password")),
                () -> assertEquals(newSslPass, afterRotate.getConfig().get("sslPass")),
                () -> assertEquals("InitSslKey#0404", afterRotate.getConfig().get("sslKey")),
                () -> assertNull(rawDoc.get("config"), "库内不得留明文 config"),
                () -> assertNotNull(rawDoc.getString("encryptConfig")),
                () -> assertNoSecretLeak(rawDoc.getString("encryptConfig"), newPwd, newSslPass)
        );
    }

    // ==================== TM-04-05 ====================

    @Test
    @DisplayName("TM-04-05 SSL 连接 sslPass 加密落库、编辑保真与 /Modules/apiDefinition 解密回读（TAP-12562）")
    void tm04_05_shouldEncryptSslPassPreserveOnEditAndDecryptInApiDefinition() {
        String sslPass = "TlsPassphrase#12562";
        String connName = "SslApiConn_" + shortTag();
        ObjectId connId = createMysqlViaBrowser(connName, "ApiDbPass#1", "PEM-KEY-12562", sslPass);

        // 1. 验证直查 Mongo 密文落盘且不含明文
        Document rawDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertNull(rawDoc.get("config"));
        assertNotNull(rawDoc.getString("encryptConfig"));
        assertNoSecretLeak(rawDoc.getString("encryptConfig"), sslPass);

        // 2. 编辑非敏感项（仅改 host，传掩码 sslPass）保真
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("id", connId.toHexString());
        patch.put("name", connName);
        patch.put("database_type", mysqlType);
        patch.put("config", new LinkedHashMap<>(Map.of(
                "host", "10.1.5.55", "port", 3306, "database", "api_db", "user", "root",
                "password", "", "sslKey", "******", "sslPass", "******")));
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(patch), browserHeaders(browserTokenA)).body()).path("code").asText());

        // 3. 发布 Data API（active 状态模块），调 /api/Modules/apiDefinition 验证解密回读原 sslPass
        seed.seedRawBson(COLL_MODULES, new Document()
                .append("name", "pub-api-" + shortTag())
                .append("connection", connId)
                .append("datasource", connId.toHexString())
                .append("tableName", "orders")
                .append("basePath", "/api/v1/orders_" + shortTag())
                .append("paths", List.of(new Document("name", "find").append("method", "GET").append("type", "preset").append("result", "Page")))
                .append("status", "active")
                .append("is_deleted", false)
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));

        JsonNode apiDef = parseJson(httpGet("/api/Modules/apiDefinition", agentHeaders(adminA.accessToken())).body());
        assertEquals("ok", apiDef.path("code").asText(), apiDef.toString());
        JsonNode matchedConn = null;
        for (JsonNode c : apiDef.path("data").path("connections")) {
            if (connId.toHexString().equals(c.path("id").asText())) {
                matchedConn = c;
                break;
            }
        }
        assertNotNull(matchedConn, "apiDefinition 必须包含已发布 API 所用连接: " + apiDef);
        assertEquals(sslPass, matchedConn.path("sslPass").asText(), "apiDefinition 必须解密回读原 sslPass");
        assertEquals("ApiDbPass#1", matchedConn.path("database_password").asText(), "apiDefinition 必须解密回读原数据库密码");
    }

    // ==================== TM-04-06 ====================

    @Test
    @DisplayName("TM-04-06 MongoDB URI 重载不被默认参数改写回库与非法 URI 快速失败诊断（TAP-11353）")
    void tm04_06_shouldPreserveMongoUriWithoutImplicitRewriteAndFailFastOnMalformedUri() {
        String customUri = "mongodb://u0406:Pass0406@192.0.2.10:27017/mydb?readPreference=secondaryPreferred&appName=tap_it";
        ObjectId mongoId = createMongoViaBrowser("MongoPreserve_" + shortTag(), customUri);

        // 多次 GET 读取 + 非 URI 字段更新，库内原始 URI 必须一字不差（不被注入 connectTimeoutMS/socketTimeoutMS 等默认参数）
        parseJson(httpGet("/api/Connections/" + mongoId.toHexString() + "?noSchema=true", browserHeaders(browserTokenA)).body());
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("id", mongoId.toHexString());
        patch.put("name", "MongoPreserveRenamed_" + shortTag());
        patch.put("database_type", mongoType);
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(patch), browserHeaders(browserTokenA)).body()).path("code").asText());

        DataSourceConnectionDto stored = dataSourceService.findById(mongoId, adminA.user());
        assertEquals(customUri, stored.getConfig().get("uri"), "Mongo URI 不得被默认参数改写回库");

        // 非法协议/缺主机 URI 快速失败返回准确业务错误码
        Map<String, Object> badUriPayload = new LinkedHashMap<>();
        badUriPayload.put("name", "MongoBadUri_" + shortTag());
        badUriPayload.put("database_type", mongoType);
        badUriPayload.put("pdkType", "pdk");
        badUriPayload.put("pdkHash", mongoPdkHash);
        badUriPayload.put("config", Map.of("uri", "http://192.0.2.10:27017/invalid"));
        JsonNode badResp = parseJson(httpPostJson("/api/Connections", toJson(badUriPayload), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.IllegalUserNameOrPasswd", badResp.path("code").asText(), badResp.toString());
    }

    // ==================== TM-06.2-01 ====================

    @Test
    @DisplayName("TM-06.2-01 sslKey/sslPass/sslKeyPassword 全读写端点响应掩码与伪造请求头不可绕过")
    void tm06_2_01_shouldMaskSslFieldsAcrossAllEndpointsAndBlockForgedUaBypass() {
        String topKey = "TOP-SSL-KEY-06201";
        String topPass = "TOP-SSL-PASS-06201";
        String nestedKey = "NESTED-SSL-KEY-06201";
        String nestedKeyPwd = "NESTED-SSL-KEYPWD-06201";

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("name", "AllEndpointsSsl_" + shortTag());
        payload.put("database_type", mysqlType);
        payload.put("pdkType", "pdk");
        payload.put("pdkHash", mysqlPdkHash);
        payload.put("connection_type", "source_target");
        payload.put("sslKey", topKey);
        payload.put("sslPass", topPass);
        payload.put("config", new LinkedHashMap<>(Map.of(
                "host", "10.2.0.1",
                "port", 3306,
                "sslKey", topKey,
                "sslPass", "", // 空白应保持空白，不替换为 ******
                "tls", Map.of("sslKey", nestedKey, "sslKeyPassword", nestedKeyPwd),
                "brokers", List.of(Map.of("sslKey", nestedKey, "sslPass", topPass)))));

        // 1. POST /api/Connections（浏览器）
        String postBody = httpPostJson("/api/Connections", toJson(payload), browserHeaders(browserTokenA)).body();
        JsonNode postResp = parseJson(postBody);
        assertEquals("ok", postResp.path("code").asText(), postBody);
        String connId = postResp.path("data").path("id").asText();
        assertEquals("******", postResp.path("data").path("sslKey").asText());
        assertEquals("******", postResp.path("data").path("sslPass").asText());
        assertNoSecretLeak(postBody, topKey, topPass, nestedKey, nestedKeyPwd);

        // 2. GET /api/Connections/{id}、GET list、GET findAll、GET listAll、GET findOne、GET customQuery、PATCH、PUT、copy
        String filterById = urlEncode("{\"where\":{\"_id\":\"" + connId + "\"}}");
        List<String> responses = List.of(
                httpGet("/api/Connections/" + connId + "?noSchema=true", browserHeaders(browserTokenA)).body(),
                httpGet("/api/Connections?filter=" + filterById, browserHeaders(browserTokenA)).body(),
                httpGet("/api/Connections/findAll?filter=" + filterById, browserHeaders(browserTokenA)).body(),
                httpGet("/api/Connections/listAll?filter=" + filterById, browserHeaders(browserTokenA)).body(),
                httpGet("/api/Connections/findOne?filter=" + filterById, browserHeaders(browserTokenA)).body(),
                httpGet("/api/Connections/" + connId + "/customQuery", browserHeaders(browserTokenA)).body(),
                httpPatchJson("/api/Connections/" + connId, toJson(Map.of("name", "AllEndpointsSsl_" + shortTag())), browserHeaders(browserTokenA)).body(),
                httpPostJson("/api/Connections/" + connId + "/copy", "{}", browserHeaders(browserTokenA)).body()
        );
        for (String respBody : responses) {
            assertEquals("ok", parseJson(respBody).path("code").asText(), respBody);
            assertNoSecretLeak(respBody, topKey, topPass, nestedKey, nestedKeyPwd);
        }

        // 校验空白 sslPass 保持 "" 而非 ******，深层 Map/List 均为 ******
        JsonNode getOne = parseJson(responses.get(0)).path("data");
        assertAll("深层 Map/List 掩码且空白保真",
                () -> assertEquals("******", getOne.path("config").path("sslKey").asText()),
                () -> assertEquals("", getOne.path("config").path("sslPass").asText()),
                () -> assertEquals("******", getOne.path("config").path("tls").path("sslKey").asText()),
                () -> assertEquals("******", getOne.path("config").path("tls").path("sslKeyPassword").asText()),
                () -> assertEquals("******", getOne.path("config").path("brokers").get(0).path("sslKey").asText()),
                () -> assertEquals("******", getOne.path("config").path("brokers").get(0).path("sslPass").asText())
        );

        // 3. 伪造 Agent User-Agent 与自定义头，但持浏览器 USERNAME_LOGIN token -> 绝不可绕过 isAccessCodeSession(user)
        Map<String, String> forgedHeaders = new LinkedHashMap<>();
        forgedHeaders.put("Authorization", "Bearer " + browserTokenA);
        forgedHeaders.put("User-Agent", "FlowEngine/1.0 Java/17");
        forgedHeaders.put("X-Tapdata-Internal", "true");
        forgedHeaders.put("Accept-Language", "en-US");
        String forgedBody = httpGet("/api/Connections/" + connId + "?noSchema=true", forgedHeaders).body();
        JsonNode forgedJson = parseJson(forgedBody);
        assertEquals("******", forgedJson.path("data").path("sslKey").asText(), "伪造 UA 不得绕过 SSL 掩码");
        assertEquals("******", forgedJson.path("data").path("config").path("tls").path("sslKeyPassword").asText());
        assertNoSecretLeak(forgedBody, topKey, topPass, nestedKey, nestedKeyPwd);
    }

    // ==================== TM-06.2-02 ====================

    @Test
    @DisplayName("TM-06.2-02 浏览器会话新建/upsert/update 直传脱敏占位符硬拦截")
    void tm06_2_02_shouldRejectMaskedPlaceholdersOnCreateReplaceAndUpsertForBrowserSession() {
        // 1. add / addWithSpecifiedId / replaceOrInsert(新增) / upsertWithWhere 传 sslKey=****** -> Datasource.SslCredentialRequired
        Map<String, Object> maskedSsl = new LinkedHashMap<>();
        maskedSsl.put("name", "MaskedSsl_" + shortTag());
        maskedSsl.put("database_type", mysqlType);
        maskedSsl.put("pdkType", "pdk");
        maskedSsl.put("pdkHash", mysqlPdkHash);
        maskedSsl.put("sslKey", "******");

        assertEquals("Datasource.SslCredentialRequired",
                parseJson(httpPostJson("/api/Connections", toJson(maskedSsl), browserHeaders(browserTokenA)).body()).path("code").asText());
        assertEquals("Datasource.SslCredentialRequired",
                parseJson(httpPostJson("/api/Connections?id=" + new ObjectId().toHexString(), toJson(maskedSsl), browserHeaders(browserTokenA)).body()).path("code").asText());
        assertEquals("Datasource.SslCredentialRequired",
                parseJson(httpPutJson("/api/Connections", toJson(maskedSsl), browserHeaders(browserTokenA)).body()).path("code").asText());

        // Service 层 upsertByWhere(where, dto, user) 精确拦截脱敏占位符
        var browserUser = copyWithAuthType(adminA.user(), AuthType.USERNAME_LOGIN.getValue());
        var sslDto = new DataSourceConnectionDto();
        sslDto.setName("SvcMaskedSsl_" + shortTag());
        sslDto.setDatabase_type(mysqlType);
        sslDto.setSslKey("******");
        var sslEx = assertThrows(com.tapdata.tm.base.exception.BizException.class,
                () -> dataSourceService.upsertByWhere(Where.where("_id", new ObjectId().toHexString()), sslDto, browserUser));
        assertEquals("Datasource.SslCredentialRequired", sslEx.getErrorCode());

        // 真实 HTTP POST /upsertWithWhere 暴露 DatasourceAop#afterUpdateByWherePointcut(L136) args[3] 数组越界覆盖业务异常缺陷
        String newWhere = urlEncode("{\"_id\":\"" + new ObjectId().toHexString() + "\"}");
        JsonNode upsertHttpResp = parseJson(httpPostJson("/api/Connections/upsertWithWhere?where=" + newWhere,
                toJson(maskedSsl), browserHeaders(browserTokenA)).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#32/TM-DEF-TBD-5A-09",
                "DatasourceAop#afterUpdateByWherePointcut(L136) 使用 @After 拦截全部 upsertByWhere 重载并硬取 args[3]，调用 3 参数 POST /api/Connections/upsertWithWhere 时必抛 ArrayIndexOutOfBoundsException 覆盖原 BizException",
                "SystemError",
                () -> assertEquals("Datasource.SslCredentialRequired", upsertHttpResp.path("code").asText(),
                        "HTTP /upsertWithWhere 应返回 Datasource.SslCredentialRequired 而非 AOP 越界: " + upsertHttpResp));

        // 2. 传含 ****** 或 ********* 的 database_uri / config.uri -> Datasource.MongoUriPasswordRequired
        for (String mask : List.of("******", "*********")) {
            Map<String, Object> maskedUri = new LinkedHashMap<>();
            maskedUri.put("name", "MaskedUri_" + shortTag());
            maskedUri.put("database_type", mongoType);
            maskedUri.put("pdkType", "pdk");
            maskedUri.put("pdkHash", mongoPdkHash);
            maskedUri.put("config", Map.of("uri", "mongodb://u:" + mask + "@10.2.0.9:27017/db"));

            assertEquals("Datasource.MongoUriPasswordRequired",
                    parseJson(httpPostJson("/api/Connections", toJson(maskedUri), browserHeaders(browserTokenA)).body()).path("code").asText());
            assertEquals("Datasource.MongoUriPasswordRequired",
                    parseJson(httpPutJson("/api/Connections", toJson(maskedUri), browserHeaders(browserTokenA)).body()).path("code").asText());
            var uriDto = new DataSourceConnectionDto();
            uriDto.setName("SvcMaskedUri_" + shortTag());
            uriDto.setDatabase_type(mongoType);
            uriDto.setConfig(new LinkedHashMap<>(Map.of("uri", "mongodb://u:" + mask + "@10.2.0.9:27017/db")));
            var uriEx = assertThrows(com.tapdata.tm.base.exception.BizException.class,
                    () -> dataSourceService.upsertByWhere(Where.where("_id", new ObjectId().toHexString()), uriDto, browserUser));
            assertEquals("Datasource.MongoUriPasswordRequired", uriEx.getErrorCode());
        }
    }

    // ==================== TM-06.2-03 ====================

    @Test
    @DisplayName("TM-06.2-03 updateCheck 省略 config 或省略嵌套 TLS 子块时的证书与凭据整块保真")
    void tm06_2_03_shouldPreserveConfigWhenOmittedAndPreserveNestedTlsBlockWhenOmitted() {
        String origName = "TlsOmit_" + shortTag();
        Map<String, Object> create = new LinkedHashMap<>();
        create.put("name", origName);
        create.put("database_type", mysqlType);
        create.put("pdkType", "pdk");
        create.put("pdkHash", mysqlPdkHash);
        create.put("sslKey", "MIRROR-KEY-01");
        create.put("sslPass", "MIRROR-PASS-01");
        create.put("config", new LinkedHashMap<>(Map.of(
                "host", "10.2.3.1",
                "port", 3306,
                "sslKey", "MIRROR-KEY-01",
                "sslPass", "MIRROR-PASS-01",
                "tls", Map.of("sslCert", "CERT-PEM-A", "verifyMode", "full", "sslKey", "TLS-KEY-01", "sslPass", "TLS-PASS-01"))));
        ObjectId connId = new ObjectId(parseJson(httpPostJson("/api/Connections", toJson(create),
                browserHeaders(browserTokenA)).body()).path("data").path("id").asText());

        // 1. config=null 且未改顶层 SSL 镜像 -> 不抹空旧密文配置
        Map<String, Object> patchNullConfig = Map.of("id", connId.toHexString(), "name", origName + "_r1", "database_type", mysqlType);
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(patchNullConfig),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto after1 = dataSourceService.findById(connId, adminA.user());
        assertEquals("MIRROR-KEY-01", after1.getConfig().get("sslKey"));
        assertEquals("CERT-PEM-A", ((Map<?, ?>) after1.getConfig().get("tls")).get("sslCert"));

        // 2. config=null 但仅修改顶层 sslKey 镜像 -> 经 copyConfigWithChangedSslMirrors 同步写入 config
        Map<String, Object> patchTopMirrorOnly = Map.of(
                "id", connId.toHexString(), "name", origName + "_r2", "database_type", mysqlType, "sslKey", "MIRROR-KEY-02");
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(patchTopMirrorOnly),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto after2 = dataSourceService.findById(connId, adminA.user());
        assertEquals("MIRROR-KEY-02", after2.getSslKey());
        assertEquals("MIRROR-KEY-02", after2.getConfig().get("sslKey"));
        assertEquals("MIRROR-PASS-01", after2.getConfig().get("sslPass"));

        // 3. 提交 config 但完全省略嵌套 tls 对象键 -> restoreSslSecrets 整块保留证书、选项与凭据
        Map<String, Object> patchOmitTls = new LinkedHashMap<>();
        patchOmitTls.put("id", connId.toHexString());
        patchOmitTls.put("name", origName + "_r3");
        patchOmitTls.put("database_type", mysqlType);
        patchOmitTls.put("config", new LinkedHashMap<>(Map.of("host", "10.2.3.99", "port", 3309)));
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(patchOmitTls),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto after3 = dataSourceService.findById(connId, adminA.user());
        @SuppressWarnings("unchecked")
        Map<String, Object> restoredTls = (Map<String, Object>) after3.getConfig().get("tls");
        assertAll("省略嵌套 tls 子块时整块保真",
                () -> assertEquals("10.2.3.99", after3.getConfig().get("host")),
                () -> assertNotNull(restoredTls),
                () -> assertEquals("CERT-PEM-A", restoredTls.get("sslCert")),
                () -> assertEquals("full", restoredTls.get("verifyMode")),
                () -> assertEquals("TLS-KEY-01", restoredTls.get("sslKey")),
                () -> assertEquals("TLS-PASS-01", restoredTls.get("sslPass"))
        );
    }

    // ==================== TM-06.2-04 ====================

    @Test
    @DisplayName("TM-06.2-04 顶层 SSL 镜像与嵌套 config 双向同步及多路径歧义防护")
    void tm06_2_04_shouldSyncUniqueNestedSslMirrorAndAvoidAmbiguousMultiPathOverwrite() {
        // 1. 唯一嵌套匹配路径：旧顶层 sslKey 仅与 config.primaryTls.sslKey 相等 -> 改顶层同步更新 primaryTls.sslKey
        String uniqueName = "UniqueMirror_" + shortTag();
        Map<String, Object> uniqueCreate = new LinkedHashMap<>();
        uniqueCreate.put("name", uniqueName);
        uniqueCreate.put("database_type", mysqlType);
        uniqueCreate.put("pdkType", "pdk");
        uniqueCreate.put("pdkHash", mysqlPdkHash);
        uniqueCreate.put("sslKey", "UNIQUE-NESTED-KEY");
        uniqueCreate.put("config", Map.of(
                "host", "10.2.4.1",
                "primaryTls", Map.of("sslKey", "UNIQUE-NESTED-KEY"),
                "backupTls", Map.of("sslKey", "OTHER-BACKUP-KEY")));
        ObjectId uniqueId = new ObjectId(parseJson(httpPostJson("/api/Connections", toJson(uniqueCreate),
                browserHeaders(browserTokenA)).body()).path("data").path("id").asText());

        Map<String, Object> uniquePatch = Map.of("id", uniqueId.toHexString(), "name", uniqueName, "database_type", mysqlType, "sslKey", "UPDATED-UNIQUE-KEY");
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(uniquePatch),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto afterUnique = dataSourceService.findById(uniqueId, adminA.user());
        assertAll("唯一嵌套路径镜像同步",
                () -> assertEquals("UPDATED-UNIQUE-KEY", afterUnique.getSslKey()),
                () -> assertEquals("UPDATED-UNIQUE-KEY", ((Map<?, ?>) afterUnique.getConfig().get("primaryTls")).get("sslKey")),
                () -> assertEquals("OTHER-BACKUP-KEY", ((Map<?, ?>) afterUnique.getConfig().get("backupTls")).get("sslKey"))
        );

        // 2. 多路径歧义防护：两处嵌套路径均等于旧顶层 sslKey -> sslMirrorFields 返回 null，绝不误改任一嵌套 TLS 条目
        String ambigName = "AmbigMirror_" + shortTag();
        Map<String, Object> ambigCreate = new LinkedHashMap<>();
        ambigCreate.put("name", ambigName);
        ambigCreate.put("database_type", mysqlType);
        ambigCreate.put("pdkType", "pdk");
        ambigCreate.put("pdkHash", mysqlPdkHash);
        ambigCreate.put("sslKey", "SHARED-KEY");
        ambigCreate.put("config", Map.of(
                "host", "10.2.4.2",
                "tlsA", Map.of("sslKey", "SHARED-KEY"),
                "tlsB", Map.of("sslKey", "SHARED-KEY")));
        ObjectId ambigId = new ObjectId(parseJson(httpPostJson("/api/Connections", toJson(ambigCreate),
                browserHeaders(browserTokenA)).body()).path("data").path("id").asText());

        Map<String, Object> ambigPatch = Map.of("id", ambigId.toHexString(), "name", ambigName, "database_type", mysqlType, "sslKey", "NEW-TOP-ONLY");
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(ambigPatch),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto afterAmbig = dataSourceService.findById(ambigId, adminA.user());
        assertAll("多处相等路径不误改嵌套 TLS",
                () -> assertEquals("NEW-TOP-ONLY", afterAmbig.getSslKey()),
                () -> assertEquals("SHARED-KEY", ((Map<?, ?>) afterAmbig.getConfig().get("tlsA")).get("sslKey")),
                () -> assertEquals("SHARED-KEY", ((Map<?, ?>) afterAmbig.getConfig().get("tlsB")).get("sslKey"))
        );
    }

    // ==================== TM-06.2-05 ====================

    @Test
    @DisplayName("TM-06.2-05 PUT /api/Connections（replaceOrInsert）权限、跨用户与缺失记录纯插入边界")
    void tm06_2_05_shouldEnforceReplaceOrInsertPermissionsCrossTenantGuardPureInsertAndMaskedRestore() {
        String rawMongoUri = "mongodb://putu:PutSecret05@10.2.5.1:27017/putdb";
        ObjectId connAId = createMongoViaBrowser("PutOwn_" + shortTag(), rawMongoUri);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connAId),
                new Document("$set", new Document("sslKey", "PUT-SSL-KEY-05")));

        // 1. 跨用户（租户 B 提交租户 A 的 ID）-> Datasource.NotFound 且不覆写
        Map<String, Object> crossPut = new LinkedHashMap<>();
        crossPut.put("id", connAId.toHexString());
        crossPut.put("name", "HijackByB_" + shortTag());
        crossPut.put("database_type", mongoType);
        JsonNode crossResp = parseJson(httpPutJson("/api/Connections", toJson(crossPut), browserHeaders(browserTokenB)).body());
        assertEquals("Datasource.NotFound", crossResp.path("code").asText(), crossResp.toString());
        assertNotEquals("HijackByB", seed.findDocById(TmTestData.COLL_CONNECTIONS, connAId).getString("name"));

        // 2. Enterprise 模式下无 Edit 权限用户 -> NotAuthorized
        if (isEnterpriseRuntime()) {
            MultiTenantAuthFixture.Identity viewer = auth.userWithPermissions(adminA.tenantId(), "v2_datasource_menu");
            String viewerBrowserTok = seedBrowserToken(seed, viewer.user());
            JsonNode unauthPut = parseJson(httpPutJson("/api/Connections", toJson(crossPut), browserHeaders(viewerBrowserTok)).body());
            assertEquals("NotAuthorized", unauthPut.path("code").asText(), unauthPut.toString());
        }

        // 3. ID 不存在时走 insertConnection 纯插入
        ObjectId freshId = new ObjectId();
        Map<String, Object> insertPut = new LinkedHashMap<>();
        insertPut.put("id", freshId.toHexString());
        insertPut.put("name", "PutFresh_" + shortTag());
        insertPut.put("database_type", mysqlType);
        insertPut.put("pdkHash", mysqlPdkHash);
        insertPut.put("config", Map.of("host", "10.2.5.2", "password", "FreshPwd#05"));
        JsonNode insertResp = parseJson(httpPutJson("/api/Connections", toJson(insertPut), browserHeaders(browserTokenA)).body());
        assertEquals("ok", insertResp.path("code").asText(), insertResp.toString());
        Document insertedRaw = seed.findDocById(TmTestData.COLL_CONNECTIONS, freshId);
        assertNull(insertedRaw.get("config"));
        assertNotNull(insertedRaw.getString("encryptConfig"));

        // 4. 编辑已存在连接时恢复掩码 SSL 与 Mongo URI 后整文档加密落库
        Map<String, Object> editPut = new LinkedHashMap<>();
        editPut.put("id", connAId.toHexString());
        editPut.put("userId", adminA.user().getUserId());
        editPut.put("customId", adminA.tenantId());
        editPut.put("name", "PutEdited_" + shortTag());
        editPut.put("database_type", mongoType);
        editPut.put("pdkHash", mongoPdkHash);
        editPut.put("sslKey", "******");
        editPut.put("database_uri", "mongodb://putu:*********@10.2.5.1:27017/putdb");
        editPut.put("config", Map.of("uri", "mongodb://putu:******@10.2.5.1:27017/putdb", "extra", "v2"));
        String editPutBody = httpPutJson("/api/Connections", toJson(editPut), browserHeaders(browserTokenA)).body();
        assertEquals("ok", parseJson(editPutBody).path("code").asText(), editPutBody);
        assertNoSecretLeak(editPutBody, "PUT-SSL-KEY-05");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#32/TM-DEF-TBD-5A-18",
                "DataSourceController#put(L312) 与 DataSourceServiceImpl#replaceOrInsert(L857-864) 仅调用 maskSslSecrets 脱敏 SSL 凭据，未对 BaseRepository#replaceById 解密回读的 database_uri/config.uri/password 执行 hiddenMqPasswd 或 hidePassword 脱敏，导致浏览器 PUT 请求响应直接泄露库内恢复出的 MongoDB 明文密码",
                "检测到明文凭据泄露",
                () -> assertNoSecretLeak(editPutBody, "PutSecret05"));

        DataSourceConnectionDto afterEdit = dataSourceService.findById(connAId, adminA.user());
        assertAll("PUT 恢复掩码凭据并加密落库",
                () -> assertEquals(rawMongoUri, afterEdit.getDatabase_uri()),
                () -> assertEquals(rawMongoUri, afterEdit.getConfig().get("uri")),
                () -> assertEquals("v2", afterEdit.getConfig().get("extra")),
                () -> assertEquals("PUT-SSL-KEY-05", afterEdit.getSslKey())
        );
    }

    // ==================== TM-06.2-06 ====================

    @Test
    @DisplayName("TM-06.2-06 POST /api/Connections/update 点路径防擦除与 encryptConfig 并发乐观锁")
    void tm06_2_06_shouldBlockBrowserDottedMaskAndEnforceEncryptConfigOptimisticLock() {
        ObjectId connId = createMysqlViaBrowser("DotPath_" + shortTag(), "DotPwd#1", "DOT-SSL-KEY-1", "DOT-SSL-PASS-1");
        String where = urlEncode("{\"_id\":\"" + connId.toHexString() + "\"}");

        // 1. 浏览器会话提交点路径掩码 -> Datasource.SslCredentialRequired
        String badDotted = toJson(Map.of("$set", Map.of("config.tls.sslKey", "******")));
        JsonNode blocked = parseJson(httpPostJson("/api/Connections/update?where=" + where, badDotted,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.SslCredentialRequired", blocked.path("code").asText(), blocked.toString());

        // 2. ACCESS_CODE 会话提交混合容器（含掩码 sslKey + 新普通字段）：appendUnmaskedField 拆解跳过占位符、保留旧密
        String accessCodePayload = toJson(Map.of("$set", Map.of(
                "config", Map.of("host", "10.2.6.88", "sslKey", "******", "sslPass", "******"))));
        JsonNode acOk = parseJson(httpPostJson("/api/Connections/update?where=" + where, accessCodePayload,
                agentHeaders(adminA.accessToken())).body());
        assertEquals("ok", acOk.path("code").asText(), acOk.toString());
        assertEquals(1L, acOk.path("data").path("count").asLong());
        DataSourceConnectionDto afterAc = dataSourceService.findById(connId, adminA.user());
        assertAll("ACCESS_CODE 拆解跳过掩码且保留旧密",
                () -> assertEquals("10.2.6.88", afterAc.getConfig().get("host")),
                () -> assertEquals("DOT-SSL-KEY-1", afterAc.getConfig().get("sslKey")),
                () -> assertEquals("DOT-SSL-PASS-1", afterAc.getConfig().get("sslPass"))
        );

        // 3. DataSourceRepository#mergeConfigUpdate 并发乐观锁：读取旧 encryptConfig 后，在写入前被并发改密 -> 匹配数为 0 不覆盖新密
        var accessUser = copyWithAuthType(adminA.user(), AuthType.ACCESS_CODE.getValue());
        Query casQuery = Query.query(Criteria.where("_id").is(connId));
        Document dottedFields = new Document("config.host", "stale-host");
        assertTrue(dataSourceRepository.mergeConfigUpdate(casQuery, dottedFields, accessUser));

        // 模拟并发写入更新了新密文 encryptConfig
        String rotatedKey = "CONCURRENT-NEW-KEY";
        Map<String, Object> concurrentRotate = Map.of("id", connId.toHexString(), "name", afterAc.getName(), "database_type", mysqlType, "sslKey", rotatedKey);
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(concurrentRotate),
                browserHeaders(browserTokenA)).body()).path("code").asText());

        // 执行携带旧 encryptConfig 条件的更新：必须返回 matchedCount == 0 且不覆写并发新密
        var staleUpdate = org.springframework.data.mongodb.core.query.Update.fromDocument(new Document("$set", dottedFields));
        long staleModified = dataSourceRepository.update(casQuery, staleUpdate, accessUser).getModifiedCount();
        assertEquals(0L, staleModified, "并发改密后旧 encryptConfig 乐观锁必须命中 0 行");
        DataSourceConnectionDto finalDto = dataSourceService.findById(connId, adminA.user());
        assertEquals(rotatedKey, finalDto.getConfig().get("sslKey"), "并发新密绝不能被陈旧点路径更新覆盖");
        assertEquals("10.2.6.88", finalDto.getConfig().get("host"));
    }

    // ==================== TM-06.2-07 ====================

    @Test
    @DisplayName("TM-06.2-07 encryptConfig/decryptConfig 落库契约、batchEncryptConfig 迁移与密文篡改报错")
    void tm06_2_07_shouldEnforceEncryptedStorageMigrateLegacyPlainConfigAndFailOnTamperedCiphertext() {
        // 1. 正常保存：直查 Mongo 验证 config==null 且仅存 encryptConfig 密文
        String secret = "CipherContract#07";
        ObjectId connId = createMysqlViaBrowser("CipherDoc_" + shortTag(), secret, "KEY-07", "PASS-07");
        Document raw = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertNull(raw.get("config"));
        assertNotNull(raw.getString("encryptConfig"));
        assertNoSecretLeak(raw.getString("encryptConfig"), secret, "KEY-07", "PASS-07");

        // 2. 预置存量明文 config（无 encryptConfig），执行 batchEncryptConfig 后生成 encryptConfig 并 unset(config)
        ObjectId legacyId = new ObjectId();
        seed.seedRawBson(TmTestData.COLL_CONNECTIONS, new Document("_id", legacyId)
                .append("name", "LegacyPlain_" + shortTag())
                .append("database_type", mysqlType)
                .append("pdkHash", mysqlPdkHash)
                .append("config", new Document("host", "10.2.7.7").append("password", "LegacySecret#07"))
                .append("is_deleted", false)
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));

        dataSourceService.batchEncryptConfig();

        Document migrated = seed.findDocById(TmTestData.COLL_CONNECTIONS, legacyId);
        assertAll("batchEncryptConfig 迁移后生成密文并 unset config",
                () -> assertFalse(migrated.containsKey("config"), "迁移后 config 键必须被 unset"),
                () -> assertNotNull(migrated.getString("encryptConfig")),
                () -> assertNoSecretLeak(migrated.getString("encryptConfig"), "LegacySecret#07"),
                () -> assertEquals("LegacySecret#07", dataSourceService.findById(legacyId, adminA.user()).getConfig().get("password"))
        );

        // 3. 篡改 encryptConfig 密文 -> 读取抛异常绝不静默吞错
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", legacyId),
                new Document("$set", new Document("encryptConfig", "CORRUPTED-NOT-VALID-CIPHERTEXT!!!")));
        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> dataSourceService.findById(legacyId, adminA.user()));
        assertTrue(ex.getMessage().contains("Decrypt config failed"), "篡改密文读取必须显式报错: " + ex.getMessage());
    }

    // ==================== TM-06.2-08 ====================

    @Test
    @DisplayName("TM-06.2-08 mongodb+srv:// 与标准 URI 掩码/恢复、特殊字符编码与单字段编辑保真")
    void tm06_2_08_shouldMaskAndRestoreMongoSrvUriEncodeSpecialCharsAndPreserveUneditedParts() {
        String srvUri = "mongodb+srv://srvuser:SrvSecret2026@cluster0.example.com/analytics?retryWrites=true&w=majority";
        ObjectId srvId = createMongoViaBrowser("MongoSrv_" + shortTag(), srvUri);

        // 1. 浏览器读取：mongodb+srv:// 密码脱敏为 ******
        String srvGetBody = httpGet("/api/Connections/" + srvId.toHexString() + "?noSchema=true",
                browserHeaders(browserTokenA)).body();
        JsonNode srvGet = parseJson(srvGetBody);
        assertEquals("ok", srvGet.path("code").asText(), srvGetBody);
        assertTrue(srvGet.path("data").path("config").path("uri").asText().contains(":******@"), srvGetBody);
        assertNoSecretLeak(srvGetBody, "SrvSecret2026");

        // 2. 标准 Mongo URI 编辑单字段（改 host、传新特殊字符密码与用户名），保留未改 db 与 additionalString 并 URL 编码
        String stdUri = "mongodb://olduser:OldPass%231@10.2.8.1:27017/keepdb?authSource=admin&readPreference=primary";
        String stdName = "MongoStd_" + shortTag();
        ObjectId stdId = createMongoViaBrowser(stdName, stdUri);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", stdId), new Document("$set", new Document("database_uri", stdUri)));

        // 先仅改 host（不改密码），保留原加密/URL 编码密码与 additionalString
        Map<String, Object> hostEdit = new LinkedHashMap<>();
        hostEdit.put("id", stdId.toHexString());
        hostEdit.put("name", stdName);
        hostEdit.put("database_type", mongoType);
        hostEdit.put("database_uri", "mongodb://olduser:*********@10.2.8.1:27017/keepdb?authSource=admin&readPreference=primary");
        hostEdit.put("database_host", "10.2.8.2:27018");
        hostEdit.put("database_username", "olduser");
        hostEdit.put("database_name", "keepdb");
        hostEdit.put("additionalString", "authSource=admin&readPreference=primary");
        hostEdit.put("config", Map.of("uri", "mongodb://olduser:******@10.2.8.1:27017/keepdb?authSource=admin&readPreference=primary"));
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(hostEdit),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto afterHost = dataSourceService.findById(stdId, adminA.user());
        assertEquals("mongodb://olduser:OldPass%231@10.2.8.2:27018/keepdb?authSource=admin&readPreference=primary",
                afterHost.getDatabase_uri(), "仅改 host 时必须保留原 URL 编码密码与查询参数");

        // 再传含特殊字符的新用户名与新 plain_password -> UTF-8 URL 编码
        Map<String, Object> pwdEdit = new LinkedHashMap<>(hostEdit);
        pwdEdit.put("database_uri", "mongodb://olduser:*********@10.2.8.2:27018/keepdb?authSource=admin&readPreference=primary");
        pwdEdit.put("database_username", "u/new+1");
        pwdEdit.put("plain_password", "p@ss#&/2");
        pwdEdit.put("config", Map.of("uri", "mongodb://olduser:******@10.2.8.2:27018/keepdb?authSource=admin&readPreference=primary"));
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections", toJson(pwdEdit),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        DataSourceConnectionDto afterPwd = dataSourceService.findById(stdId, adminA.user());
        assertEquals("mongodb://u%2Fnew%2B1:p%40ss%23%26%2F2@10.2.8.2:27018/keepdb?authSource=admin&readPreference=primary",
                afterPwd.getDatabase_uri(), "新用户名与新密码必须做 UTF-8 URL 编码并保留其余组件");
    }

    // ==================== TM-06.2-09 ====================

    @Test
    @DisplayName("TM-06.2-09 POST /api/Connections/connectionOptions/update 写 datasourceInstanceId 加密落库与空 $set 缺陷")
    void tm06_2_09_shouldEncryptDatasourceInstanceIdAndExposeNullSetNpe() {
        ObjectId connId = createMysqlViaBrowser("ConnOpts_" + shortTag(), "OptPwd#09", "OPT-KEY", "OPT-PASS");
        String where = urlEncode("{\"_id\":\"" + connId.toHexString() + "\"}");

        // 1. 携带 options.datasourceInstanceInfo.id + capabilities/dbVersion -> 合并写入 config 并仅更新 encryptConfig
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("dbVersion", "8.0.36");
        options.put("capabilities", List.of(Map.of("id", "stream_read_function")));
        options.put("datasourceInstanceInfo", Map.of("id", "inst-06209", "tag", "primary"));
        String body = toJson(Map.of("$set", Map.of("options", options)));

        JsonNode okResp = parseJson(httpPostJson("/api/Connections/connectionOptions/update?where=" + where, body,
                agentHeaders(adminA.accessToken())).body());
        assertEquals("ok", okResp.path("code").asText(), okResp.toString());

        Document rawAfter = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        DataSourceConnectionDto dtoAfter = dataSourceService.findById(connId, adminA.user());
        assertAll("connectionOptions/update 加密落库且同步元信息",
                () -> assertNull(rawAfter.get("config"), "更新后库内不得留明文 config"),
                () -> assertNotNull(rawAfter.getString("encryptConfig")),
                () -> assertEquals("inst-06209", dtoAfter.getConfig().get("datasourceInstanceId")),
                () -> assertEquals("OptPwd#09", dtoAfter.getConfig().get("password"), "原有密码必须保留"),
                () -> assertEquals("8.0.36", dtoAfter.getDb_version()),
                () -> assertTrue(dtoAfter.getCapabilities().stream().anyMatch(c -> "stream_read_function".equals(c.getId())))
        );

        // 2. 携带 timeZone 字段在 JDK 17 + Spring Data Mongo 持久化时暴露 ZoneInfo PersistentEntity 缺陷
        String tzBody = toJson(Map.of("$set", Map.of("options", Map.of("timeZone", "+08:00"))));
        JsonNode tzResp = parseJson(httpPostJson("/api/Connections/connectionOptions/update?where=" + where, tzBody,
                agentHeaders(adminA.accessToken())).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#32/TM-DEF-TBD-5A-10",
                "DataSourceServiceImpl#updateConnectionOptions(L2895) 直接将 java.util.TimeZone(sun.util.calendar.ZoneInfo) 写入 Mongo Update，JDK 17 下 Spring Data Mongo 抛出 Cannot create PersistentEntity for 'sun.util.calendar.ZoneInfo'",
                "ZoneInfo",
                () -> assertEquals("ok", tzResp.path("code").asText(), "同步 timeZone 应成功落库: " + tzResp));

        // 3. 传入无 $set 键的 $unset 请求体 -> DataSourceController.java:709-711 set.get("options") NPE 缺陷
        String unsetOnlyBody = toJson(Map.of("$unset", Map.of("errorMsg", "")));
        JsonNode unsetResp = parseJson(httpPostJson("/api/Connections/connectionOptions/update?where=" + where, unsetOnlyBody,
                agentHeaders(adminA.accessToken())).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#32/TM-DEF-TBD-5A-11",
                "DataSourceController#updateConnectionOptions(L709-711) 对含 $unset 但无 $set 的请求体直接执行 set.get(\"options\") 未判空，抛出 NullPointerException",
                "SystemError",
                () -> assertEquals("ok", unsetResp.path("code").asText(), "无 $set 键时不应抛 NPE: " + unsetResp));
    }

    // ==================== TM-06.2-10 ====================

    @Test
    @DisplayName("TM-06.2-10 PUT /{id} 与 POST /{id}/replace 的 plain_password 加密清理及回显响应掩码")
    void tm06_2_10_shouldEncodePlainPasswordClearPlaintextAndMaskResponseOnReplaceEndpoints() {
        String name1 = "ReplacePut_" + shortTag();
        ObjectId id1 = createMysqlViaBrowser(name1, "Old1", "KEY-1", "PASS-1");
        Map<String, Object> putBody = new LinkedHashMap<>();
        putBody.put("id", id1.toHexString());
        putBody.put("userId", adminA.user().getUserId());
        putBody.put("customId", adminA.tenantId());
        putBody.put("name", name1);
        putBody.put("database_type", mysqlType);
        putBody.put("pdkType", "pdk");
        putBody.put("pdkHash", mysqlPdkHash);
        putBody.put("database_username", "admin_u1");
        putBody.put("plain_password", "PlainSecretPut#10");
        putBody.put("sslKey", "PUT-BY-ID-KEY");
        putBody.put("config", Map.of("host", "10.2.10.1", "password", "CfgSecretPut#10", "sslKey", "PUT-BY-ID-KEY"));

        String putRespRaw = httpPutJson("/api/Connections/" + id1.toHexString(), toJson(putBody),
                browserHeaders(browserTokenA)).body();
        JsonNode putResp = parseJson(putRespRaw);
        assertEquals("ok", putResp.path("code").asText(), putRespRaw);
        assertEquals("******", putResp.path("data").path("sslKey").asText());
        assertNoSecretLeak(putRespRaw, "PUT-BY-ID-KEY", "PlainSecretPut#10");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#32/TM-DEF-TBD-5A-18",
                "DataSourceController#replaceById(L401) 经 BaseRepository#replaceById 解密回读 config 后仅做 maskSslSecrets 未做 hiddenMqPasswd，导致 PUT /{id} 响应明文泄露 config.password",
                "检测到明文凭据泄露",
                () -> assertNoSecretLeak(putRespRaw, "CfgSecretPut#10"));

        Document raw1 = seed.findDocById(TmTestData.COLL_CONNECTIONS, id1);
        assertAll("PUT /{id} 加密 plain_password 并置空且加密 config 落库",
                () -> assertEquals("", raw1.getString("plain_password")),
                () -> assertEquals(AES256Util.Aes256Encode("PlainSecretPut#10"), raw1.getString("database_password")),
                () -> assertNull(raw1.get("config")),
                () -> assertNotNull(raw1.getString("encryptConfig"))
        );

        // POST /{id}/replace 同理
        String name2 = "ReplacePost_" + shortTag();
        ObjectId id2 = createMysqlViaBrowser(name2, "Old2", "KEY-2", "PASS-2");
        Map<String, Object> postReplaceBody = new LinkedHashMap<>(putBody);
        postReplaceBody.put("id", id2.toHexString());
        postReplaceBody.put("name", name2);
        postReplaceBody.put("plain_password", "PlainSecretPost#10");
        postReplaceBody.put("sslKey", "POST-REPLACE-KEY");
        postReplaceBody.put("config", Map.of("host", "10.2.10.2", "password", "CfgSecretPost#10", "sslKey", "POST-REPLACE-KEY"));

        String postRepRaw = httpPostJson("/api/Connections/" + id2.toHexString() + "/replace", toJson(postReplaceBody),
                browserHeaders(browserTokenA)).body();
        assertEquals("ok", parseJson(postRepRaw).path("code").asText(), postRepRaw);
        assertEquals("******", parseJson(postRepRaw).path("data").path("sslKey").asText());
        assertNoSecretLeak(postRepRaw, "POST-REPLACE-KEY", "PlainSecretPost#10");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#32/TM-DEF-TBD-5A-18",
                "DataSourceController#replaceById2(L419) 经 BaseRepository#replaceById 解密回读 config 后仅做 maskSslSecrets 未做 hiddenMqPasswd，导致 POST /{id}/replace 响应明文泄露 config.password",
                "检测到明文凭据泄露",
                () -> assertNoSecretLeak(postRepRaw, "CfgSecretPost#10"));

        Document raw2 = seed.findDocById(TmTestData.COLL_CONNECTIONS, id2);
        assertAll("POST /{id}/replace 加密 plain_password 并置空且加密 config 落库",
                () -> assertEquals("", raw2.getString("plain_password")),
                () -> assertEquals(AES256Util.Aes256Encode("PlainSecretPost#10"), raw2.getString("database_password")),
                () -> assertNull(raw2.get("config")),
                () -> assertNotNull(raw2.getString("encryptConfig"))
        );
    }

    // ==================== 辅助方法 ====================

    private ObjectId createMysqlViaBrowser(String name, String password, String sslKey, String sslPass) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mysqlType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mysqlPdkHash);
        body.put("connection_type", "source_target");
        body.put("sslKey", sslKey);
        body.put("sslPass", sslPass);
        body.put("config", new LinkedHashMap<>(Map.of(
                "host", "10.1.0.1", "port", 3306, "database", "app", "user", "root",
                "password", password, "sslKey", sslKey, "sslPass", sslPass)));
        JsonNode resp = parseJson(httpPostJson("/api/Connections", toJson(body), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建 MySQL 连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }

    private ObjectId createMongoViaBrowser(String name, String uri) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mongoType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mongoPdkHash);
        body.put("connection_type", "source_target");
        body.put("database_uri", uri);
        body.put("config", new LinkedHashMap<>(Map.of("uri", uri)));
        JsonNode resp = parseJson(httpPostJson("/api/Connections", toJson(body), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建 Mongo 连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }

    private static void assertNoSecretLeak(String text, String... secrets) {
        ItAssertions.assertNoSecretLeaked(text, secrets);
    }
}
