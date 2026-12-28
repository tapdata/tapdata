package com.tapdata.tm.ds;

import com.fasterxml.jackson.databind.JsonNode;
import com.mongodb.client.model.IndexOptions;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.CreateTypeEnum;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ds.DataSourceItFixture.COLL_DATA_FLOWS;
import static com.tapdata.tm.ds.DataSourceItFixture.COLL_JOBS;
import static com.tapdata.tm.ds.DataSourceItFixture.COLL_METADATA_DEFINITION;
import static com.tapdata.tm.ds.DataSourceItFixture.COLL_MODULES;
import static com.tapdata.tm.ds.DataSourceItFixture.browserHeaders;
import static com.tapdata.tm.ds.DataSourceItFixture.parseJson;
import static com.tapdata.tm.ds.DataSourceItFixture.seedAgentGroup;
import static com.tapdata.tm.ds.DataSourceItFixture.seedBrowserToken;
import static com.tapdata.tm.ds.DataSourceItFixture.seedDatabaseMeta;
import static com.tapdata.tm.ds.DataSourceItFixture.seedPdkDefinition;
import static com.tapdata.tm.ds.DataSourceItFixture.seedTableMeta;
import static com.tapdata.tm.ds.DataSourceItFixture.shortTag;
import static com.tapdata.tm.ds.DataSourceItFixture.toJson;
import static com.tapdata.tm.ds.DataSourceItFixture.urlEncode;
import static com.tapdata.tm.ds.DataSourceItFixture.zhBrowserHeaders;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-06.1（tapdata/tapdata-baseit#31，PR 必跑，16 条原子用例）：
 * 数据源 CRUD、默认目录归属、多维创建/编辑校验、列表/聚合/反查端点、复制与引用禁删保护。
 */
@Tag("tm-l1")
@DisplayName("TM-06.1 数据源 CRUD、默认目录、引用禁删保护与多维创建校验（L1 真 Mongo）")
class DataSourceCrudAndValidationMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    private MultiTenantAuthFixture.Identity adminA;
    private MultiTenantAuthFixture.Identity adminB;
    private String browserTokenA;
    private String browserTokenB;
    private String mysqlType;
    private String mysqlPdkId;
    private String mysqlPdkHash;
    private String mysqlRealName;
    private String mongoType;
    private String mongoPdkHash;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        String tag = shortTag();
        adminA = auth.admin("tm061a-" + tag);
        adminB = auth.admin("tm061b-" + tag);
        browserTokenA = seedBrowserToken(seed, adminA.user());
        browserTokenB = seedBrowserToken(seed, adminB.user());

        mysqlType = "ItMysql_" + tag;
        mysqlPdkId = "it-mysql-pdk-" + tag;
        mysqlPdkHash = "pdk-mysql-" + tag;
        mysqlRealName = "MySQL Display " + tag;
        seedPdkDefinition(seed, mysqlPdkId, mysqlPdkHash, mysqlType, mysqlRealName, null, null, adminA.user());

        mongoType = "mongodb";
        mongoPdkHash = "pdk-mongo-" + tag;
        seedPdkDefinition(seed, "it-mongo-pdk-" + tag, mongoPdkHash, mongoType, "MongoDB Display " + tag,
                DataSourceItFixture.defaultMongoProperties(), null, adminA.user());
    }

    @AfterEach
    void tearDownSideEffects() {
        DataSourceItFixture.cleanupUserSideEffects(mongoTemplate, adminA, adminB);
    }

    // ==================== TM-04-01 ====================

    @Test
    @DisplayName("TM-04-01 数据源 CRUD、默认目录归属与重名/非法 Mongo URI/禁重复源/离线 Agent 校验")
    void tm04_01_shouldValidateCrudDefaultDirectoryRepeatNameMongoUriDuplicateSourceAndOfflineAgent() {
        String connName = "AlphaCrud_" + shortTag();
        Map<String, Object> createBody = mysqlCreatePayload(connName, "10.0.1.10", 3306, "app_db");
        JsonNode created = parseJson(httpPostJson("/api/Connections", toJson(createBody), browserHeaders(browserTokenA)).body());
        assertEquals("ok", created.path("code").asText(), created.toString());
        String connId = created.path("data").path("id").asText();
        assertTrue(ObjectId.isValid(connId));

        // 1. 默认目录归属落库验证
        Document dirEntry = mongoTemplate.getCollection(COLL_METADATA_DEFINITION)
                .find(new Document("item_type", "default").append("linkId", connId)).first();
        assertNotNull(dirEntry, "新建连接必须自动登记到默认数据目录 MetadataDefinition");
        assertTrue(dirEntry.getString("value").contains(connName));

        // 2. GET 回读成功
        JsonNode fetched = parseJson(httpGet("/api/Connections/" + connId + "?noSchema=true", browserHeaders(browserTokenA)).body());
        assertEquals("ok", fetched.path("code").asText());
        assertEquals(connName, fetched.path("data").path("name").asText());

        // 3. 重名 -> Datasource.RepeatName
        JsonNode repeatResp = parseJson(httpPostJson("/api/Connections", toJson(createBody), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.RepeatName", repeatResp.path("code").asText(), repeatResp.toString());

        // 4. 非法 Mongo URI -> Datasource.IllegalUserNameOrPasswd
        Map<String, Object> badMongo = mongoCreatePayload("BadMongo_" + shortTag(), "mongodb://user:p@ss:bad@127.0.0.1:27017/testdb");
        JsonNode badUriResp = parseJson(httpPostJson("/api/Connections", toJson(badMongo), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.IllegalUserNameOrPasswd", badUriResp.path("code").asText(), badUriResp.toString());

        // 5. 禁重复源（Mongo 同 URI） -> Datasource.DuplicateSource
        seed.upsertSetting("Connections", "creatDuplicateSource", "false");
        String dupUri = "mongodb://u1:secret1@10.0.1.20:27017/dupdb";
        Map<String, Object> mongo1 = mongoCreatePayload("MongoDup1_" + shortTag(), dupUri);
        mongo1.put("database_uri", dupUri);
        JsonNode m1Resp = parseJson(httpPostJson("/api/Connections", toJson(mongo1), browserHeaders(browserTokenA)).body());
        assertEquals("ok", m1Resp.path("code").asText(), m1Resp.toString());

        Map<String, Object> mongo2 = mongoCreatePayload("MongoDup2_" + shortTag(), dupUri);
        mongo2.put("database_uri", dupUri);
        JsonNode m2Resp = parseJson(httpPostJson("/api/Connections", toJson(mongo2), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.DuplicateSource", m2Resp.path("code").asText(), m2Resp.toString());

        // 6. 离线手动 Agent -> Datasource.AgentNotFound
        String offlineAgentId = "offline-agent-" + shortTag();
        seed.seedOfflineWorker(offlineAgentId, adminA.user(), System.currentTimeMillis() - 600_000L);
        Map<String, Object> patchOffline = new LinkedHashMap<>();
        patchOffline.put("id", connId);
        patchOffline.put("name", connName);
        patchOffline.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        patchOffline.put("accessNodeProcessId", offlineAgentId);
        patchOffline.put("accessNodeProcessIdList", List.of(offlineAgentId));
        JsonNode offlineResp = parseJson(httpPatchJson("/api/Connections", toJson(patchOffline), browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.AgentNotFound", offlineResp.path("code").asText(), offlineResp.toString());
    }

    // ==================== TM-04-02 ====================

    @Test
    @DisplayName("TM-04-02 数据源复制重置 status=invalid、清零 loadCount 与重名后缀递增")
    void tm04_02_shouldResetStatusAndLoadCountAndIncrementCopySuffix() {
        ensureUniqueNameCreateUserIndex();
        String baseName = "CopyBase_" + shortTag();
        ObjectId srcId = createConnectionViaApi(baseName);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", srcId),
                new Document("$set", new Document("status", DataSourceEntity.STATUS_READY)
                        .append("loadCount", 42)
                        .append("loadFieldsStatus", "finished")));

        JsonNode copy1 = parseJson(httpPostJson("/api/Connections/" + srcId.toHexString() + "/copy", "{}",
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", copy1.path("code").asText(), copy1.toString());
        String copy1Id = copy1.path("data").path("id").asText();
        assertAll("第一次复制重置状态并加后缀",
                () -> assertNotEquals(srcId.toHexString(), copy1Id),
                () -> assertEquals(baseName + " - Copy", copy1.path("data").path("name").asText()),
                () -> assertEquals(DataSourceEntity.STATUS_INVALID, copy1.path("data").path("status").asText()),
                () -> assertEquals(0, copy1.path("data").path("loadCount").asInt()),
                () -> assertEquals("", copy1.path("data").path("loadFieldsStatus").asText())
        );

        JsonNode copy2 = parseJson(httpPostJson("/api/Connections/" + srcId.toHexString() + "/copy", "{}",
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", copy2.path("code").asText(), copy2.toString());
        assertEquals(baseName + " - Copy - Copy", copy2.path("data").path("name").asText(),
                "存在同名副本时必须自动递增 ' - Copy' 后缀");
    }

    // ==================== TM-04-07 ====================

    @Test
    @DisplayName("TM-04-07 DatabaseTypes 规范显示名 realName 与空 Schema/target-only 保存边界")
    void tm04_07_shouldReturnRealNameAndSupportEmptySchemaAndTargetOnlyConnections() {
        // 1. /api/DatabaseTypes/getDatabases 与 /pdkHash/{pdkHash} 统一返 realName
        String filter = urlEncode("{\"where\":{\"tag\":\"All\",\"type\":\"" + mysqlType + "\"}}");
        JsonNode listV2 = parseJson(httpGet("/api/DatabaseTypes/getDatabases?filter=" + filter, browserHeaders(browserTokenA)).body());
        assertEquals("ok", listV2.path("code").asText(), listV2.toString());
        assertTrue(listV2.path("data").isArray() && listV2.path("data").size() >= 1);
        assertEquals(mysqlRealName, listV2.path("data").get(0).path("name").asText());

        JsonNode detail = parseJson(httpGet("/api/DatabaseTypes/pdkHash/" + mysqlPdkHash, browserHeaders(browserTokenA)).body());
        assertEquals("ok", detail.path("code").asText(), detail.toString());
        assertEquals(mysqlRealName, detail.path("data").path("name").asText());

        // 2. 空 Schema 连接通过 /update 置 ready
        ObjectId emptySchemaConnId = createConnectionViaApi("EmptySchema_" + shortTag());
        String where = urlEncode("{\"_id\":\"" + emptySchemaConnId.toHexString() + "\"}");
        String updateBody = toJson(Map.of("$set", Map.of(
                "status", DataSourceEntity.STATUS_READY,
                "loadFieldsStatus", "finished",
                "schema.tables", List.of())));
        JsonNode updResp = parseJson(httpPostJson("/api/Connections/update?where=" + where, updateBody,
                DataSourceItFixture.agentHeaders(adminA.accessToken())).body());
        assertEquals("ok", updResp.path("code").asText(), updResp.toString());
        assertEquals(1L, updResp.path("data").path("count").asLong());
        Document afterEmpty = seed.findDocById(TmTestData.COLL_CONNECTIONS, emptySchemaConnId);
        assertEquals(DataSourceEntity.STATUS_READY, afterEmpty.getString("status"));

        // 3. target-only 连接无源表可保存并回读
        Map<String, Object> targetPayload = mysqlCreatePayload("TargetOnly_" + shortTag(), "10.0.1.99", 3306, "sink_db");
        targetPayload.put("connection_type", "target");
        JsonNode targetResp = parseJson(httpPostJson("/api/Connections", toJson(targetPayload), browserHeaders(browserTokenA)).body());
        assertEquals("ok", targetResp.path("code").asText(), targetResp.toString());
        String targetId = targetResp.path("data").path("id").asText();
        JsonNode readTarget = parseJson(httpGet("/api/Connections/" + targetId + "?noSchema=false", browserHeaders(browserTokenA)).body());
        assertEquals("ok", readTarget.path("code").asText());
        assertEquals("target", readTarget.path("data").path("connection_type").asText());
    }

    // ==================== TM-04-08 ====================

    @Test
    @DisplayName("TM-04-08 数据源引用保护（内置/任务/挖掘/API 禁删）与无引用级联清理心跳和模型")
    void tm04_08_shouldProtectReferencedConnectionsAndCascadeDeleteHeartbeatAndModels() {
        // 1. 内置源 -> Datasource.IsInit（messages_zh_CN.properties 定义该错误码）
        ObjectId initConnId = createConnectionViaApi("InitSrc_" + shortTag());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", initConnId), new Document("$set", new Document("isInit", true)));
        JsonNode initDel = parseJson(httpRequest("DELETE", "/api/Connections/" + initConnId.toHexString(), null,
                zhBrowserHeaders(browserTokenA)).body());
        assertEquals("Datasource.IsInit", initDel.path("code").asText(), initDel.toString());

        // 2. 被普通任务引用 -> Datasource.LinkJobs
        ObjectId taskConnId = createConnectionViaApi("TaskRef_" + shortTag());
        ObjectId peerConnId = createConnectionViaApi("PeerRef_" + shortTag());
        seed.seedMigrateTask("ref-mig-" + shortTag(), TaskDto.STATUS_EDIT, taskConnId, peerConnId, List.of("t1"), adminA.user());
        JsonNode taskDel = parseJson(httpRequest("DELETE", "/api/Connections/" + taskConnId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.LinkJobs", taskDel.path("code").asText(), taskDel.toString());

        // 3. 被日志挖掘任务（dag.nodes.connectionIds）引用 -> Datasource.LinkJobs
        ObjectId digConnId = createConnectionViaApi("DigRef_" + shortTag());
        seedLogCollectorTask("dig-task-" + shortTag(), TaskDto.STATUS_EDIT, digConnId);
        JsonNode digDel = parseJson(httpRequest("DELETE", "/api/Connections/" + digConnId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.LinkJobs", digDel.path("code").asText(), digDel.toString());

        // 4. 被 API 模块引用 -> Datasource.LinkModules
        ObjectId apiConnId = createConnectionViaApi("ApiRef_" + shortTag());
        seed.seedRawBson(COLL_MODULES, new Document()
                .append("name", "api-mod-" + shortTag())
                .append("connection", apiConnId)
                .append("datasource", apiConnId.toHexString())
                .append("status", "active")
                .append("is_deleted", false)
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));
        JsonNode apiDel = parseJson(httpRequest("DELETE", "/api/Connections/" + apiConnId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.LinkModules", apiDel.path("code").asText(), apiDel.toString());

        // 5. 无引用删除：清心跳、软删 database/table 模型、移除默认目录
        String cleanName = "CleanDel_" + shortTag();
        ObjectId cleanConnId = createConnectionViaApi(cleanName);
        ObjectId hbId = seedHeartbeatTask("hb-" + shortTag(), cleanConnId);
        ObjectId dbMetaId = seedDatabaseMeta(seed, cleanConnId, cleanName, mysqlType, mysqlPdkHash, "v1", adminA.user());
        ObjectId tblMetaId = seedTableMeta(seed, cleanConnId, dbMetaId, "orders", "v1", 100L, false, adminA.user());

        JsonNode delOk = parseJson(httpRequest("DELETE", "/api/Connections/" + cleanConnId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", delOk.path("code").asText(), delOk.toString());

        Document deletedConn = seed.findDocById(TmTestData.COLL_CONNECTIONS, cleanConnId);
        Document hbAfter = seed.findTaskDoc(hbId);
        Document dbMetaAfter = seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, dbMetaId);
        Document tblMetaAfter = seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, tblMetaId);
        long dirRemaining = mongoTemplate.getCollection(COLL_METADATA_DEFINITION)
                .countDocuments(new Document("item_type", "default").append("linkId", cleanConnId.toHexString()));

        assertAll("无引用删除级联清理",
                () -> assertNull(deletedConn, "连接记录应物理删除"),
                () -> assertTrue(hbAfter == null || Boolean.TRUE.equals(hbAfter.getBoolean("is_deleted")),
                        "心跳任务应被联动删除: " + hbAfter),
                () -> assertEquals(Boolean.TRUE, dbMetaAfter.getBoolean("is_deleted"), "database 模型应软删"),
                () -> assertEquals(Boolean.TRUE, tblMetaAfter.getBoolean("is_deleted"), "table 模型应软删"),
                () -> assertEquals(0L, dirRemaining, "默认数据目录链接应被清除")
        );
    }

    // ==================== TM-06.1-01 ====================

    @Test
    @DisplayName("TM-06.1-01 指定 ID 建连防覆写、addConnection 自动补 pdkHash 与缺失连接器定义拦截")
    void tm06_1_01_shouldInsertWithSpecifiedIdAutoFillPdkHashAndRejectMissingDefinition() {
        // 1. POST /api/Connections?id= 按指定 ObjectId 插入、入默认目录、脱敏返回，重复 _id 不覆写
        ObjectId fixedId = new ObjectId();
        String fixedName = "FixedId_" + shortTag();
        Map<String, Object> body = mysqlCreatePayload(fixedName, "10.0.2.1", 3306, "fixed_db");
        body.put("sslKey", "RAW-FIXED-SSL-KEY");
        JsonNode r1 = parseJson(httpPostJson("/api/Connections?id=" + fixedId.toHexString(), toJson(body),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", r1.path("code").asText(), r1.toString());
        assertEquals(fixedId.toHexString(), r1.path("data").path("id").asText());
        assertEquals("******", r1.path("data").path("sslKey").asText(), "addWithSpecifiedId 响应必须脱敏 sslKey");
        assertNotNull(mongoTemplate.getCollection(COLL_METADATA_DEFINITION)
                .find(new Document("item_type", "default").append("linkId", fixedId.toHexString())).first());

        // 同 _id 再次请求（换名绕过重名校验）→ insert 重复键拒绝且原记录未被覆写
        Map<String, Object> dupBody = mysqlCreatePayload("FixedIdDup_" + shortTag(), "10.0.2.2", 3306, "other_db");
        JsonNode rDup = parseJson(httpPostJson("/api/Connections?id=" + fixedId.toHexString(), toJson(dupBody),
                browserHeaders(browserTokenA)).body());
        assertNotEquals("ok", rDup.path("code").asText(), "重复指定 _id 不得覆写成功: " + rDup);
        assertEquals(fixedName, seed.findDocById(TmTestData.COLL_CONNECTIONS, fixedId).getString("name"));

        // 2. POST /api/Connections/addConnection 自动补 pdkType=pdk 与 pdkHash
        Map<String, Object> addConnBody = new LinkedHashMap<>();
        addConnBody.put("name", "AutoPdk_" + shortTag());
        addConnBody.put("database_type", mysqlType);
        addConnBody.put("connection_type", "source_target");
        addConnBody.put("config", Map.of("host", "10.0.2.3", "port", 3306));
        JsonNode addConnResp = parseJson(httpPostJson("/api/Connections/addConnection", toJson(addConnBody),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", addConnResp.path("code").asText(), addConnResp.toString());
        ObjectId autoId = new ObjectId(addConnResp.path("data").asText());
        Document autoDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, autoId);
        assertAll("addConnection 自动补全 pdkType/pdkHash",
                () -> assertEquals("pdk", autoDoc.getString("pdkType")),
                () -> assertEquals(mysqlPdkHash, autoDoc.getString("pdkHash"))
        );

        // 3. 未知 pdkHash 在 beforeSave 抛 Data source definition not found
        Map<String, Object> unknownDef = mysqlCreatePayload("UnknownPdk_" + shortTag(), "10.0.2.4", 3306, "db");
        unknownDef.put("pdkHash", "non-existent-hash-" + shortTag());
        JsonNode unknownResp = parseJson(httpPostJson("/api/Connections", toJson(unknownDef),
                browserHeaders(browserTokenA)).body());
        assertNotEquals("ok", unknownResp.path("code").asText(), unknownResp.toString());
        assertTrue(unknownResp.toString().contains("Data source definition not found"), unknownResp.toString());
    }

    // ==================== TM-06.1-02 ====================

    @Test
    @DisplayName("TM-06.1-02 连接名正则规则校验（首字符须为中文或英文字母）在 add/update 一致拦截")
    void tm06_1_02_shouldEnforceConnectionNameRegexOnAddAndUpdate() {
        List<String> invalidNames = List.of("1startsDigit_" + shortTag(), "_startsUnder_" + shortTag(), "@startsSym_" + shortTag());
        for (String bad : invalidNames) {
            JsonNode addResp = parseJson(httpPostJson("/api/Connections",
                    toJson(mysqlCreatePayload(bad, "10.0.3.1", 3306, "db")), browserHeaders(browserTokenA)).body());
            assertEquals("Datasource.IllegalName", addResp.path("code").asText(), "add 应拦截非法名 " + bad + ": " + addResp);
            assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).countDocuments(new Document("name", bad)),
                    "被拦截非法名绝不能产生脏数据");
        }

        // 中文与字母开头含空格/符号均放行
        String cnName = "中文连接 01-#_" + shortTag();
        String enName = "Alpha 连接 02-#_" + shortTag();
        ObjectId cnId = createConnectionViaApi(cnName);
        ObjectId enId = createConnectionViaApi(enName);
        assertNotNull(seed.findDocById(TmTestData.COLL_CONNECTIONS, cnId));
        assertNotNull(seed.findDocById(TmTestData.COLL_CONNECTIONS, enId));

        // update 阶段同样拦截非法名且保持原名不变
        for (String bad : invalidNames) {
            Map<String, Object> upd = new LinkedHashMap<>();
            upd.put("id", cnId.toHexString());
            upd.put("name", bad);
            JsonNode updResp = parseJson(httpPatchJson("/api/Connections", toJson(upd), browserHeaders(browserTokenA)).body());
            assertEquals("Datasource.IllegalName", updResp.path("code").asText(), "update 应拦截非法名 " + bad + ": " + updResp);
            assertEquals(cnName, seed.findDocById(TmTestData.COLL_CONNECTIONS, cnId).getString("name"));
        }
    }

    // ==================== TM-06.1-03 ====================

    @Test
    @DisplayName("TM-06.1-03 手动与 Agent 组策略创建/编辑参数校验（accessNodeProcessId 与 priorityProcessId 边界）")
    void tm06_1_03_shouldValidateManualAndGroupAgentSettingsOnEdit() {
        String baseName = "AgentPolicy_" + shortTag();
        ObjectId connId = createConnectionViaApi(baseName);
        String onlineAgent1 = "ag-online-1-" + shortTag();
        String onlineAgent2 = "ag-online-2-" + shortTag();
        seed.seedOnlineWorker(onlineAgent1, adminA.user());
        seed.seedOnlineWorker(onlineAgent2, adminA.user());
        String groupId = "grp-" + shortTag();
        seedAgentGroup(seed, groupId, "Group-" + shortTag(), List.of(onlineAgent1), adminA.user());

        // 1. 不支持的 accessNodeType -> IllegalArgument
        JsonNode unsupported = patchAgentPolicy(connId, baseName, "UNSUPPORTED_TYPE", null, null, null);
        assertEquals("IllegalArgument", unsupported.path("code").asText(), unsupported.toString());

        // 2. MANUALLY_SPECIFIED_BY_THE_USER 缺 accessNodeProcessId/List -> IllegalArgument
        JsonNode missingList = patchAgentPolicy(connId, baseName,
                AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), null, List.of(), null);
        assertEquals("IllegalArgument", missingList.path("code").asText(), missingList.toString());

        // 3. MANUALLY_SPECIFIED_BY_THE_USER 误传 priorityProcessId -> IllegalArgument
        JsonNode manualWithPriority = patchAgentPolicy(connId, baseName,
                AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), onlineAgent1, List.of(onlineAgent1), onlineAgent1);
        assertEquals("IllegalArgument", manualWithPriority.path("code").asText(), manualWithPriority.toString());

        // 4. GROUP_MANUALLY 下 priorityProcessId 不在组内成员列表 -> IllegalArgument
        JsonNode badGroupPriority = patchAgentPolicy(connId, baseName,
                AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name(), groupId, null, onlineAgent2);
        assertEquals("IllegalArgument", badGroupPriority.path("code").asText(), badGroupPriority.toString());

        // 5. 合法手动指定成功，再切回 AUTOMATIC_PLATFORM_ALLOCATION 自动清空 accessNodeProcessId 与 List
        JsonNode manualOk = patchAgentPolicy(connId, baseName,
                AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), onlineAgent1, List.of(onlineAgent1), null);
        assertEquals("ok", manualOk.path("code").asText(), manualOk.toString());
        assertEquals(onlineAgent1, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("accessNodeProcessId"));

        JsonNode autoOk = patchAgentPolicy(connId, baseName,
                AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), onlineAgent1, List.of(onlineAgent1), null);
        assertEquals("ok", autoOk.path("code").asText(), autoOk.toString());
        Document afterAuto = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertAll("切回平台自动分配清空手动节点字段",
                () -> assertEquals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), afterAuto.getString("accessNodeType")),
                () -> assertNull(afterAuto.get("accessNodeProcessId")),
                () -> assertEquals(List.of(), afterAuto.getList("accessNodeProcessIdList", String.class))
        );
    }

    // ==================== TM-06.1-04 ====================

    @Test
    @DisplayName("TM-06.1-04 禁重复源校验 checkConn 在 PDK 与非 Mongo 分支的误判缺陷回归")
    void tm06_1_04_shouldExposeCheckConnDuplicateSourceFalsePositiveInPdkAndLegacyBranches() {
        seed.upsertSetting("Connections", "creatDuplicateSource", "false");

        // 1. 先创建一条 MySQL PDK 连接 A（host=10.0.4.1, db=db_a）
        JsonNode firstPdk = parseJson(httpPostJson("/api/Connections",
                toJson(mysqlCreatePayload("PdkOne_" + shortTag(), "10.0.4.1", 3306, "db_a")),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", firstPdk.path("code").asText(), "首条 PDK 连接应创建成功: " + firstPdk);

        // 2. 创建完全不同 host/port/database 的第二条 PDK 连接 B，以及不同类型/主机的非 Mongo/非 PDK legacy 连接
        // 预期均允许创建；实测 checkConn 在 PDK 分支空条件 findOne({}) 且 legacy 分支误将 .is 写为 .ne，两条均误抛 Datasource.DuplicateSource
        JsonNode secondPdk = parseJson(httpPostJson("/api/Connections",
                toJson(mysqlCreatePayload("PdkTwo_" + shortTag(), "10.0.4.2", 3307, "db_b")),
                browserHeaders(browserTokenA)).body());

        String legacyType = "ItLegacyDb_" + shortTag();
        String legacyHash = "pdk-legacy-" + shortTag();
        seedPdkDefinition(seed, "it-legacy-" + shortTag(), legacyHash, legacyType, "Legacy " + shortTag(), null, null, adminA.user());
        Map<String, Object> legacyPayload = new LinkedHashMap<>();
        legacyPayload.put("name", "LegacyDiff_" + shortTag());
        legacyPayload.put("database_type", legacyType);
        legacyPayload.put("pdkType", "legacy");
        legacyPayload.put("pdkHash", legacyHash);
        legacyPayload.put("database_host", "10.0.4.99");
        legacyPayload.put("database_port", 5432);
        legacyPayload.put("database_name", "legacy_db");
        legacyPayload.put("database_username", "legacy_u");
        legacyPayload.put("connection_type", "source_target");
        legacyPayload.put("config", Map.of("host", "10.0.4.99", "port", 5432));
        JsonNode legacyDiff = parseJson(httpPostJson("/api/Connections", toJson(legacyPayload),
                browserHeaders(browserTokenA)).body());

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-01",
                "DataSourceServiceImpl#checkConn(L1990-2007) 在 PDK 分支未拼任何条件直接 findOne({})，且非 Mongo 分支误将 .is 写为 .ne，导致 CONNECTIONS_CREAT_DUPLICATE_SOURCE=false 时任意第二条连接均误抛 Datasource.DuplicateSource",
                "Datasource.DuplicateSource",
                () -> assertAll("禁重复源开关下不同配置的 PDK 与 legacy 非 Mongo 连接均应允许创建",
                        () -> assertEquals("ok", secondPdk.path("code").asText(),
                                "不同 host/port/database 的 PDK 连接不应被误判为重复源: " + secondPdk),
                        () -> assertEquals("ok", legacyDiff.path("code").asText(),
                                "不同类型/主机的 legacy 非 Mongo 连接不应因 .ne 误写被判为重复源: " + legacyDiff)));
    }

    // ==================== TM-06.1-05 ====================

    @Test
    @DisplayName("TM-06.1-05 find/findAll/listAll 列表过滤、noSchema 判定与 createType=System 排除缺陷验证")
    void tm06_1_05_shouldHandleNoSchemaLoadCountTruncationAndExposeSystemLeakInFindAllAndListAll() {
        String connName = "ListCheck_" + shortTag();
        ObjectId connId = createConnectionViaApi(connName);
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, connName, mysqlType, mysqlPdkHash, "v1", adminA.user());
        seedTableMeta(seed, connId, dbMetaId, "orders", "v1", 10L, false, adminA.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("loadCount", 99).append("tableCount", 5)));

        // 1. GET /api/Connections?filter={noSchema:0} 拼装 schema 且截断 loadCount <= tableCount
        String filterWithSchema = urlEncode("{\"where\":{\"_id\":\"" + connId.toHexString() + "\"},\"noSchema\":0}");
        JsonNode withSchema = parseJson(httpGet("/api/Connections?filter=" + filterWithSchema, browserHeaders(browserTokenA)).body());
        assertEquals("ok", withSchema.path("code").asText(), withSchema.toString());
        JsonNode item0 = withSchema.path("data").path("items").get(0);
        assertAll("noSchema=0 拼装 Schema 并截断 loadCount",
                () -> assertEquals(5, item0.path("loadCount").asInt(), "loadCount 超过 tableCount 必须截断"),
                () -> assertEquals(mysqlRealName, item0.path("pdkRealName").asText()),
                () -> assertTrue(item0.path("schema").path("tables").isArray()
                        && item0.path("schema").path("tables").size() == 1, "应拼装出 orders 表 Schema: " + item0)
        );

        // 2. GET /api/Connections?filter={noSchema:1} 不拼装 schema
        String filterNoSchema = urlEncode("{\"where\":{\"_id\":\"" + connId.toHexString() + "\"},\"noSchema\":1}");
        JsonNode withoutSchema = parseJson(httpGet("/api/Connections?filter=" + filterNoSchema, browserHeaders(browserTokenA)).body());
        assertTrue(withoutSchema.path("data").path("items").get(0).path("schema").isMissingNode()
                || withoutSchema.path("data").path("items").get(0).path("schema").isNull());

        // 3. 播种一条 createType=System 的内置连接，验证无 filter 的 findAll / listAll 是否排除 System
        String sysName = "SysInternal_" + shortTag();
        ObjectId sysConnId = seed.seedConnection(sysName, mysqlType, mysqlPdkHash, Map.of("host", "127.0.0.1"), adminA.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", sysConnId),
                new Document("$set", new Document("createType", CreateTypeEnum.System.name())));

        JsonNode findAllResp = parseJson(httpGet("/api/Connections/findAll", browserHeaders(browserTokenA)).body());
        JsonNode listAllResp = parseJson(httpGet("/api/Connections/listAll", browserHeaders(browserTokenA)).body());
        assertEquals("ok", findAllResp.path("code").asText());
        assertEquals("ok", listAllResp.path("code").asText());

        boolean leakedInFindAll = containsName(findAllResp.path("data"), sysName);
        boolean leakedInListAll = containsName(listAllResp.path("data"), sysName);
        JsonNode findAllConnItem = findByName(findAllResp.path("data"), connName);
        assertNotNull(findAllConnItem, "前置哨兵：findAll 必须包含普通连接 " + connName);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-02",
                "DataSourceController#findAll(L247-263) 与 listAll(L280-296) 因 Filter 默认初始化非空 Where 且局部变量未回写至 filter，导致无 filter 查询时 createType.$ne=System 未生效并泄漏 System 内置连接（且 findAll 在 deepCloneList 后才调 buildPdkRealName）",
                "泄漏了 System 连接",
                () -> assertAll("findAll/listAll 必须排除 System 连接且 findAll VO 保留 pdkRealName",
                        () -> assertFalse(leakedInFindAll, "findAll 泄漏了 System 连接: " + sysName),
                        () -> assertFalse(leakedInListAll, "listAll 泄漏了 System 连接: " + sysName),
                        () -> assertEquals(mysqlRealName, findAllConnItem.path("pdkRealName").asText(),
                                "findAll VO 必须包含 buildPdkRealName 填充的 pdkRealName")));
    }

    // ==================== TM-06.1-06 ====================

    @Test
    @DisplayName("TM-06.1-06 GET /{id}/customQuery 按表名/全量 Schema 查询错误码与 tableMetadataInstanceId 错取缺陷")
    void tm06_1_06_shouldValidateCustomQueryErrorsAndExposeTableMetadataInstanceIdBug() {
        String connName = "CustomQ_" + shortTag();
        ObjectId connId = createConnectionViaApi(connName);

        // 1. 不存在的 tableName -> Datasource.TableNotFound
        JsonNode missingTable = parseJson(httpGet("/api/Connections/" + connId.toHexString() + "/customQuery?tableName=no_such_tbl",
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.TableNotFound", missingTable.path("code").asText(), missingTable.toString());

        // 2. schema=true 且无表模型 -> Datasource.TableNotFound
        JsonNode emptySchema = parseJson(httpGet("/api/Connections/" + connId.toHexString() + "/customQuery?schema=true",
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.TableNotFound", emptySchema.path("code").asText(), emptySchema.toString());

        // 3. 播种与 MetaDataBuilderUtils.generateQualifiedName("database", dto, "orders") 匹配的 database 模型与 table 模型
        var dto = dataSourceService.findById(connId, adminA.user());
        String dbQualifiedName = MetaDataBuilderUtils.generateQualifiedName("database", dto, "orders");
        ObjectId dbMetaId = new ObjectId();
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document("_id", dbMetaId)
                .append("meta_type", "database")
                .append("sourceType", "SOURCE")
                .append("qualified_name", dbQualifiedName)
                .append("original_name", connName)
                .append("source", new Document("_id", connId.toHexString()))
                .append("is_deleted", false)
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));
        ObjectId tableMetaId = seedTableMeta(seed, connId, dbMetaId, "orders", "v1", 10L, false, adminA.user());

        // schema=true 正向返回表列表
        JsonNode withSchema = parseJson(httpGet("/api/Connections/" + connId.toHexString() + "/customQuery?schema=true",
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", withSchema.path("code").asText(), withSchema.toString());
        assertEquals("orders", withSchema.path("data").path("schema").path("tables").get(0).path("table_name").asText());

        // tableName=orders：实测 L1655 误传 query 而非 query1，导致 tableMetadataInstanceId 错等于 connMetadataInstanceId
        JsonNode byTable = parseJson(httpGet("/api/Connections/" + connId.toHexString() + "/customQuery?tableName=orders",
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", byTable.path("code").asText(), byTable.toString());
        assertEquals(dbMetaId.toHexString(), byTable.path("data").path("connMetadataInstanceId").asText());

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-03",
                "DataSourceServiceImpl#customQuery(L1655) 构造了 query1 但误传外层 database 查询 query 给 metadataInstancesService.findOne(query, user)，导致 tableMetadataInstanceId 错取为 connMetadataInstanceId",
                "tableMetadataInstanceId 应等于表模型 ID",
                () -> assertEquals(tableMetaId.toHexString(), byTable.path("data").path("tableMetadataInstanceId").asText(),
                        "tableMetadataInstanceId 应等于表模型 ID"));
    }

    // ==================== TM-06.1-07 ====================

    @Test
    @DisplayName("TM-06.1-07 连接存在性探测（HEAD/exists）、count 排除 System 与 stats 三态聚合")
    void tm06_1_07_shouldSupportHeadExistsCountExcludingSystemAndTenantStats() {
        ObjectId readyId = createConnectionViaApi("StatReady_" + shortTag());
        ObjectId invalidId = createConnectionViaApi("StatInvalid_" + shortTag());
        ObjectId testingId = createConnectionViaApi("StatTesting_" + shortTag());
        ObjectId sysId = seed.seedConnection("StatSys_" + shortTag(), mysqlType, mysqlPdkHash, Map.of("host", "127.0.0.1"), adminA.user());
        ObjectId otherTenantId = seed.seedConnection("TenantB_" + shortTag(), mysqlType, mysqlPdkHash, Map.of("host", "127.0.0.1"), adminB.user());

        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", readyId), new Document("$set", new Document("status", "ready")));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", invalidId), new Document("$set", new Document("status", "invalid")));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", testingId), new Document("$set", new Document("status", "testing")));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", sysId),
                new Document("$set", new Document("status", "ready").append("createType", CreateTypeEnum.System.name())));

        // HEAD & GET exists：本租户存在、随机 ID 不存在、跨租户不可见
        HttpResponse<String> headOk = httpRequest("HEAD", "/api/Connections/" + readyId.toHexString(), null, browserHeaders(browserTokenA));
        assertEquals(200, headOk.statusCode());

        JsonNode existsTrue = parseJson(httpGet("/api/Connections/" + readyId.toHexString() + "/exists", browserHeaders(browserTokenA)).body());
        JsonNode existsMissing = parseJson(httpGet("/api/Connections/" + new ObjectId().toHexString() + "/exists", browserHeaders(browserTokenA)).body());
        JsonNode existsOther = parseJson(httpGet("/api/Connections/" + otherTenantId.toHexString() + "/exists", browserHeaders(browserTokenA)).body());
        assertAll("exists 租户隔离与存在性",
                () -> assertTrue(existsTrue.path("data").path("exists").asBoolean()),
                () -> assertFalse(existsMissing.path("data").path("exists").asBoolean()),
                () -> assertFalse(existsOther.path("data").path("exists").asBoolean())
        );

        // GET /count?where={} 强制附加 createType.$ne=System，排除 sysId 与跨租户 otherTenantId
        JsonNode countResp = parseJson(httpGet("/api/Connections/count?where=" + urlEncode("{}"), browserHeaders(browserTokenA)).body());
        assertEquals("ok", countResp.path("code").asText(), countResp.toString());
        assertEquals(3L, countResp.path("data").path("count").asLong(), "count 应仅计入本租户 3 条非 System 连接");

        // 无 where 参数调用 GET /count（标注 required=false）暴露 DataSourceController.java:496 where.put NPE 缺陷
        JsonNode countNoWhere = parseJson(httpGet("/api/Connections/count", browserHeaders(browserTokenA)).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-07",
                "DataSourceController#count(L492-496) 声明 where 为 required=false，但无参时 parseWhere(null) 返回 null 后 L496 直接调用 where.put 抛出 NullPointerException",
                "Where.put",
                () -> assertEquals("ok", countNoWhere.path("code").asText(), "缺省 where 参数不应 NPE: " + countNoWhere));

        // GET /stats 仅按当前用户 user_id + customId 聚合三态与 total（含 sysId 在内共 2 ready + 1 invalid + 1 testing = 4）
        JsonNode statsResp = parseJson(httpGet("/api/Connections/stats", browserHeaders(browserTokenA)).body());
        assertEquals("ok", statsResp.path("code").asText(), statsResp.toString());
        JsonNode stats = statsResp.path("data");
        assertAll("stats 聚合计数与租户隔离",
                () -> assertEquals(2L, stats.path("ready").asLong()),
                () -> assertEquals(1L, stats.path("invalid").asLong()),
                () -> assertEquals(1L, stats.path("testing").asLong()),
                () -> assertEquals(4L, stats.path("total").asLong())
        );
    }

    // ==================== TM-06.1-08 ====================

    @Test
    @DisplayName("TM-06.1-08 databaseTypes realName 映射、databaseType 白名单交集与 distinct/{field} 租户隔离")
    void tm06_1_08_shouldMapDatabaseTypesIntersectAllowListAndIsolateDistinctByTenant() {
        createConnectionViaApi("TypeA1_" + shortTag());
        seed.seedConnection("TypeA2_" + shortTag(), "OracleIt_" + shortTag(), "hash-ora", Map.of("host", "127.0.0.1"), adminA.user());
        String tenantBType = "TenantBOnlyType_" + shortTag();
        seed.seedConnection("TypeB1_" + shortTag(), tenantBType, "hash-b", Map.of("host", "127.0.0.1"), adminB.user());

        // 1. GET /api/Connections/databaseTypes 返回 {databaseType, pdkHash} 并覆写 realName
        JsonNode dbTypesResp = parseJson(httpGet("/api/Connections/databaseTypes", browserHeaders(browserTokenA)).body());
        assertEquals("ok", dbTypesResp.path("code").asText(), dbTypesResp.toString());
        boolean foundRealName = false;
        for (JsonNode entry : dbTypesResp.path("data")) {
            if (mysqlPdkHash.equals(entry.path("pdkHash").asText())) {
                assertEquals(mysqlRealName, entry.path("databaseType").asText(), "databaseTypes 必须以 realName 覆写 databaseType");
                foundRealName = true;
            }
            assertNotEquals(tenantBType, entry.path("databaseType").asText(), "不得包含其他租户连接类型");
        }
        assertTrue(foundRealName, "databaseTypes 应包含当前租户连接及其 realName");

        // 2. GET /api/Connections/databaseType 与 Frontend.ALLOW_CONNECTION_TYPE 取交集
        seed.upsertSetting("Frontend", "ALLOW_CONNECTION_TYPE", mysqlType + ",PostgreSQL");
        JsonNode allowResp = parseJson(httpGet("/api/Connections/databaseType", browserHeaders(browserTokenA)).body());
        assertEquals("ok", allowResp.path("code").asText(), allowResp.toString());
        List<String> allowed = jsonStringList(allowResp.path("data"));
        assertEquals(List.of(mysqlType), allowed, "databaseType 应与白名单取精确交集");

        // 3. GET /api/Connections/distinct/database_type 仅返回当前租户数据
        JsonNode distinctResp = parseJson(httpGet("/api/Connections/distinct/database_type", browserHeaders(browserTokenA)).body());
        assertEquals("ok", distinctResp.path("code").asText(), distinctResp.toString());
        List<String> distinctTypes = jsonStringList(distinctResp.path("data"));
        assertTrue(distinctTypes.contains(mysqlType));
        assertFalse(distinctTypes.contains(tenantBType), "distinct/{field} 必须按租户隔离");
    }

    // ==================== TM-06.1-09 ====================

    @Test
    @DisplayName("TM-06.1-09 连接引用反查端点（普通任务、日志挖掘、心跳任务与在用外存挖掘任务）")
    void tm06_1_09_shouldQueryReferencedTasksLogCollectorsHeartbeatsAndUsingDiggingTasks() {
        ObjectId connId = createConnectionViaApi("RefQuery_" + shortTag());
        ObjectId peerId = createConnectionViaApi("RefPeer_" + shortTag());

        ObjectId normalTaskId = seed.seedMigrateTask("normal-mig-" + shortTag(), TaskDto.STATUS_EDIT, connId, peerId, List.of("t1"), adminA.user());
        ObjectId cacheTaskId = seed.seedMigrateTask("cache-mig-" + shortTag(), TaskDto.STATUS_STOP, connId, peerId, List.of("t1"), adminA.user());
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", cacheTaskId), new Document("$set", new Document("shareCache", true)));
        ObjectId hbTaskId = seedHeartbeatTask("hb-ref-" + shortTag(), connId);
        ObjectId digEditId = seedLogCollectorTask("dig-edit-" + shortTag(), TaskDto.STATUS_EDIT, connId);
        ObjectId digWaitId = seedLogCollectorTask("dig-wait-" + shortTag(), TaskDto.STATUS_WAIT_START, connId);
        ObjectId digRunningId = seedLogCollectorTask("dig-run-" + shortTag(), TaskDto.STATUS_RUNNING, connId);

        // 1. GET /task/{id}/{limit}: 排除心跳任务、合并 logCollector、shareCache=true 标为 mem_cache
        JsonNode taskResp = parseJson(httpGet("/api/Connections/task/" + connId.toHexString() + "/20", browserHeaders(browserTokenA)).body());
        assertEquals("ok", taskResp.path("code").asText(), taskResp.toString());
        assertEquals(5L, taskResp.path("data").path("total").asLong(), "total 应为 2 普通任务 + 3 logCollector（排除心跳）");
        Map<String, String> syncTypeById = new LinkedHashMap<>();
        for (JsonNode item : taskResp.path("data").path("items")) {
            syncTypeById.put(item.path("id").asText(), item.path("syncType").asText());
        }
        assertAll("task/{id}/{limit} 合并与排除心跳",
                () -> assertFalse(syncTypeById.containsKey(hbTaskId.toHexString()), "必须排除心跳任务"),
                () -> assertEquals(TaskDto.SYNC_TYPE_MIGRATE, syncTypeById.get(normalTaskId.toHexString())),
                () -> assertEquals(TaskDto.SYNC_TYPE_LOG_COLLECTOR, syncTypeById.get(digRunningId.toHexString()))
        );
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-08",
                "DataSourceServiceImpl#getTaskQuery(L2956) 仅投影 _id/name/syncType 遗漏 shareCache 字段，导致 DataSourceController#findTaskByConnectionId(L733) 读到 shareCache 恒为 false、共享缓存任务无法标注为 mem_cache",
                "mem_cache",
                () -> assertEquals(TaskDto.SYNC_TYPE_MEM_CACHE, syncTypeById.get(cacheTaskId.toHexString()),
                        "shareCache 任务必须标注为 mem_cache"));

        // 2. GET /logCollectorTask/{id}/{limit}: 仅计 logCollector
        JsonNode logResp = parseJson(httpGet("/api/Connections/logCollectorTask/" + connId.toHexString() + "/20",
                browserHeaders(browserTokenA)).body());
        assertEquals(3L, logResp.path("data").path("total").asLong());

        // 3. GET /{id}/heartbeat-task: 仅返心跳 ID 集合
        JsonNode hbResp = parseJson(httpGet("/api/Connections/" + connId.toHexString() + "/heartbeat-task",
                browserHeaders(browserTokenA)).body());
        assertEquals(List.of(hbTaskId.toHexString()), jsonStringList(hbResp.path("data")));

        // 4. GET /{id}/usingDigginTaskByConnectionId: 排除 edit / wait_start，仅返 running
        JsonNode usingResp = parseJson(httpGet("/api/Connections/" + connId.toHexString() + "/usingDigginTaskByConnectionId",
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", usingResp.path("code").asText(), usingResp.toString());
        assertEquals(1L, usingResp.path("data").path("total").asLong(), "应排除 edit/wait_start 仅返回运行中挖掘任务");
        assertEquals(digRunningId.toHexString(), usingResp.path("data").path("items").get(0).path("id").asText());
        assertNotEquals(digEditId.toHexString(), usingResp.path("data").path("items").get(0).path("id").asText());
        assertNotEquals(digWaitId.toHexString(), usingResp.path("data").path("items").get(0).path("id").asText());
    }

    // ==================== TM-06.1-10 ====================

    @Test
    @DisplayName("TM-06.1-10 POST /api/Connections/validateTable 缺失表差集计算、软删排除与跨租户边界")
    void tm06_1_10_shouldComputeMissingTablesIgnoreSoftDeletedAndVerifyTenantBoundary() {
        ObjectId connA = createConnectionViaApi("ValTbl_" + shortTag());
        ObjectId dbMetaA = seedDatabaseMeta(seed, connA, "ValTbl", mysqlType, mysqlPdkHash, "v1", adminA.user());
        seedTableMeta(seed, connA, dbMetaA, "alive_orders", "v1", 1L, false, adminA.user());
        seedTableMeta(seed, connA, dbMetaA, "deleted_orders", "v1", 1L, true, adminA.user());

        // 1. 本租户差集：存在表剔除、缺失表与软删表均列入 tableNotExist
        Map<String, Object> req = Map.of(
                "connectionId", connA.toHexString(),
                "tableList", List.of("alive_orders", "deleted_orders", "missing_orders"));
        JsonNode respA = parseJson(httpPostJson("/api/Connections/validateTable", toJson(req),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", respA.path("code").asText(), respA.toString());
        assertEquals(List.of("deleted_orders", "missing_orders"),
                jsonStringList(respA.path("data").path("tableNotExist")));

        // 2. 跨租户边界：租户 B 传租户 A 的 connectionId，因 validateTable 未按登录用户过滤，可探测出 alive_orders 存在
        JsonNode respB = parseJson(httpPostJson("/api/Connections/validateTable", toJson(req),
                browserHeaders(browserTokenB)).body());
        assertEquals("ok", respB.path("code").asText(), respB.toString());
        List<String> tenantBNotExist = jsonStringList(respB.path("data").path("tableNotExist"));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-04",
                "DataSourceController#validateTable(L681) 与 DataSourceServiceImpl#validateTable(L2499-2515) 未传递当前登录用户做租户过滤，导致跨租户请求可探测他人连接下的真实表名存在性",
                "租户 B 不应探测出租户 A",
                () -> assertEquals(List.of("alive_orders", "deleted_orders", "missing_orders"), tenantBNotExist,
                        "租户 B 不应探测出租户 A 的 alive_orders 存在"));
    }

    // ==================== TM-06.1-11 ====================

    @Test
    @DisplayName("TM-06.1-11 复制连接受禁重复源阻断与 actionOnCopy=NEW_WEB_HOOK_URL 重置/置空边界")
    void tm06_1_11_shouldBlockCopyWhenDuplicateDisallowedAndHandleWebhookActionOnCopy() {
        // 1. CONNECTIONS_CREAT_DUPLICATE_SOURCE=false 时复制直接抛 Datasource.DuplicateSource 且不新增记录
        ObjectId normalId = createConnectionViaApi("CopyBlock_" + shortTag());
        long countBefore = mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                .countDocuments(new Document("customId", adminA.tenantId()));
        seed.upsertSetting("Connections", "creatDuplicateSource", "false");

        JsonNode blocked = parseJson(httpPostJson("/api/Connections/" + normalId.toHexString() + "/copy", "{}",
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.DuplicateSource", blocked.path("code").asText(), blocked.toString());
        assertEquals(countBefore, mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                .countDocuments(new Document("customId", adminA.tenantId())), "被阻断复制不得新增任何连接记录");

        // 恢复允许重复源，构造带 actionOnCopy=NEW_WEB_HOOK_URL 的定义
        seed.upsertSetting("Connections", "creatDuplicateSource", "true");
        String whType = "ItWebhook_" + shortTag();
        String whHash = "pdk-wh-" + shortTag();
        Map<String, Object> whProps = new LinkedHashMap<>();
        whProps.put("webhookUrl", Map.of("type", "string", "actionOnCopy", "NEW_WEB_HOOK_URL"));
        seedPdkDefinition(seed, "it-wh-pdk-" + shortTag(), whHash, whType, "Webhook " + shortTag(), whProps, null, adminA.user());

        // 2a. 非 /api/proxy/callback/ 的 URL：copy 后预期将其置空（实测 repository.save 加密后把 entity.config 置 null 导致 L1569 NPE）
        Map<String, Object> nonProxyPayload = new LinkedHashMap<>();
        nonProxyPayload.put("name", "WhNonProxy_" + shortTag());
        nonProxyPayload.put("database_type", whType);
        nonProxyPayload.put("pdkType", "pdk");
        nonProxyPayload.put("pdkHash", whHash);
        nonProxyPayload.put("connection_type", "source_target");
        nonProxyPayload.put("config", Map.of("webhookUrl", "https://example.com/custom/hook"));
        JsonNode whCreated = parseJson(httpPostJson("/api/Connections", toJson(nonProxyPayload),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", whCreated.path("code").asText(), whCreated.toString());
        String whId = whCreated.path("data").path("id").asText();

        JsonNode whCopyResp = parseJson(httpPostJson("/api/Connections/" + whId + "/copy", "{}",
                browserHeaders(browserTokenA)).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-05",
                "DataSourceServiceImpl#copy(L1503) 调用 repository.save(entity, user) 执行 encryptConfig 后将 entity.config 置为 null，紧接 L1513 resetWebHookOnCopy(L1569-1570) 直接调用 entity.getConfig().get(key) 抛出 NullPointerException，且非 proxy 置空分支未回写数据库",
                "SystemError",
                () -> {
                    assertEquals("ok", whCopyResp.path("code").asText(), "复制带 NEW_WEB_HOOK_URL 的连接应成功: " + whCopyResp);
                    ObjectId copiedId = new ObjectId(whCopyResp.path("data").path("id").asText());
                    var copied = dataSourceService.findById(copiedId, adminA.user());
                    assertEquals("", copied.getConfig().get("webhookUrl"), "非 /api/proxy/callback/ URL 必须被置空并落库");
                });

        // 2b. 直接验证 resetWebHookOnCopy 对合法 SaaS /api/proxy/callback/ URL 在 productList=dfs 且缺 gatewaySecret 时抛 BizException
        Object origProducts = ReflectionTestUtils.getField(dataSourceService, "productList");
        Object origSecret = ReflectionTestUtils.getField(dataSourceService, "gatewaySecret");
        try {
            ReflectionTestUtils.setField(dataSourceService, "productList", List.of("dfs"));
            ReflectionTestUtils.setField(dataSourceService, "gatewaySecret", "");
            DataSourceEntity saasEntity = new DataSourceEntity();
            saasEntity.setId(new ObjectId());
            saasEntity.setName("WhSaas_" + shortTag());
            saasEntity.setPdkHash(whHash);
            saasEntity.setConfig(new LinkedHashMap<>(Map.of("webhookUrl", "https://cloud.tapdata.io/api/proxy/callback/oldTok")));
            Exception ex = org.junit.jupiter.api.Assertions.assertThrows(com.tapdata.tm.base.exception.BizException.class,
                    () -> ReflectionTestUtils.invokeMethod(dataSourceService, "resetWebHookOnCopy", saasEntity, adminA.user(), "/copy"));
            assertTrue(ex.getMessage().contains("gatewaySecret"), "缺少 gatewaySecret 时必须抛 BizException: " + ex.getMessage());
        } finally {
            ReflectionTestUtils.setField(dataSourceService, "productList", origProducts);
            ReflectionTestUtils.setField(dataSourceService, "gatewaySecret", origSecret);
        }
    }

    // ==================== TM-06.1-12 ====================

    @Test
    @DisplayName("TM-06.1-12 删除连接扩展边界：历史 Job/DataFlow 引用禁删、跨租户拒与 isInit=null 拆箱缺陷")
    void tm06_1_12_shouldBlockDeleteOnLegacyJobDataFlowCrossTenantAndExposeNullIsInitNpe() {
        // 1. 不存在 ID 与跨租户 ID -> Datasource.NotFound
        JsonNode notExist = parseJson(httpRequest("DELETE", "/api/Connections/" + new ObjectId().toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.NotFound", notExist.path("code").asText(), notExist.toString());

        ObjectId tenantBConn = seed.seedConnection("OtherB_" + shortTag(), mysqlType, mysqlPdkHash, Map.of("host", "127.0.0.1"), adminB.user());
        JsonNode crossTenant = parseJson(httpRequest("DELETE", "/api/Connections/" + tenantBConn.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.NotFound", crossTenant.path("code").asText(), crossTenant.toString());
        assertNotNull(seed.findDocById(TmTestData.COLL_CONNECTIONS, tenantBConn), "跨租户删除绝不能删掉租户 B 连接");

        // 2. 仅被历史 Jobs 引用 -> Datasource.LinkJobs
        ObjectId jobConnId = createConnectionViaApi("LegacyJob_" + shortTag());
        seed.seedRawBson(COLL_JOBS, new Document()
                .append("name", "legacy-job-" + shortTag())
                .append("connections", new Document("source", jobConnId).append("target", new ObjectId()))
                .append("status", "running")
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));
        JsonNode jobBlocked = parseJson(httpRequest("DELETE", "/api/Connections/" + jobConnId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.LinkJobs", jobBlocked.path("code").asText(), jobBlocked.toString());

        // 3. 仅被历史 DataFlows 引用 -> Datasource.LinkJobs
        ObjectId dfConnId = createConnectionViaApi("LegacyDf_" + shortTag());
        seed.seedRawBson(COLL_DATA_FLOWS, new Document()
                .append("name", "legacy-df-" + shortTag())
                .append("stages", List.of(new Document("connectionId", dfConnId.toHexString())))
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));
        JsonNode dfBlocked = parseJson(httpRequest("DELETE", "/api/Connections/" + dfConnId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        assertEquals("Datasource.LinkJobs", dfBlocked.path("code").asText(), dfBlocked.toString());

        // 4. 存量文档 isInit=null -> 暴露 DataSourceServiceImpl.java:1395 拆箱 NPE 缺陷
        ObjectId nullInitId = createConnectionViaApi("NullInit_" + shortTag());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", nullInitId),
                new Document("$set", new Document("isInit", null)));
        JsonNode nullInitDel = parseJson(httpRequest("DELETE", "/api/Connections/" + nullInitId.toHexString(), null,
                browserHeaders(browserTokenA)).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#31/TM-DEF-TBD-5A-06",
                "DataSourceServiceImpl#delete(L1395) 直接执行 if(connectionDto.getIsInit()) 未判空，存量文档 isInit=null 时抛出 NullPointerException 导致合法连接无法删除",
                "Boolean.booleanValue()",
                () -> {
                    assertEquals("ok", nullInitDel.path("code").asText(), "isInit=null 不应触发 NPE: " + nullInitDel);
                    assertNull(seed.findDocById(TmTestData.COLL_CONNECTIONS, nullInitId));
                });
    }

    // ==================== 辅助方法 ====================

    private Map<String, Object> mysqlCreatePayload(String name, String host, int port, String db) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mysqlType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mysqlPdkHash);
        body.put("connection_type", "source_target");
        body.put("config", new LinkedHashMap<>(Map.of("host", host, "port", port, "database", db, "user", "root", "password", "MySecret#1")));
        return body;
    }

    private Map<String, Object> mongoCreatePayload(String name, String uri) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mongoType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mongoPdkHash);
        body.put("connection_type", "source_target");
        body.put("config", new LinkedHashMap<>(Map.of("uri", uri)));
        return body;
    }

    private ObjectId createConnectionViaApi(String name) {
        JsonNode resp = parseJson(httpPostJson("/api/Connections",
                toJson(mysqlCreatePayload(name, "10.0.0.1", 3306, "test")),
                browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }

    private JsonNode patchAgentPolicy(ObjectId connId, String name, String type, String processId,
                                      List<String> processList, String priorityProcessId) {
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("id", connId.toHexString());
        patch.put("name", name);
        patch.put("accessNodeType", type);
        if (processId != null) {
            patch.put("accessNodeProcessId", processId);
        }
        if (processList != null) {
            patch.put("accessNodeProcessIdList", processList);
        }
        if (priorityProcessId != null) {
            patch.put("priorityProcessId", priorityProcessId);
        }
        return parseJson(httpPatchJson("/api/Connections", toJson(patch), browserHeaders(browserTokenA)).body());
    }

    private ObjectId seedHeartbeatTask(String name, ObjectId connId) {
        Document dag = new Document("nodes", List.of(
                new Document("id", "hb-src").append("type", "table").append("connectionId", connId.toHexString()).append("tableName", "_tapdata_heartbeat_table")
        )).append("edges", List.of());
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("type", "initial_sync+cdc")
                .append("status", TaskDto.STATUS_STOP)
                .append("dag", dag)
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId())
                .append("createUser", adminA.user().getUsername()));
    }

    private ObjectId seedLogCollectorTask(String name, String status, ObjectId connId) {
        Document dag = new Document("nodes", List.of(
                new Document("id", "lc-1").append("type", "logCollector").append("connectionIds", List.of(connId.toHexString()))
        )).append("edges", List.of());
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("type", "cdc")
                .append("status", status)
                .append("dag", dag)
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId())
                .append("createUser", adminA.user().getUsername()));
    }

    private void ensureUniqueNameCreateUserIndex() {
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).createIndex(
                new Document("createUser", 1).append("name", 1),
                new IndexOptions().name("unq_ds_name_create_user").unique(true));
    }

    private static boolean containsName(JsonNode arrayNode, String targetName) {
        return findByName(arrayNode, targetName) != null;
    }

    private static JsonNode findByName(JsonNode arrayNode, String targetName) {
        if (arrayNode == null || !arrayNode.isArray()) {
            return null;
        }
        for (JsonNode item : arrayNode) {
            if (targetName.equals(item.path("name").asText())) {
                return item;
            }
        }
        return null;
    }

    private static List<String> jsonStringList(JsonNode arrayNode) {
        List<String> list = new ArrayList<>();
        if (arrayNode != null && arrayNode.isArray()) {
            for (JsonNode node : arrayNode) {
                list.add(node.asText());
            }
        }
        return list;
    }
}
