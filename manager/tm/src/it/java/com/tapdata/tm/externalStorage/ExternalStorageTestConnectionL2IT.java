package com.tapdata.tm.externalStorage;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.utils.AES256Util;
import com.tapdata.tm.ws.dto.MessageInfo;
import com.tapdata.tm.ws.dto.WebSocketContext;
import com.tapdata.tm.ws.enums.MessageType;
import com.tapdata.tm.ws.handler.TestExternalStorageHandler;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.externalStorage.Stage8BTm09Support.assertHttpOk;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.cleanupMessageQueueByReceiver;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.findExternalStorageDoc;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.overrideWsHandler;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.restoreCollection;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.seedAvailableAgent;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.seedMongoDatabaseType;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.shortTag;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.snapshotCollection;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.toJson;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("tm-l2")
@DisplayName("TM-09.1 外存测试连接 WS 转发、掩码还原与全链路保密（L2 跨组件）")
class ExternalStorageTestConnectionL2IT extends AbstractTmIntegrationTest {

    @Autowired
    private TestExternalStorageHandler testExternalStorageHandler;

    private MultiTenantAuthFixture.Identity adminId;
    private List<Document> storageSnapshot;
    private List<Document> dbTypesSnapshot;
    private String agentProcessId;
    private String clientSenderId;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        storageSnapshot = snapshotCollection(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE);
        dbTypesSnapshot = snapshotCollection(mongoTemplate, TmTestData.COLL_DATABASE_TYPES);
        adminId = auth.admin("tm091l2-" + shortTag());
        seed.seedUserPermissions(adminId.user(), DataPermissionEnumsName.V2_EXTERNAL_STORAGE_MENU);
        agentProcessId = "agent-es-" + shortTag();
        clientSenderId = "client-es-" + shortTag();
        seedMongoDatabaseType(seed, "mongo-pdk-hash-" + shortTag());
    }

    @AfterEach
    void tearDown() {
        cleanupMessageQueueByReceiver(mongoTemplate, agentProcessId);
        cleanupMessageQueueByReceiver(mongoTemplate, clientSenderId);
        restoreCollection(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE, storageSnapshot);
        restoreCollection(mongoTemplate, TmTestData.COLL_DATABASE_TYPES, dbTypesSnapshot);
    }

    @Test
    @DisplayName("TM-10-03 未保存测试→保存→列表重测→编辑改非敏感项重测全链路保密码且响应脱敏")
    @SuppressWarnings("unchecked")
    void tm10_03_shouldPreservePasswordAcrossFullTestSaveAndEditFlow() throws Exception {
        List<WebSocketContext> captured = new ArrayList<>();
        try (AutoCloseable ignored = overrideWsHandler(MessageType.TEST_CONNECTION.getType(), captured::add)) {
            String plainUri = "mongodb://tester:keepMyPass99@127.0.0.1:27017/es_flow";

            Map<String, Object> unsavedData = new LinkedHashMap<>();
            unsavedData.put("type", "mongodb");
            unsavedData.put("uri", plainUri);
            unsavedData.put("ssl", true);
            unsavedData.put("sslPass", "real-ssl-pass");
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(), unsavedData));

            Map<String, Object> unsavedCfg = (Map<String, Object>) captured.get(0).getMessageInfo().getData().get("config");
            assertEquals(plainUri, unsavedCfg.get("uri"));
            assertEquals("real-ssl-pass", unsavedCfg.get("sslPass"));

            Map<String, Object> createPayload = new LinkedHashMap<>();
            createPayload.put("name", seed.uniqueName("es-flow"));
            createPayload.put("type", "mongodb");
            createPayload.put("uri", plainUri);
            createPayload.put("ssl", true);
            createPayload.put("sslPass", "real-ssl-pass");
            createPayload.put("accessToken", "real-flow-token");
            JsonNode created = assertHttpOk(httpPostJson("/api/ExternalStorage", toJson(createPayload), adminId.bearerHeaders()),
                    "保存 Mongo 外存");
            String id = created.path("id").asText();
            assertEquals("mongodb://tester:******@127.0.0.1:27017/es_flow", created.path("uri").asText());
            assertEquals("******", created.path("sslPass").asText());
            assertEquals("******", created.path("accessToken").asText());

            Map<String, Object> listRetestData = new LinkedHashMap<>();
            listRetestData.put("id", id);
            listRetestData.put("type", "mongodb");
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(), listRetestData));
            Map<String, Object> listCfg = (Map<String, Object>) captured.get(1).getMessageInfo().getData().get("config");
            assertEquals(plainUri, listCfg.get("uri"));
            assertEquals("real-ssl-pass", listCfg.get("sslPass"));
            assertEquals("real-flow-token", listCfg.get("accessToken"));

            String renamed = seed.uniqueName("es-flow-renamed");
            Map<String, Object> editPayload = new LinkedHashMap<>();
            editPayload.put("id", id);
            editPayload.put("name", renamed);
            editPayload.put("type", "mongodb");
            editPayload.put("uri", "mongodb://tester:******@127.0.0.1:27017/es_flow");
            editPayload.put("ssl", true);
            editPayload.put("sslPass", "******");
            editPayload.put("accessToken", "******");
            JsonNode edited = assertHttpOk(httpPatchJson("/api/ExternalStorage/" + id, toJson(editPayload), adminId.bearerHeaders()),
                    "编辑改名保留原密码");
            assertEquals(renamed, edited.path("name").asText());
            assertEquals("mongodb://tester:******@127.0.0.1:27017/es_flow", edited.path("uri").asText());

            Map<String, Object> editRetestData = new LinkedHashMap<>();
            editRetestData.put("id", id);
            editRetestData.put("type", "mongodb");
            editRetestData.put("name", renamed);
            editRetestData.put("uri", "mongodb://tester:******@127.0.0.1:27017/es_flow");
            editRetestData.put("sslPass", "******");
            editRetestData.put("accessToken", "******");
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(), editRetestData));

            Map<String, Object> editCfg = (Map<String, Object>) captured.get(2).getMessageInfo().getData().get("config");
            Document persisted = findExternalStorageDoc(mongoTemplate, id);
            assertAll("编辑改名重测保密码且库中密文未损坏",
                    () -> assertEquals(plainUri, editCfg.get("uri")),
                    () -> assertEquals("real-ssl-pass", editCfg.get("sslPass")),
                    () -> assertEquals("real-flow-token", editCfg.get("accessToken")),
                    () -> assertFalse(persisted.getString("uri").contains("keepMyPass99")),
                    () -> assertEquals(plainUri, AES256Util.Aes256Decode(persisted.getString("uri"))));
        }
    }

    @Test
    @DisplayName("TM-09.1-09 新建 MongoDB 外存触发 sendTestConnection 下发 WS 消息与状态迁移")
    void tm09_1_09_shouldSendTestConnectionWhenAgentAvailableAndSkipWhenNone() {
        JsonNode noAgentCreated = assertHttpOk(httpPostJson("/api/ExternalStorage", toJson(Map.of(
                "name", seed.uniqueName("es-no-agent"),
                "type", "mongodb",
                "uri", "mongodb://u:p@127.0.0.1:27017/noagent")), adminId.bearerHeaders()), "无 Agent 创建 Mongo 外存");
        String noAgentId = noAgentCreated.path("id").asText();
        Document noAgentDoc = findExternalStorageDoc(mongoTemplate, noAgentId);
        assertAll("无可用 Agent 时不抛错且保持非 testing",
                () -> assertNotEquals("testing", noAgentDoc.getString("status")),
                () -> assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                        .countDocuments(new Document("receiver", agentProcessId))));

        seedAvailableAgent(seed, agentProcessId, adminId.user());
        JsonNode withAgentCreated = assertHttpOk(httpPostJson("/api/ExternalStorage", toJson(Map.of(
                "name", seed.uniqueName("es-with-agent"),
                "type", "mongodb",
                "uri", "mongodb://u:p@127.0.0.1:27017/withagent")), adminId.bearerHeaders()), "有 Agent 创建 Mongo 外存");
        String withAgentId = withAgentCreated.path("id").asText();

        Document withAgentDoc = findExternalStorageDoc(mongoTemplate, withAgentId);
        Document mqDoc = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                .find(new Document("receiver", agentProcessId)).first();
        assertNotNull(mqDoc, "应向首个可用 Agent 投递 TEST_CONNECTION 消息");
        Document mqData = mqDoc.get("data", Document.class);
        assertAll("消息载荷与状态迁移校验",
                () -> assertEquals("pipe", mqDoc.getString("type")),
                () -> assertEquals(agentProcessId, mqDoc.getString("receiver")),
                () -> assertEquals(Boolean.FALSE, mqData.getBoolean("editTest")),
                () -> assertEquals(MessageType.TEST_CONNECTION.getType(), mqData.getString("type")),
                () -> assertEquals(Boolean.TRUE, mqData.getBoolean("isExternalStorage")),
                () -> assertEquals(withAgentId, mqData.getString("externalStorageId")),
                () -> assertEquals("testing", withAgentDoc.getString("status")),
                () -> assertNotNull(withAgentDoc.get("testTime")));
    }

    @Test
    @DisplayName("TM-09.1-10 TestExternalStorageHandler 端到端转发掩码还原与错误回包")
    @SuppressWarnings("unchecked")
    void tm09_1_10_shouldForwardUnmaskedConfigAndSendErrorResponses() throws Exception {
        List<WebSocketContext> captured = new ArrayList<>();
        try (AutoCloseable ignored = overrideWsHandler(MessageType.TEST_CONNECTION.getType(), captured::add)) {
            testExternalStorageHandler.handleMessage(wsContext("", Map.of("type", "mongodb")));
            assertErrorReply("UserId");

            cleanupMessageQueueByReceiver(mongoTemplate, clientSenderId);
            testExternalStorageHandler.handleMessage(wsContext(new ObjectId().toHexString(), Map.of("type", "mongodb")));
            assertErrorReply("UserDetail");

            cleanupMessageQueueByReceiver(mongoTemplate, clientSenderId);
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(),
                    Map.of("id", new ObjectId().toHexString(), "type", "mongodb")));
            assertErrorReply("NotFoundStorage");

            String savedPlainUri = "mongodb://admin:realSecret!1@127.0.0.1:27017/auth_db";
            Map<String, Object> createPayload = new LinkedHashMap<>();
            createPayload.put("name", seed.uniqueName("es-ws-mask"));
            createPayload.put("type", "mongodb");
            createPayload.put("uri", savedPlainUri);
            createPayload.put("ssl", true);
            createPayload.put("sslCA", "ca-pem-real");
            createPayload.put("sslKey", "key-pem-real");
            createPayload.put("sslPass", "pass-real");
            createPayload.put("accessToken", "token-real");
            String savedId = assertHttpOk(httpPostJson("/api/ExternalStorage", toJson(createPayload), adminId.bearerHeaders()),
                    "创建待测外存").path("id").asText();
            String cipherBefore = findExternalStorageDoc(mongoTemplate, savedId).getString("uri");

            Map<String, Object> maskedSavedReq = new LinkedHashMap<>();
            maskedSavedReq.put("id", savedId);
            maskedSavedReq.put("type", "mongodb");
            maskedSavedReq.put("uri", "mongodb://admin:******@127.0.0.1:27017/auth_db");
            maskedSavedReq.put("ssl", true);
            maskedSavedReq.put("sslCA", "******");
            maskedSavedReq.put("sslKey", "******");
            maskedSavedReq.put("sslPass", "******");
            maskedSavedReq.put("accessToken", "******");
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(), maskedSavedReq));
            Map<String, Object> savedCfg = (Map<String, Object>) captured.get(0).getMessageInfo().getData().get("config");
            assertAll("已保存外存转发时全部掩码还原且库中密文未改",
                    () -> assertEquals(savedPlainUri, savedCfg.get("uri")),
                    () -> assertEquals("ca-pem-real", savedCfg.get("sslCA")),
                    () -> assertEquals("key-pem-real", savedCfg.get("sslKey")),
                    () -> assertEquals("pass-real", savedCfg.get("sslPass")),
                    () -> assertEquals("token-real", savedCfg.get("accessToken")),
                    () -> assertEquals(cipherBefore, findExternalStorageDoc(mongoTemplate, savedId).getString("uri")));

            Map<String, Object> unsavedMaskedReq = new LinkedHashMap<>();
            unsavedMaskedReq.put("type", "mongodb");
            unsavedMaskedReq.put("uri", "mongodb://admin:******@127.0.0.1:27017/auth_db");
            unsavedMaskedReq.put("accessToken", "******");
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(), unsavedMaskedReq));
            Map<String, Object> unsavedCfg = (Map<String, Object>) captured.get(1).getMessageInfo().getData().get("config");
            assertAll("未保存无旧记录时转发保持原入参",
                    () -> assertEquals("mongodb://admin:******@127.0.0.1:27017/auth_db", unsavedCfg.get("uri")),
                    () -> assertEquals("******", unsavedCfg.get("accessToken")));

            mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).deleteMany(new Document("type", "MongoDB"));
            cleanupMessageQueueByReceiver(mongoTemplate, clientSenderId);
            testExternalStorageHandler.handleMessage(wsContext(adminId.user().getUserId(),
                    Map.of("id", savedId, "type", "mongodb")));
            assertErrorReply("NotFoundStorage");
        }
    }

    private WebSocketContext wsContext(String userId, Map<String, Object> data) {
        MessageInfo info = new MessageInfo();
        info.setType(MessageType.TEST_EXTERNAL_STORAGE.getType());
        info.setData(new LinkedHashMap<>(data));
        return new WebSocketContext("sess-" + shortTag(), clientSenderId, userId, info);
    }

    private void assertErrorReply(String expectedShowMsg) {
        Document mq = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                .find(new Document("receiver", clientSenderId)).first();
        assertNotNull(mq, "应回推错误消息: " + expectedShowMsg);
        Document data = mq.get("data", Document.class);
        Document result = data.get("result", Document.class);
        Document responseBody = result.get("response_body", Document.class);
        List<Document> details = responseBody.getList("validate_details", Document.class);
        assertAll("错误回包结构校验 " + expectedShowMsg,
                () -> assertEquals("testConnectionResult", data.getString("type")),
                () -> assertEquals("invalid", result.getString("status")),
                () -> assertEquals(expectedShowMsg, details.get(0).getString("show_msg")));
    }
}
