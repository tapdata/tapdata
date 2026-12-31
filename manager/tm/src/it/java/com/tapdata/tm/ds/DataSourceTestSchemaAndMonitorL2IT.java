package com.tapdata.tm.ds;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.ScheduleTimeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.ConnectionRecoveryStatusSchedule;
import com.tapdata.tm.schedule.DataSourceSchedule;
import com.tapdata.tm.utils.AES256Util;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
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

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ds.DataSourceItFixture.COLL_LIVE_DATA_PLATFORM;
import static com.tapdata.tm.ds.DataSourceItFixture.agentHeaders;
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
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-06.4（tapdata/tapdata-baseit#34，PR 改动触发，14 条原子用例）：
 * 真实 WS TestConnectionHandler（双 MinimalEngineClient）、部分 Schema 刷新 CAS、
 * load/part 按表补加载、状态回执 testCount 与 LDP 保护、testing 自愈与定时 Schema 重载/健康监控。
 */
@Tag("tm-l2")
@DisplayName("TM-06.4 测试连接、部分 Schema 刷新 CAS 与定时健康监控（L1/L2 真 Mongo + 真 WS）")
class DataSourceTestSchemaAndMonitorL2IT extends AbstractTmIntegrationTest {

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    @Autowired
    private ConnectionRecoveryStatusSchedule recoveryStatusSchedule;

    @Autowired
    private DataSourceSchedule dataSourceSchedule;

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
        adminA = auth.admin("tm064a-" + tag);
        adminB = auth.admin("tm064b-" + tag);
        browserTokenA = seedBrowserToken(seed, adminA.user());
        browserTokenB = seedBrowserToken(seed, adminB.user());

        mysqlType = "ItMysql64_" + tag;
        mysqlPdkHash = "pdk-mysql64-" + tag;
        seedPdkDefinition(seed, "it-mysql64-" + tag, mysqlPdkHash, mysqlType, "MySQL64 " + tag,
                DataSourceItFixture.defaultMysqlProperties(), null, adminA.user());

        mongoType = "mongodb";
        mongoPdkHash = "pdk-mongo64-" + tag;
        seedPdkDefinition(seed, "it-mongo64-" + tag, mongoPdkHash, mongoType, "Mongo64 " + tag,
                DataSourceItFixture.defaultMongoProperties(), null, adminA.user());
    }

    @AfterEach
    void tearDownSideEffects() {
        Object settingMap = ReflectionTestUtils.getField(dataSourceSchedule, "settingMap");
        if (settingMap instanceof Map<?, ?> map) {
            map.clear();
        }
        DataSourceItFixture.cleanupUserSideEffects(mongoTemplate, adminA, adminB);
    }

    // ==================== TM-04-11 ====================

    @Test
    @DisplayName("TM-04-11 Schema 部分刷新 CAS（版本冲突零污染）与 load/part/tablesByName 仅补缺失表")
    void tm04_11_shouldAdvancePartialSchemaWithCasAndOnlyLoadMissingTablesByName() throws Exception {
        String agentId = "eng-0411-" + shortTag();
        seed.seedOnlineWorker(agentId, adminA.user());

        String connName = "PartialCas_" + shortTag();
        ObjectId connId = createMysql(connName, "Pwd#0411", agentId);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("schemaVersion", "ver-1").append("loadFieldsStatus", "loading")));
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, connName, mysqlType, mysqlPdkHash, "ver-1", adminA.user());
        ObjectId keepOldId = seedTableMeta(seed, connId, dbMetaId, "t_filtered", "ver-1", 10L, false, adminA.user());
        ObjectId advanceId = seedTableMeta(seed, connId, dbMetaId, "t_other", "ver-1", 10L, false, adminA.user());

        // 1. 正确 fromSchemaVersion CAS 推进：连接 + 未过滤表推进到 ver-2，t_filtered 保持 ver-1
        long tsV2 = System.currentTimeMillis();
        String whereOk = urlEncode("{\"_id\":\"" + connId.toHexString() + "\",\"schemaVersion\":\"ver-1\"}");
        String bodyOk = toJson(Map.of("$set", Map.of(
                "loadFieldsStatus", "finished",
                "schemaVersion", "ver-2",
                "lastUpdate", tsV2,
                "partialUpdateFilter", "t_filtered")));
        JsonNode casOk = parseJson(httpPostJson("/api/Connections/update-partial-schema/update?where=" + whereOk,
                bodyOk, agentHeaders(adminA.accessToken())).body());
        assertEquals("ok", casOk.path("code").asText(), casOk.toString());
        assertEquals(2L, casOk.path("data").path("count").asLong(), "连接 1 + 非过滤表 1 应返回 count=2");
        assertAll("CAS 推进结果",
                () -> assertEquals("ver-2", seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("schemaVersion")),
                () -> assertEquals("ver-1", seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, keepOldId).get("source", Document.class).getString("schemaVersion")),
                () -> assertEquals("ver-2", seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, advanceId).get("source", Document.class).getString("schemaVersion"))
        );

        // 2. 过期 fromSchemaVersion 版本冲突 -> count=0 且零污染
        JsonNode casConflict = parseJson(httpPostJson("/api/Connections/update-partial-schema/update?where=" + whereOk,
                toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "schemaVersion", "ver-99", "lastUpdate", tsV2 + 999L))),
                agentHeaders(adminA.accessToken())).body());
        assertEquals(0L, casConflict.path("data").path("count").asLong());
        assertEquals("ver-2", seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("schemaVersion"));

        // 3. load/part/tablesByName/{id}：传入 [t_other(已存在), t_missing_1, t_missing_2] -> 仅对缺失表下发 WS testConnection
        try (MinimalEngineClient engine = connectAgent(agentId, adminA)) {
            JsonNode partResp = parseJson(httpPostJson("/api/Connections/load/part/tablesByName/" + connId.toHexString(),
                    toJson(List.of("t_other", "t_missing_1", "t_missing_2")),
                    browserHeaders(browserTokenA)).body());
            assertEquals("ok", partResp.path("code").asText(), partResp.toString());

            String wsMsg = engine.awaitMessage(m -> m.contains(connId.toHexString()) && m.contains("testConnection"),
                    Duration.ofSeconds(10));
            JsonNode wsData = parseJson(wsMsg).path("data");
            assertEquals("t_missing_1,t_missing_2", wsData.path("partialUpdateFilter").asText(),
                    "必须仅对库中缺失表下发 partialUpdateFilter: " + wsMsg);
            assertEquals("ver-2", wsData.path("partialUpdateWithSchemaVersion").asText());
        }
    }

    // ==================== TM-04-12 ====================

    @Test
    @DisplayName("TM-04-12 testConnection WS 下发（editTest 凭据回填）、回执入库、无 Agent 与多语言错误")
    void tm04_12_shouldBackfillEditTestPasswordDispatchWsHandleCallbacksNoAgentAndLocalizedErrors() throws Exception {
        String agentId = "eng-0412-" + shortTag();
        seed.seedOnlineWorker(agentId, adminA.user());
        String savedPwd = "SftpSavedPwd#13375";
        ObjectId connId = createMysql("WsEditTest_" + shortTag(), savedPwd, agentId);

        // 1. 真实双 WS：前端发 editTest=true + password=""，引擎实收填回的明文旧密码
        try (MinimalEngineClient engine = connectAgent(agentId, adminA);
             MinimalEngineClient browserWs = connectBrowserWs("ui-0412-" + shortTag(), adminA)) {
            Map<String, Object> testData = new LinkedHashMap<>();
            testData.put("id", connId.toHexString());
            testData.put("database_type", mysqlType);
            testData.put("editTest", true);
            testData.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            testData.put("accessNodeProcessId", agentId);
            testData.put("config", new LinkedHashMap<>(Map.of("host", "10.4.0.1", "port", 3306, "password", "")));

            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", testData)));
            String engineReceived = engine.awaitMessage(m -> m.contains(connId.toHexString()) && m.contains("testConnection"),
                    Duration.ofSeconds(10));
            JsonNode engineData = parseJson(engineReceived).path("data");
            assertEquals(savedPwd, engineData.path("config").path("password").asText(),
                    "editTest=true 且 password 留空时必须回填库内旧密码下发引擎: " + engineReceived);

            // 2. 无可用 Agent（指定不存在手动节点）-> 立即向前端 WS 回推 testConnectionResult(status=invalid)
            Map<String, Object> noAgentData = new LinkedHashMap<>();
            noAgentData.put("id", connId.toHexString());
            noAgentData.put("database_type", mysqlType);
            noAgentData.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            noAgentData.put("accessNodeProcessId", "non-existent-agent-" + shortTag());
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", noAgentData)));
            String errReply = browserWs.awaitMessage(m -> m.contains("testConnectionResult") && m.contains("invalid"),
                    Duration.ofSeconds(10));
            assertTrue(errReply.contains("receiver is blank"), errReply);
        }

        // 3. 回执入库：ready 建模型清旧表 vs invalid 增 testCount
        long oldTs = System.currentTimeMillis() - 60_000L;
        long newTs = System.currentTimeMillis();
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, "WsEditTest", mysqlType, mysqlPdkHash, "v1", adminA.user());
        ObjectId oldTblId = seedTableMeta(seed, connId, dbMetaId, "stale_tbl", "v1", oldTs, false, adminA.user());
        String where = urlEncode("{\"_id\":\"" + connId.toHexString() + "\"}");

        JsonNode invalidAck = parseJson(httpPostJson("/api/Connections/update?where=" + where,
                toJson(Map.of("$set", Map.of("status", DataSourceEntity.STATUS_INVALID))),
                agentHeaders(adminA.accessToken())).body());
        assertEquals(1L, invalidAck.path("data").path("count").asLong());
        assertEquals(1, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getInteger("testCount"));

        Map<String, Object> tapTable = Map.of("id", "fresh_tbl", "name", "fresh_tbl", "nameFieldMap", Map.of(
                "id", Map.of("name", "id", "dataType", "BIGINT", "primaryKey", true, "primaryKeyPos", 1)));
        JsonNode readyAck = parseJson(httpPostJson("/api/Connections/update?where=" + where,
                toJson(Map.of("$set", Map.of(
                        "status", DataSourceEntity.STATUS_READY,
                        "loadFieldsStatus", "finished",
                        "lastUpdate", newTs,
                        "schema.tables", List.of(tapTable)))),
                agentHeaders(adminA.accessToken())).body());
        assertEquals(1L, readyAck.path("data").path("count").asLong());
        assertAll("ready 回执清零 testCount、建新表模型并软删旧表",
                () -> assertEquals(0, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getInteger("testCount")),
                () -> assertEquals(Boolean.TRUE, seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, oldTblId).getBoolean("is_deleted")),
                () -> assertEquals(1L, mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).countDocuments(
                        new Document("source._id", connId.toHexString()).append("original_name", "fresh_tbl").append("is_deleted", new Document("$ne", true))))
        );

        // 4. 多语言错误（Cookie lang=zh_CN vs en_US）
        Map<String, String> zhHeaders = new LinkedHashMap<>(browserHeaders(browserTokenA));
        zhHeaders.put("Cookie", "lang=zh_CN");
        zhHeaders.put("Accept-Language", "zh-CN");
        Map<String, String> enHeaders = new LinkedHashMap<>(browserHeaders(browserTokenA));
        enHeaders.put("Cookie", "lang=en_US");
        enHeaders.put("Accept-Language", "en-US");
        JsonNode zhErr = parseJson(httpPostJson("/api/Connections",
                toJson(Map.of("name", "1badName", "database_type", mysqlType, "pdkHash", mysqlPdkHash)), zhHeaders).body());
        JsonNode enErr = parseJson(httpPostJson("/api/Connections",
                toJson(Map.of("name", "1badName", "database_type", mysqlType, "pdkHash", mysqlPdkHash)), enHeaders).body());
        assertEquals("Datasource.IllegalName", zhErr.path("code").asText());
        assertEquals("Datasource.IllegalName", enErr.path("code").asText());
        assertNotEquals(zhErr.path("message").asText(), enErr.path("message").asText(),
                "中英文 Cookie/Accept-Language 应返回不同本地化错误消息: zh=" + zhErr + ", en=" + enErr);
    }

    // ==================== TM-04-13 ====================

    @Test
    @DisplayName("TM-04-13 定时 Schema 重载与数据源健康监控调度推进 nextMonitorDate")
    void tm04_13_shouldDispatchTimedReloadSchemaAndAdvanceDatasourceMonitorSchedule() throws Exception {
        String agentId = "eng-0413-" + shortTag();
        seed.seedOnlineWorker(agentId, adminA.user());

        int currentHour = LocalDateTime.now().getHour();
        String hourKey = String.format("%02d:00", currentHour);
        ObjectId connId = createMysql("SchedAll_" + shortTag(), "Pwd#0413", agentId);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("status", DataSourceEntity.STATUS_READY)
                        .append("schemaUpdateHour", hourKey)
                        .append("loadSchemaTime", new Date(System.currentTimeMillis() - 48L * 3600 * 1000))
                        .append("dataSourceMonitor", false)
                        .append("monitorCron", "0 0 */1 * * ?")));

        try (MinimalEngineClient engine = connectAgent(agentId, adminA)) {
            seed.clearScheduleLock("timedReloadSchema_lock");
            seed.clearScheduleLock("startDatasourceCronMonitorLock");

            dataSourceSchedule.timedReloadSchema();
            String reloadMsg = engine.awaitMessage(m -> m.contains(connId.toHexString()) && m.contains("\"testConnection\""),
                    Duration.ofSeconds(10));
            assertTrue(parseJson(reloadMsg).path("data").path("updateSchema").asBoolean(), reloadMsg);

            // timedReloadSchema 会把状态置为 testing，先恢复 ready 并启用已到期监控，再显式触发健康监控
            long pastDue = System.currentTimeMillis() - 60_000L;
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                    new Document("_id", connId),
                    new Document("$set", new Document("status", DataSourceEntity.STATUS_READY)
                            .append("dataSourceMonitor", true)
                            .append("nextMonitorDate", pastDue)));

            seed.clearScheduleLock("startDatasourceCronMonitorLock");
            dataSourceSchedule.datasourceMonitor();
            String monitorMsg = engine.awaitMessage(m -> m.contains(connId.toHexString()) && m.contains("\"datasourceMonitor\""),
                    Duration.ofSeconds(10));
            assertEquals("datasourceMonitor", parseJson(monitorMsg).path("type").asText(), monitorMsg);

            long afterNextMonitor = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getLong("nextMonitorDate");
            assertTrue(afterNextMonitor > System.currentTimeMillis() && afterNextMonitor > pastDue,
                    "触发健康监控后 nextMonitorDate 必须推进到未来: pastDue=" + pastDue + ", after=" + afterNextMonitor);
        }
    }

    // ==================== TM-06.4-01 ====================

    @Test
    @DisplayName("TM-06.4-01 update-partial-schema/update 缺参短路、filters 排除表精确推进与空串 filters 边界")
    void tm06_4_01_shouldShortCircuitMissingParamsAndFilterExactExcludedTables() {
        ObjectId connId = createMysql("PartialEdge_" + shortTag(), "Pwd#6401", null);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId), new Document("$set", new Document("schemaVersion", "sv-1")));
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, "PartialEdge", mysqlType, mysqlPdkHash, "sv-1", adminA.user());
        ObjectId t1 = seedTableMeta(seed, connId, dbMetaId, "t1", "sv-1", 1L, false, adminA.user());
        ObjectId t2 = seedTableMeta(seed, connId, dbMetaId, "t2", "sv-1", 1L, false, adminA.user());
        ObjectId t3 = seedTableMeta(seed, connId, dbMetaId, "t3", "sv-1", 1L, false, adminA.user());

        // 1. 各项缺参短路均返 count=0 且零写入
        long baseTs = System.currentTimeMillis();
        String validWhere = urlEncode("{\"_id\":\"" + connId.toHexString() + "\",\"schemaVersion\":\"sv-1\"}");
        List<String[]> invalidCalls = List.of(
                new String[]{urlEncode("{\"schemaVersion\":\"sv-1\"}"), toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "schemaVersion", "sv-2", "lastUpdate", baseTs)))},
                new String[]{urlEncode("{\"_id\":\"" + connId.toHexString() + "\"}"), toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "schemaVersion", "sv-2", "lastUpdate", baseTs)))},
                new String[]{validWhere, toJson(Map.of("noSet", Map.of()))},
                new String[]{validWhere, toJson(Map.of("$set", Map.of("schemaVersion", "sv-2", "lastUpdate", baseTs)))},
                new String[]{validWhere, toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "lastUpdate", baseTs)))},
                new String[]{validWhere, toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "schemaVersion", "sv-2")))}
        );
        for (String[] pair : invalidCalls) {
            JsonNode resp = parseJson(httpPostJson("/api/Connections/update-partial-schema/update?where=" + pair[0],
                    pair[1], agentHeaders(adminA.accessToken())).body());
            assertEquals(0L, resp.path("data").path("count").asLong(), "缺参必须短路返 0: " + resp);
        }
        assertEquals("sv-1", seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("schemaVersion"));

        // 2. filters="t1,t2" 排除 t1/t2，精确推进 t3 至 sv-2
        JsonNode filteredOk = parseJson(httpPostJson("/api/Connections/update-partial-schema/update?where=" + validWhere,
                toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "schemaVersion", "sv-2",
                        "lastUpdate", baseTs + 100L, "partialUpdateFilter", "t1,t2"))),
                agentHeaders(adminA.accessToken())).body());
        assertEquals(2L, filteredOk.path("data").path("count").asLong());
        assertAll("t1/t2 保持 sv-1，t3 推进至 sv-2",
                () -> assertEquals("sv-1", seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, t1).get("source", Document.class).getString("schemaVersion")),
                () -> assertEquals("sv-1", seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, t2).get("source", Document.class).getString("schemaVersion")),
                () -> assertEquals("sv-2", seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, t3).get("source", Document.class).getString("schemaVersion"))
        );

        // 3. 空串 filters="" 时 t3（版本已为 sv-2）推进到 sv-3（仅排除空串 ""，不误排真实表）
        String whereV2 = urlEncode("{\"_id\":\"" + connId.toHexString() + "\",\"schemaVersion\":\"sv-2\"}");
        JsonNode emptyFilterOk = parseJson(httpPostJson("/api/Connections/update-partial-schema/update?where=" + whereV2,
                toJson(Map.of("$set", Map.of("loadFieldsStatus", "finished", "schemaVersion", "sv-3",
                        "lastUpdate", baseTs + 200L, "partialUpdateFilter", ""))),
                agentHeaders(adminA.accessToken())).body());
        assertEquals(2L, emptyFilterOk.path("data").path("count").asLong());
        assertEquals("sv-3", seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, t3).get("source", Document.class).getString("schemaVersion"));
    }

    // ==================== TM-06.4-02 ====================

    @Test
    @DisplayName("TM-06.4-02 POST /api/Connections/load/part/tables/{id} 保留字段描述、不删他表与缺 database 模型 NPE 缺陷")
    void tm06_4_02_shouldPreserveFieldDescriptionKeepOtherTablesAndExposeMissingDatabaseModelNpe() {
        String connName = "PartTables_" + shortTag();
        ObjectId connId = createMysql(connName, "Pwd#6402", null);
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, connName, mysqlType, mysqlPdkHash, "v1", adminA.user());
        ObjectId existingOtherId = seedTableMeta(seed, connId, dbMetaId, "untouched_tbl", "v1", 10L, false, adminA.user());

        // 先通过 loadPartTables 写入目标表 orders 并给字段加上自定义 description
        String firstTablesJson = toJson(List.of(Map.of(
                "id", "orders", "name", "orders",
                "nameFieldMap", Map.of(
                        "id", Map.of("name", "id", "dataType", "BIGINT", "primaryKey", true, "primaryKeyPos", 1),
                        "title", Map.of("name", "title", "dataType", "VARCHAR(64)")))));
        assertEquals("ok", parseJson(httpPostJson("/api/Connections/load/part/tables/" + connId.toHexString(),
                firstTablesJson, agentHeaders(adminA.accessToken())).body()).path("code").asText());

        // 给 orders.title 写入人工描述，再次 partLoad 刷新 orders -> 描述必须被 setDescription 保留且 untouched_tbl 未软删
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).updateOne(
                new Document("source._id", connId.toHexString()).append("original_name", "orders").append("is_deleted", new Document("$ne", true)),
                new Document("$set", new Document("fields.$[f].description", "business-order-title")),
                new com.mongodb.client.model.UpdateOptions().arrayFilters(List.of(new Document("f.field_name", "title"))));

        String secondTablesJson = toJson(List.of(Map.of(
                "id", "orders", "name", "orders",
                "nameFieldMap", Map.of(
                        "id", Map.of("name", "id", "dataType", "BIGINT", "primaryKey", true, "primaryKeyPos", 1),
                        "title", Map.of("name", "title", "dataType", "VARCHAR(128)"),
                        "amount", Map.of("name", "amount", "dataType", "BIGINT")))));
        assertEquals("ok", parseJson(httpPostJson("/api/Connections/load/part/tables/" + connId.toHexString(),
                secondTablesJson, agentHeaders(adminA.accessToken())).body()).path("code").asText());

        Document refreshedOrders = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("source._id", connId.toHexString()).append("original_name", "orders").append("is_deleted", new Document("$ne", true)))
                .first();
        assertNotNull(refreshedOrders);
        String keptDesc = refreshedOrders.getList("fields", Document.class).stream()
                .filter(f -> "title".equals(f.getString("field_name")))
                .map(f -> f.getString("description"))
                .findFirst().orElse(null);
        assertAll("部分入库保留既有字段描述且不删他表",
                () -> assertEquals("business-order-title", keptDesc, "已有字段 description 必须经 setDescription 保留"),
                () -> assertFalse(Boolean.TRUE.equals(seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, existingOtherId).getBoolean("is_deleted")))
        );

        // 2. 不存在 database 模型时 -> DataSourceServiceImpl#getDatabaseModelId(L3051) NPE 缺陷
        ObjectId noDbMetaConn = createMysql("NoDbMeta_" + shortTag(), "Pwd#6402b", null);
        JsonNode missingDbResp = parseJson(httpPostJson("/api/Connections/load/part/tables/" + noDbMetaConn.toHexString(),
                firstTablesJson, agentHeaders(adminA.accessToken())).body());
        assertEquals("ok", missingDbResp.path("code").asText(), "缺 database 模型不应 NPE: " + missingDbResp);
    }

    // ==================== TM-06.4-03 ====================

    @Test
    @DisplayName("TM-06.4-03 update vs module/update 状态回执 testCount 差异与 LDP 存储表保护")
    void tm06_4_03_shouldDifferentiateTestCountBetweenUpdateAndModuleUpdateAndProtectLdpTables() {
        String connName = "LdpProtect_" + shortTag();
        ObjectId connId = createMysql(connName, "Pwd#6403", null);
        ObjectId otherSrcId = createMysql("LdpSrc_" + shortTag(), "Pwd#6403s", null);
        long oldLastUpd = System.currentTimeMillis() - 60_000L;
        long newLastUpd = System.currentTimeMillis();
        ObjectId dbMetaId = seedDatabaseMeta(seed, connId, connName, mysqlType, mysqlPdkHash, "v1", adminA.user());
        ObjectId ldpTblId = seedTableMeta(seed, connId, dbMetaId, "fdm_orders", "v1", oldLastUpd, false, adminA.user());
        ObjectId normalOldTblId = seedTableMeta(seed, connId, dbMetaId, "normal_stale", "v1", oldLastUpd, false, adminA.user());

        // 配置 LiveDataPlatform 将 connId 设为 FDM 存储连接（快照既有集合防止预置记录干扰 findOne(new Query(), user)）
        List<Document> previousLdpDocs = new java.util.ArrayList<>();
        mongoTemplate.getCollection(COLL_LIVE_DATA_PLATFORM).find().into(previousLdpDocs);
        mongoTemplate.getCollection(COLL_LIVE_DATA_PLATFORM).deleteMany(new Document());
        try {
            mongoTemplate.getCollection(COLL_LIVE_DATA_PLATFORM).insertOne(new Document("_id", new ObjectId())
                    .append("fdmStorageConnectionId", connId.toHexString())
                    .append("mdmStorageConnectionId", new ObjectId().toHexString())
                    .append("user_id", adminA.user().getUserId())
                    .append("customId", adminA.tenantId()));
            seed.seedTask(new Document()
                    .append("name", "fdm-task-" + shortTag())
                    .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                    .append("ldpType", TaskDto.LDP_TYPE_FDM)
                    .append("status", TaskDto.STATUS_STOP)
                    .append("dag", new Document("nodes", List.of(
                            new Document("id", "s").append("type", "database").append("connectionId", otherSrcId.toHexString())
                                    .append("tableNames", List.of("fdm_orders")),
                            new Document("id", "t").append("type", "database").append("connectionId", connId.toHexString())
                                    .append("syncObjects", List.of(new Document("type", "table").append("objectNames", List.of("fdm_orders"))))
                    )).append("edges", List.of(new Document("source", "s").append("target", "t"))))
                    .append("user_id", adminA.user().getUserId())
                    .append("customId", adminA.tenantId()));

            String where = urlEncode("{\"_id\":\"" + connId.toHexString() + "\"}");

            // 1. POST /update 两次 invalid -> testCount 累加为 2
            String invalidReq = toJson(Map.of("$set", Map.of("status", DataSourceEntity.STATUS_INVALID)));
            httpPostJson("/api/Connections/update?where=" + where, invalidReq, agentHeaders(adminA.accessToken()));
            httpPostJson("/api/Connections/update?where=" + where, invalidReq, agentHeaders(adminA.accessToken()));
            assertEquals(2, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getInteger("testCount"),
                    "POST /update 连续 invalid 必须 inc 累加 testCount");

            // 2. POST /module/update 置 invalid -> 直接 set(testCount, 1) 而非累加（从 2 变为 1！）
            httpPostJson("/api/Connections/module/update?where=" + where, invalidReq, agentHeaders(adminA.accessToken()));
            assertEquals(1, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getInteger("testCount"),
                    "POST /module/update 非 ready 直接 set(testCount, 1)");

            // 3. POST /update 置 ready + schema.tables + lastUpdate -> testCount 清零，normal_stale 软删，LDP 表 fdm_orders 保留不软删
            Map<String, Object> tapTable = Map.of("id", "new_t", "name", "new_t", "nameFieldMap",
                    Map.of("id", Map.of("name", "id", "dataType", "BIGINT", "primaryKey", true, "primaryKeyPos", 1)));
            httpPostJson("/api/Connections/update?where=" + where,
                    toJson(Map.of("$set", Map.of(
                            "status", DataSourceEntity.STATUS_READY,
                            "loadFieldsStatus", "finished",
                            "lastUpdate", newLastUpd,
                            "schema.tables", List.of(tapTable)))),
                    agentHeaders(adminA.accessToken()));

            assertAll("ready 清零 testCount 与 LDP 归属表保护",
                    () -> assertEquals(0, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getInteger("testCount")),
                    () -> assertFalse(Boolean.TRUE.equals(seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, ldpTblId).getBoolean("is_deleted")),
                            "LDP 归属表 fdm_orders 必须保留不被 deleteModels 软删"),
                    () -> assertEquals(Boolean.TRUE, seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, normalOldTblId).getBoolean("is_deleted"),
                            "非 LDP 旧表 normal_stale 应被软删")
            );
        } finally {
            mongoTemplate.getCollection(COLL_LIVE_DATA_PLATFORM).deleteMany(new Document());
            if (!previousLdpDocs.isEmpty()) {
                mongoTemplate.getCollection(COLL_LIVE_DATA_PLATFORM).insertMany(previousLdpDocs);
            }
        }
    }

    // ==================== TM-06.4-04 ====================

    @Test
    @DisplayName("TM-06.4-04 ConnectionRecoveryStatusSchedule 超时 testing 连接状态自愈与跳过边界")
    void tm06_4_04_shouldRecoverTimedOutTestingConnectionsWithoutModifyingLastUpdatedAndSkipRecentOrOrphanUsers() {
        long now = System.currentTimeMillis();
        Date fixedLastUpd = new Date(now - 3600_000L);

        ObjectId expiredWithLastReady = createMysql("RecReady_" + shortTag(), "p", null);
        ObjectId expiredNullLast = createMysql("RecNull_" + shortTag(), "p", null);
        ObjectId freshTesting = createMysql("RecFresh_" + shortTag(), "p", null);
        ObjectId orphanUserConn = new ObjectId();

        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", expiredWithLastReady),
                new Document("$set", new Document("status", "testing").append("lastStatus", "ready")
                        .append("testTime", now - 120_000L).append("last_updated", fixedLastUpd)));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", expiredNullLast),
                new Document("$set", new Document("status", "testing").append("lastStatus", null)
                        .append("testTime", now - 120_000L).append("last_updated", fixedLastUpd)));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", freshTesting),
                new Document("$set", new Document("status", "testing").append("lastStatus", "ready")
                        .append("testTime", now - 20_000L).append("last_updated", fixedLastUpd)));
        seed.seedRawBson(TmTestData.COLL_CONNECTIONS, new Document("_id", orphanUserConn)
                .append("name", "RecOrphan_" + shortTag())
                .append("status", "testing")
                .append("lastStatus", "ready")
                .append("testTime", now - 120_000L)
                .append("user_id", new ObjectId().toHexString())
                .append("customId", adminA.tenantId())
                .append("last_updated", fixedLastUpd));

        seed.clearScheduleLock("connection_recovery_status_lock");
        recoveryStatusSchedule.recoveryStatus();

        Document afterReady = seed.findDocById(TmTestData.COLL_CONNECTIONS, expiredWithLastReady);
        Document afterNull = seed.findDocById(TmTestData.COLL_CONNECTIONS, expiredNullLast);
        Document afterFresh = seed.findDocById(TmTestData.COLL_CONNECTIONS, freshTesting);
        Document afterOrphan = seed.findDocById(TmTestData.COLL_CONNECTIONS, orphanUserConn);

        assertAll("testing 超时自愈行为矩阵",
                () -> assertEquals("ready", afterReady.getString("status")),
                () -> assertTrue(afterReady.getLong("testTime") >= now - 5_000L),
                () -> assertEquals(fixedLastUpd, afterReady.getDate("last_updated"), "updateByIdNotChangeLast 绝不改 last_updated"),
                () -> assertEquals("invalid", afterNull.getString("status"), "lastStatus=null 必须回退 invalid"),
                () -> assertEquals(fixedLastUpd, afterNull.getDate("last_updated")),
                () -> assertEquals("testing", afterFresh.getString("status"), "90s 内测试中连接不得被恢复"),
                () -> assertEquals("testing", afterOrphan.getString("status"), "用户不存在连接应跳过")
        );
    }

    // ==================== TM-06.4-05 ====================

    @Test
    @DisplayName("TM-06.4-05 PATCH /{id} 进入 testing/loading 权限降级、不改时间、lastStatus 快照与关停心跳")
    void tm06_4_05_shouldKeepLastUpdatedProtectLastStatusSnapshotAndDeleteHeartbeatOnFalse() {
        String connName = "TestingSnap_" + shortTag();
        ObjectId connId = createMysql(connName, "p", null);
        Date fixedLastUpd = new Date(System.currentTimeMillis() - 7200_000L);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("status", "ready").append("last_updated", fixedLastUpd)));

        // 播种心跳任务
        ObjectId hbId = seed.seedTask(new Document()
                .append("name", "hb-6405-" + shortTag())
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("status", TaskDto.STATUS_STOP)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", "h1").append("type", "table").append("connectionId", connId.toHexString())
                )).append("edges", List.of()))
                .append("user_id", adminA.user().getUserId())
                .append("customId", adminA.tenantId()));

        // 1. 首次从 ready -> testing：记录 lastStatus=ready，且不改 last_updated
        Map<String, Object> toTesting = Map.of("name", connName, "status", "testing");
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(toTesting), browserHeaders(browserTokenA)).body()).path("code").asText());
        Document afterFirst = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertAll("ready -> testing 快照与不改时间",
                () -> assertEquals("testing", afterFirst.getString("status")),
                () -> assertEquals("ready", afterFirst.getString("lastStatus")),
                () -> assertEquals(fixedLastUpd, afterFirst.getDate("last_updated"))
        );

        // 2. 已处于 testing 重复提交 testing：不得把 lastStatus 覆写为 testing
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(toTesting), browserHeaders(browserTokenA)).body()).path("code").asText());
        assertEquals("ready", seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getString("lastStatus"),
                "重复提交 testing 绝不能覆写原 lastStatus=ready");

        // 3. loadFieldsStatus=loading 同样不改 last_updated（Enterprise 模式下仅 View 权限亦可放行）
        String viewHeadersToken = browserTokenA;
        if (isEnterpriseRuntime()) {
            MultiTenantAuthFixture.Identity viewer = auth.userWithPermissions(adminA.tenantId(), "v2_datasource_menu");
            viewHeadersToken = seedBrowserToken(seed, viewer.user());
        }
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(Map.of("name", connName, "loadFieldsStatus", "loading")),
                browserHeaders(viewHeadersToken)).body()).path("code").asText());
        assertEquals(fixedLastUpd, seed.findDocById(TmTestData.COLL_CONNECTIONS, connId).getDate("last_updated"));

        // 4. heartbeatEnable=false 联动删除心跳任务
        assertEquals("ok", parseJson(httpPatchJson("/api/Connections/" + connId.toHexString(),
                toJson(Map.of("name", connName, "heartbeatEnable", false)),
                browserHeaders(browserTokenA)).body()).path("code").asText());
        Document hbAfter = seed.findTaskDoc(hbId);
        assertTrue(hbAfter == null || Boolean.TRUE.equals(hbAfter.getBoolean("is_deleted")),
                "heartbeatEnable=false 必须联动删除心跳任务: " + hbAfter);
    }

    // ==================== TM-06.4-06 ====================

    @Test
    @DisplayName("TM-06.4-06 TestConnectionHandler WS 测连回填 SSL/Mongo URI 凭据与非法/跨租户/缺密拒发 MQ")
    void tm06_4_06_shouldRestoreSslAndMongoCredentialsForAgentOnlyAndBlockUnauthorizedOrMissingSecret() throws Exception {
        String agentId = "eng-6406-" + shortTag();
        seed.seedOnlineWorker(agentId, adminA.user());

        String rawUri = "mongodb://u6406:RealMongoPass6406@10.4.6.1:27017/db6406";
        String rawSslKey = "REAL-SSL-KEY-6406";
        String rawSslPass = "REAL-SSL-PASS-6406";
        ObjectId mongoId = createMongo("WsCreds_" + shortTag(), rawUri, rawSslKey, rawSslPass, agentId);
        ObjectId noSslConnId = createMysql("WsNoSsl_" + shortTag(), "p", agentId);
        ObjectId otherTenantConn = seed.seedConnection("WsTenantB_" + shortTag(), mongoType, mongoPdkHash,
                Map.of("uri", "mongodb://b:BPass@10.0.0.1/b"), adminB.user());

        try (MinimalEngineClient engine = connectAgent(agentId, adminA);
             MinimalEngineClient browserWs = connectBrowserWs("ui-6406-" + shortTag(), adminA)) {
            // 1. 携带掩码 SSL 与掩码 Mongo URI -> TM 回填明文仅发往目标 Agent
            Map<String, Object> validReq = new LinkedHashMap<>();
            validReq.put("id", mongoId.toHexString());
            validReq.put("database_type", mongoType);
            validReq.put("database_uri", "mongodb://u6406:*********@10.4.6.1:27017/db6406");
            validReq.put("sslKey", "******");
            validReq.put("sslPass", "******");
            validReq.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            validReq.put("accessNodeProcessId", agentId);
            validReq.put("config", new LinkedHashMap<>(Map.of(
                    "uri", "mongodb://u6406:******@10.4.6.1:27017/db6406",
                    "tls", Map.of("sslKey", "******", "sslPass", "******"))));

            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", validReq)));
            String engineMsg = engine.awaitMessage(m -> m.contains(mongoId.toHexString()) && m.contains(rawSslKey),
                    Duration.ofSeconds(10));
            JsonNode forwarded = parseJson(engineMsg).path("data");
            assertAll("Agent 收到完整回填明文 SSL 与 Mongo URI",
                    () -> assertEquals(rawUri, forwarded.path("database_uri").asText()),
                    () -> assertEquals(rawUri, forwarded.path("config").path("uri").asText()),
                    () -> assertEquals(rawSslKey, forwarded.path("sslKey").asText()),
                    () -> assertEquals(rawSslPass, forwarded.path("sslPass").asText()),
                    () -> assertEquals(rawSslKey, forwarded.path("config").path("tls").path("sslKey").asText())
            );
            int engineMsgCountAfterValid = engine.receivedMessages().size();

            // 2. 非法 id + 掩码 -> 直接回推前端 invalid，绝不发给引擎
            Map<String, Object> invalidIdReq = Map.of("id", "bad-oid", "database_type", mongoType, "sslKey", "******");
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", invalidIdReq)));
            String invalidIdReply = browserWs.awaitMessage(m -> m.contains("Invalid connection ID"), Duration.ofSeconds(10));
            assertTrue(invalidIdReply.contains("\"invalid\""));

            // 3. 跨租户连接 + 掩码 -> 直接回推前端 Connection info not found，绝不发给引擎
            Map<String, Object> crossReq = new LinkedHashMap<>();
            crossReq.put("id", otherTenantConn.toHexString());
            crossReq.put("database_type", mongoType);
            crossReq.put("config", Map.of("uri", "mongodb://b:******@10.0.0.1/b"));
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", crossReq)));
            String crossReply = browserWs.awaitMessage(m -> m.contains(otherTenantConn.toHexString()) && m.contains("Connection info not found"),
                    Duration.ofSeconds(10));
            assertTrue(crossReply.contains("\"invalid\""));

            // 4. 库中缺失对应 SSL 凭据却传掩码 -> 直接回推 Stored SSL credential is unavailable，绝不发给引擎
            Map<String, Object> missingSecretReq = new LinkedHashMap<>();
            missingSecretReq.put("id", noSslConnId.toHexString());
            missingSecretReq.put("database_type", mysqlType);
            missingSecretReq.put("sslKey", "******");
            missingSecretReq.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            missingSecretReq.put("accessNodeProcessId", agentId);
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", missingSecretReq)));
            String missingSecretReply = browserWs.awaitMessage(m -> m.contains(noSslConnId.toHexString()) && m.contains("Stored SSL credential is unavailable"),
                    Duration.ofSeconds(10));
            assertTrue(missingSecretReply.contains("\"invalid\""));

            assertEquals(engineMsgCountAfterValid, engine.receivedMessages().size(),
                    "非法/跨租户/缺凭据请求绝不得向 Agent 发送任何消息");
        }
    }

    // ==================== TM-06.4-07 ====================

    @Test
    @DisplayName("TM-06.4-07 TestConnectionHandler 组内 priorityProcessId 优先路由与不可用 Agent 错误文案被覆写缺陷")
    void tm06_4_07_shouldRouteToPriorityEngineAndExposeUnavailableAgentErrorOverwriteBug() throws Exception {
        String engA = "eng-grp-a-" + shortTag();
        String engPriority = "eng-grp-prio-" + shortTag();
        seed.seedOnlineWorker(engA, adminA.user());
        seed.seedOnlineWorker(engPriority, adminA.user());
        String grpId = "grp-6407-" + shortTag();
        seedAgentGroup(seed, grpId, "Grp6407", List.of(engA, engPriority), adminA.user());
        ObjectId connId = createMysql("GrpRoute_" + shortTag(), "p", null);

        try (MinimalEngineClient clientA = connectAgent(engA, adminA);
             MinimalEngineClient clientPrio = connectAgent(engPriority, adminA);
             MinimalEngineClient browserWs = connectBrowserWs("ui-6407-" + shortTag(), adminA)) {
            // 1. 组分配 + priorityProcessId 在线 -> 精确路由到优先引擎
            Map<String, Object> prioReq = new LinkedHashMap<>();
            prioReq.put("id", connId.toHexString());
            prioReq.put("database_type", mysqlType);
            prioReq.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
            prioReq.put("accessNodeProcessId", grpId);
            prioReq.put("priorityProcessId", engPriority);
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", prioReq)));

            String prioMsg = clientPrio.awaitMessage(m -> m.contains(connId.toHexString()), Duration.ofSeconds(10));
            assertTrue(prioMsg.contains("testConnection"));
            assertTrue(clientA.receivedMessages().stream().noneMatch(m -> m.contains(connId.toHexString())),
                    "非优先引擎不应收到该测连消息");

            // 2. 指定不可用 Agent -> 实测 L216-220 缺 return 致 availableAgents.get(0) 抛越界被吞，文案被 L232 覆写
            String offlineId = "offline-6407-" + shortTag();
            Map<String, Object> offlineReq = new LinkedHashMap<>();
            offlineReq.put("id", connId.toHexString());
            offlineReq.put("database_type", mysqlType);
            offlineReq.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            offlineReq.put("accessNodeProcessId", offlineId);
            offlineReq.put("msg", "");
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", offlineReq)));

            String reply = browserWs.awaitMessage(m -> m.contains("testConnectionResult") && m.contains("receiver is blank"),
                    Duration.ofSeconds(10));
            String failMsg = parseJson(reply).path("data").path("result").path("response_body")
                    .path("validate_details").get(0).path("fail_message").asText();
            assertEquals("Worker " + offlineId + " not available, receiver is blank", failMsg);
        }
    }

    // ==================== TM-06.4-08 ====================

    @Test
    @DisplayName("TM-06.4-08 TestConnectionHandler platformInfo agentTags 拼装与 Boolean 键误查 0 缺陷")
    void tm06_4_08_shouldAssemblePlatformAgentTagsAndExposeBooleanKeyZeroLookupNpeBug() throws Exception {
        String engId = "eng-6408-" + shortTag();
        seed.seedOnlineWorker(engId, adminA.user());
        ObjectId connId = createMysql("PlatTag_" + shortTag(), "p", engId);

        try (MinimalEngineClient engine = connectAgent(engId, adminA);
             MinimalEngineClient browserWs = connectBrowserWs("ui-6408-" + shortTag(), adminA)) {
            // 1. region/zone/agentType 非空 -> 准确拼入下发给引擎的 agentTags
            Map<String, Object> reqNormal = new LinkedHashMap<>();
            reqNormal.put("id", connId.toHexString());
            reqNormal.put("database_type", mysqlType);
            reqNormal.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            reqNormal.put("accessNodeProcessId", engId);
            reqNormal.put("platformInfo", Map.of("region", "cn-east", "zone", "az-1", "agentType", "local"));
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", reqNormal)));

            String normalMsg = engine.awaitMessage(m -> m.contains("cn-east"), Duration.ofSeconds(10));
            JsonNode tagsNode = parseJson(normalMsg).path("data").path("agentTags");
            List<String> tags = new java.util.ArrayList<>();
            tagsNode.forEach(n -> tags.add(n.asText()));
            assertTrue(tags.containsAll(List.of("cn-east", "az-1", "local")), "agentTags 必须包含 region/zone/agentType: " + tags);

            // 2. bidirectional=true 且 isThrough=false 不得添加 internet 标签
            String nonThroughMarker = "bidir-only-" + shortTag();
            Map<String, Object> reqBidirOnly = new LinkedHashMap<>();
            reqBidirOnly.put("id", connId.toHexString());
            reqBidirOnly.put("name", nonThroughMarker);
            reqBidirOnly.put("database_type", mysqlType);
            reqBidirOnly.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            reqBidirOnly.put("accessNodeProcessId", engId);
            reqBidirOnly.put("platformInfo", Map.of("region", "eu-west", "bidirectional", true, "isThrough", false));
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", reqBidirOnly)));

            String bidirMsg = engine.awaitMessage(m -> m.contains(nonThroughMarker), Duration.ofSeconds(3));
            List<String> bidirTags = new java.util.ArrayList<>();
            parseJson(bidirMsg).path("data").path("agentTags").forEach(n -> bidirTags.add(n.asText()));
            assertEquals(List.of("eu-west"), bidirTags, "bidirectional=true 且 isThrough=false 不应附加 internet: " + bidirTags);

            // 3. bidirectional=true 且 isThrough=true 只能添加一个 internet 标签
            String marker = "bool-bug-" + shortTag();
            Map<String, Object> reqBool = new LinkedHashMap<>();
            reqBool.put("id", connId.toHexString());
            reqBool.put("name", marker);
            reqBool.put("database_type", mysqlType);
            reqBool.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            reqBool.put("accessNodeProcessId", engId);
            reqBool.put("platformInfo", Map.of("region", "us-west", "bidirectional", true, "isThrough", true));
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", reqBool)));

            String boolMsg = engine.awaitMessage(m -> m.contains(marker), Duration.ofSeconds(3));
            List<String> boolTags = new java.util.ArrayList<>();
            parseJson(boolMsg).path("data").path("agentTags").forEach(n -> boolTags.add(n.asText()));
            assertEquals(2, boolTags.size(), "agentTags 应仅含 region 和 1 个 internet: " + boolTags);
            assertTrue(boolTags.containsAll(List.of("us-west", "internet")), "应包含 us-west 与 internet: " + boolTags);
        }
    }

    // ==================== TM-06.4-09 ====================

    @Test
    @DisplayName("TM-06.4-09 TestConnectionHandler 传统 Mongo constructURI 组装（特殊字符编码）与 justTest=true 兜底")
    void tm06_4_09_shouldConstructEncodedMongoUriAndFallbackToStoredUriOnJustTest() throws Exception {
        String engId = "eng-6409-" + shortTag();
        seed.seedOnlineWorker(engId, adminA.user());

        try (MinimalEngineClient engine = connectAgent(engId, adminA);
             MinimalEngineClient browserWs = connectBrowserWs("ui-6409-" + shortTag(), adminA)) {
            // 1. 传统字段构造 Mongo URI（含特殊字符编码）+ 加密 database_password 并移除 plain_password
            String marker = "construct-" + shortTag();
            Map<String, Object> legacyReq = new LinkedHashMap<>();
            legacyReq.put("name", marker);
            legacyReq.put("database_type", "mongodb");
            legacyReq.put("isUrl", false);
            legacyReq.put("database_username", "u/a+1");
            legacyReq.put("plain_password", "p@ss#2");
            legacyReq.put("database_host", "10.4.9.1:27017");
            legacyReq.put("database_name", "legacy_db");
            legacyReq.put("additionalString", "authSource=admin");
            legacyReq.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            legacyReq.put("accessNodeProcessId", engId);

            // 注意：未传 id 时 handleData 先 constructURI(data)（此时还没有 database_password，若从 database_password 解密则仅在已有连接分支先设密文）；
            // 为走完整 constructURI 带用户名密码编码路径，这里使用已有连接 ID 且提交新 plain_password
            ObjectId connId = createMongo("LegacyMongo_" + shortTag(), "mongodb://old:old@10.4.9.9:27017/olddb", null, null, engId);
            legacyReq.put("id", connId.toHexString());
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", legacyReq)));

            String msg1 = engine.awaitMessage(m -> m.contains(marker), Duration.ofSeconds(10));
            JsonNode d1 = parseJson(msg1).path("data");
            assertAll("constructURI 编码组装与加密清理",
                    () -> assertEquals("mongodb://u%2Fa%2B1:p%40ss%232@10.4.9.1:27017/legacy_db?authSource=admin", d1.path("database_uri").asText()),
                    () -> assertEquals(AES256Util.Aes256Encode("p@ss#2"), d1.path("database_password").asText()),
                    () -> assertTrue(d1.path("plain_password").isMissingNode() || d1.path("plain_password").isNull())
            );

            // 2. justTest=true 直接沿用库内 database_uri 下发
            String justMarker = "justTest-" + shortTag();
            Map<String, Object> justReq = new LinkedHashMap<>();
            justReq.put("id", connId.toHexString());
            justReq.put("name", justMarker);
            justReq.put("database_type", "mongodb");
            justReq.put("justTest", true);
            justReq.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            justReq.put("accessNodeProcessId", engId);
            browserWs.sendText(toJson(Map.of("type", "testConnection", "data", justReq)));

            String msg2 = engine.awaitMessage(m -> m.contains(justMarker), Duration.ofSeconds(10));
            assertEquals("mongodb://old:old@10.4.9.9:27017/olddb", parseJson(msg2).path("data").path("database_uri").asText());
        }
    }

    // ==================== TM-06.4-10 ====================

    @Test
    @DisplayName("TM-06.4-10 DataSourceSchedule#timedReloadSchema 与 LoadSchemaScheduleUtil 全局/连接级调度分发")
    void tm06_4_10_shouldDispatchTimedReloadSchemaRespectingFalseDefaultAndInterval() throws Exception {
        String engId = "eng-6410-" + shortTag();
        seed.seedOnlineWorker(engId, adminA.user());
        int currentHour = LocalDateTime.now().getHour();
        String hourStr = currentHour + ":00";

        seed.upsertSetting("Connections", "connection_schema_update_hour", hourStr);
        seed.upsertSetting("Connections", "connection_schema_update_interval", "1");
        dataSourceSchedule.loadSettings();

        // 连接 1：schemaUpdateHour=FALSE -> 跳过
        ObjectId falseConn = createMysql("ReloadFalse_" + shortTag(), "p", engId);
        // 连接 2：schemaUpdateHour=DEFAULT 且距上次加载 >= 24h -> 命中全局 hour 触发下发
        ObjectId defaultDueConn = createMysql("ReloadDue_" + shortTag(), "p", engId);
        // 连接 3：schemaUpdateHour=DEFAULT 但刚加载过（< 24h） -> 跳过
        ObjectId defaultRecentConn = createMysql("ReloadRecent_" + shortTag(), "p", engId);

        Date twoDaysAgo = new Date(System.currentTimeMillis() - 48L * 3600 * 1000);
        Date oneHourAgo = new Date(System.currentTimeMillis() - 3600 * 1000);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", falseConn),
                new Document("$set", new Document("schemaUpdateHour", ScheduleTimeEnum.FALSE.getKey()).append("loadSchemaTime", twoDaysAgo)));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", defaultDueConn),
                new Document("$set", new Document("schemaUpdateHour", ScheduleTimeEnum.DEFAULT.getKey()).append("loadSchemaTime", twoDaysAgo)));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", defaultRecentConn),
                new Document("$set", new Document("schemaUpdateHour", ScheduleTimeEnum.DEFAULT.getKey()).append("loadSchemaTime", oneHourAgo)));

        try (MinimalEngineClient engine = connectAgent(engId, adminA)) {
            seed.clearScheduleLock("timedReloadSchema_lock");
            dataSourceSchedule.timedReloadSchema();

            String dueMsg = engine.awaitMessage(m -> m.contains(defaultDueConn.toHexString()) && m.contains("testConnection"),
                    Duration.ofSeconds(10));
            assertTrue(parseJson(dueMsg).path("data").path("updateSchema").asBoolean());
            assertAll("FALSE 与未到期连接不得下发",
                    () -> assertTrue(engine.receivedMessages().stream().noneMatch(m -> m.contains(falseConn.toHexString()))),
                    () -> assertTrue(engine.receivedMessages().stream().noneMatch(m -> m.contains(defaultRecentConn.toHexString())))
            );
        }
    }

    // ==================== TM-06.4-11 ====================

    @Test
    @DisplayName("TM-06.4-11 DataSourceSchedule#datasourceMonitor 首轮初始化、nextMonitorDate 推进与无 Agent 保护")
    void tm06_4_11_shouldInitFirstMonitorDateAdvanceWhenDueAndSkipSafelyWhenNoAgent() throws Exception {
        String engId = "eng-6411-" + shortTag();

        // 1. 首轮 nextMonitorDate == null：仅按默认 cron 计算并落库，不发 WS 消息
        ObjectId initConn = createMysql("MonInit_" + shortTag(), "p", engId);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", initConn),
                new Document("$set", new Document("status", "ready").append("dataSourceMonitor", true)).append("$unset", new Document("nextMonitorDate", "")));

        // 2. 到期但无可用 Agent：跳过不推进且无异常
        ObjectId noAgentConn = createMysql("MonNoAgent_" + shortTag(), "p", "missing-agent-" + shortTag());
        long pastDue = System.currentTimeMillis() - 120_000L;
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", noAgentConn),
                new Document("$set", new Document("status", "ready").append("dataSourceMonitor", true).append("nextMonitorDate", pastDue)));

        seed.seedOnlineWorker(engId, adminA.user());
        try (MinimalEngineClient engine = connectAgent(engId, adminA)) {
            seed.clearScheduleLock("startDatasourceCronMonitorLock");
            dataSourceSchedule.datasourceMonitor();

            Long initializedNext = seed.findDocById(TmTestData.COLL_CONNECTIONS, initConn).getLong("nextMonitorDate");
            assertNotNull(initializedNext, "首轮必须初始化并落库 nextMonitorDate");
            assertTrue(initializedNext > System.currentTimeMillis());
            assertTrue(engine.receivedMessages().stream().noneMatch(m -> m.contains(initConn.toHexString())),
                    "首轮初始化绝不发送 datasourceMonitor 消息");
            assertEquals(pastDue, seed.findDocById(TmTestData.COLL_CONNECTIONS, noAgentConn).getLong("nextMonitorDate"),
                    "无可用 Agent 时不得推进 nextMonitorDate");

            // 3. 将 initConn 拨回到期 -> 引擎实收 datasourceMonitor 且 nextMonitorDate 推进到未来
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", initConn),
                    new Document("$set", new Document("nextMonitorDate", pastDue)));
            seed.clearScheduleLock("startDatasourceCronMonitorLock");
            dataSourceSchedule.datasourceMonitor();

            String monMsg = engine.awaitMessage(m -> m.contains(initConn.toHexString()) && m.contains("datasourceMonitor"),
                    Duration.ofSeconds(10));
            assertEquals("datasourceMonitor", parseJson(monMsg).path("type").asText());
            Long advancedNext = seed.findDocById(TmTestData.COLL_CONNECTIONS, initConn).getLong("nextMonitorDate");
            assertTrue(advancedNext > System.currentTimeMillis(), "到期执行后必须推进 nextMonitorDate");
        }
    }

    // ==================== 辅助方法 ====================

    private MinimalEngineClient connectAgent(String agentId, MultiTenantAuthFixture.Identity owner) {
        MinimalEngineClient client = MinimalEngineClient.connect(
                MinimalEngineClient.ConnectOptions.forAgent(localPort, agentId)
                        .bearerToken(owner.accessToken()));
        awaitUntil(Duration.ofSeconds(5),
                () -> WebSocketManager.getSessionByUid(agentId) != null,
                "引擎 WS 会话注册超时: " + agentId);
        return client;
    }

    private MinimalEngineClient connectBrowserWs(String clientId, MultiTenantAuthFixture.Identity owner) {
        MinimalEngineClient client = MinimalEngineClient.connect(
                MinimalEngineClient.ConnectOptions.forAgent(localPort, clientId)
                        .bearerToken(owner.accessToken()));
        awaitUntil(Duration.ofSeconds(5),
                () -> WebSocketManager.getSessionByUid(clientId) != null,
                "前端 WS 会话注册超时: " + clientId);
        return client;
    }

    private ObjectId createMysql(String name, String password, String manualAgentId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mysqlType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mysqlPdkHash);
        body.put("connection_type", "source_target");
        body.put("config", new LinkedHashMap<>(Map.of("host", "10.4.0.1", "port", 3306, "database", "db", "user", "root", "password", password)));
        if (manualAgentId != null) {
            body.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            body.put("accessNodeProcessId", manualAgentId);
            body.put("accessNodeProcessIdList", List.of(manualAgentId));
        }
        JsonNode resp = parseJson(httpPostJson("/api/Connections", toJson(body), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建 MySQL 连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }

    private ObjectId createMongo(String name, String uri, String sslKey, String sslPass, String manualAgentId) {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("uri", uri);
        if (sslKey != null) {
            config.put("tls", new LinkedHashMap<>(Map.of("sslKey", sslKey, "sslPass", sslPass)));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("database_type", mongoType);
        body.put("pdkType", "pdk");
        body.put("pdkHash", mongoPdkHash);
        body.put("connection_type", "source_target");
        body.put("database_uri", uri);
        if (sslKey != null) {
            body.put("sslKey", sslKey);
            body.put("sslPass", sslPass);
        }
        body.put("config", config);
        if (manualAgentId != null) {
            body.put("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            body.put("accessNodeProcessId", manualAgentId);
            body.put("accessNodeProcessIdList", List.of(manualAgentId));
        }
        JsonNode resp = parseJson(httpPostJson("/api/Connections", toJson(body), browserHeaders(browserTokenA)).body());
        assertEquals("ok", resp.path("code").asText(), "创建 Mongo 连接失败: " + resp);
        return new ObjectId(resp.path("data").path("id").asText());
    }
}
