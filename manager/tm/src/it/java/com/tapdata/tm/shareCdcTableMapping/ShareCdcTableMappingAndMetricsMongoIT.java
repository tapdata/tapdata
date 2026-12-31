package com.tapdata.tm.shareCdcTableMapping;

import com.fasterxml.jackson.databind.JsonNode;
import com.mongodb.client.model.Indexes;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.LogCollecotrConnConfig;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.init.PatchType;
import com.tapdata.tm.init.PatchTypeEnums;
import com.tapdata.tm.init.PatchVersion;
import io.tapdata.utils.AppType;
import com.tapdata.tm.init.patches.daas.v3_3_5_Share_Cdc_Table_Mapping_Init;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.shareCdcTableMapping.entity.ShareCdcTableMappingEntity;
import com.tapdata.tm.shareCdcTableMapping.service.ShareCdcTableMappingService;
import com.tapdata.tm.shareCdcTableMapping.service.ShareCdcTableMappingServiceImpl;
import com.tapdata.tm.shareCdcTableMetrics.ShareCdcTableMetricsDto;
import com.tapdata.tm.shareCdcTableMetrics.entity.ShareCdcTableMetricsVo;
import com.tapdata.tm.shareCdcTableMetrics.service.ShareCdcTableMetricsServiceImpl;
import com.tapdata.tm.task.bean.LogCollectorVo;
import com.tapdata.tm.task.service.LogCollectorService;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.tapdata.tm.externalStorage.Stage8BTm09Support.COLL_SHARE_CDC_MAPPING;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.COLL_SHARE_CDC_METRICS;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.assertHttpOk;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.encodeQuery;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.shortTag;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.toJson;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("tm-l1")
@DisplayName("TM-09.3 共享挖掘表映射、升级补丁与表级指标（L1 真 Mongo）")
class ShareCdcTableMappingAndMetricsMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private ShareCdcTableMappingServiceImpl mappingService;

    @Autowired
    private ShareCdcTableMetricsServiceImpl metricsService;

    @Autowired
    private LogCollectorService logCollectorService;

    private MultiTenantAuthFixture.Identity adminId;
    private MultiTenantAuthFixture.Identity otherTenant;
    private final List<String> mappingConnIds = new ArrayList<>();
    private final List<String> metricsTaskIds = new ArrayList<>();
    private final List<ObjectId> extraTaskIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm093-a-" + shortTag());
        otherTenant = auth.regularUser("tm093-b-" + shortTag());
    }

    @AfterEach
    void tearDown() {
        if (!mappingConnIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                    .deleteMany(new Document("connectionId", new Document("$in", mappingConnIds)));
            mappingConnIds.clear();
        }
        if (!metricsTaskIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                    .deleteMany(new Document("taskId", new Document("$in", metricsTaskIds)));
            metricsTaskIds.clear();
        }
        if (!extraTaskIds.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_TASK)
                    .deleteMany(new Document("_id", new Document("$in", extraTaskIds)));
            extraTaskIds.clear();
        }
    }

    @Test
    @DisplayName("TM-09.3-01 共享挖掘表映射 REST CRUD、genSign 边界与跨租户隔离")
    void tm09_3_01_shouldSupportMappingCrudGenSignAndTenantIsolation() {
        ShareCdcTableMappingEntity badConn = new ShareCdcTableMappingEntity();
        badConn.setTableName("orders");
        assertThrows(IllegalArgumentException.class, badConn::genSign);
        ShareCdcTableMappingEntity badTable = new ShareCdcTableMappingEntity();
        badTable.setConnectionId("conn-1");
        assertThrows(IllegalArgumentException.class, badTable::genSign);
        ShareCdcTableMappingEntity good = new ShareCdcTableMappingEntity();
        good.setConnectionId("conn-1");
        good.setTableName("orders");
        assertEquals("conn-1_orders", good.genSign());

        String connId = new ObjectId().toHexString();
        mappingConnIds.add(connId);
        String sign = connId + "_orders";

        JsonNode created = assertHttpOk(httpPostJson("/api/ShareCdcTableMapping", toJson(Map.of(
                "connectionId", connId,
                "tableName", "orders",
                "shareCdcTaskId", new ObjectId().toHexString(),
                "sign", sign,
                "version", "v2",
                "externalStorageTableName", "ExternalStorage_SHARE_CDC_123")), adminId.bearerHeaders()),
                "创建表映射");
        String id = created.path("id").asText();

        assertAll("GET 分页/findOne/count/exists/HEAD 与落库校验",
                () -> assertEquals(1, assertHttpOk(httpGet("/api/ShareCdcTableMapping?filter="
                        + encodeQuery(toJson(Map.of("where", Map.of("sign", sign)))), adminId.bearerHeaders()), "find")
                        .path("items").size()),
                () -> assertEquals(id, assertHttpOk(httpGet("/api/ShareCdcTableMapping/findOne?filter="
                        + encodeQuery(toJson(Map.of("where", Map.of("sign", sign)))), adminId.bearerHeaders()), "findOne")
                        .path("id").asText()),
                () -> assertEquals(1L, assertHttpOk(httpGet("/api/ShareCdcTableMapping/count?where="
                        + encodeQuery(toJson(Map.of("sign", sign))), adminId.bearerHeaders()), "count")
                        .path("count").asLong()),
                () -> assertTrue(assertHttpOk(httpGet("/api/ShareCdcTableMapping/" + id + "/exists",
                        adminId.bearerHeaders()), "exists").path("exists").asBoolean(false)),
                () -> assertEquals(200, httpRequest("HEAD", "/api/ShareCdcTableMapping/" + id, null,
                        adminId.bearerHeaders()).statusCode()));

        assertAll("跨租户查/改/删隔离",
                () -> assertEquals(0L, assertHttpOk(httpGet("/api/ShareCdcTableMapping/count?where="
                        + encodeQuery(toJson(Map.of("sign", sign))), otherTenant.bearerHeaders()), "跨租户 count")
                        .path("count").asLong()),
                () -> {
                    JsonNode crossFindOne = assertHttpOk(httpGet("/api/ShareCdcTableMapping/findOne?filter="
                            + encodeQuery(toJson(Map.of("where", Map.of("sign", sign)))), otherTenant.bearerHeaders()), "跨租户 findOne");
                    assertTrue(crossFindOne.isNull() || crossFindOne.isMissingNode());
                },
                () -> assertEquals(0L, assertHttpOk(httpPostJson("/api/ShareCdcTableMapping/update?where="
                                + encodeQuery(toJson(Map.of("_id", id))),
                        toJson(Map.of("version", "hacked")), otherTenant.bearerHeaders()), "跨租户 update")
                        .path("count").asLong()),
                () -> {
                    httpRequest("DELETE", "/api/ShareCdcTableMapping/" + id, null, otherTenant.bearerHeaders());
                    Document raw = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                            .find(new Document("_id", new ObjectId(id))).first();
                    assertNotNull(raw);
                    assertEquals("v2", raw.getString("version"));
                });

        assertHttpOk(httpPatchJson("/api/ShareCdcTableMapping/" + id,
                toJson(Map.of("connectionId", connId, "tableName", "orders", "sign", sign, "version", "v3")),
                adminId.bearerHeaders()), "更新表映射");
        assertEquals("v3", mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("_id", new ObjectId(id))).first().getString("version"));

        assertHttpOk(httpRequest("DELETE", "/api/ShareCdcTableMapping/" + id, null, adminId.bearerHeaders()), "删除表映射");
        assertNull(mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("_id", new ObjectId(id))).first());
    }

    @Test
    @DisplayName("TM-09.3-02 挖掘任务新建与增量扩表生成 V2 表映射、命名空间哈希及 >1000 批 upsert")
    void tm09_3_02_shouldGenerateV2MappingsWithNamespaceHashAndBatchUpsert() {
        ObjectId connNsId = seed.seedConnection(seed.uniqueName("ns-conn"), "Oracle", "oracle", Map.of(), adminId.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connNsId), new Document("$set", new Document("namespace", List.of("ORCL", "HR"))));
        ObjectId connNoNsId = seed.seedConnection(seed.uniqueName("no-ns-conn"), "Mysql", "mysql", Map.of(), adminId.user());
        mappingConnIds.add(connNsId.toHexString());
        mappingConnIds.add(connNoNsId.toHexString());

        List<String> bulkTables = IntStream.range(0, 1005).mapToObj(i -> "tbl_" + i).toList();
        ObjectId taskId = new ObjectId();
        TaskDto newV2Task = buildLogCollectorTask(taskId, "lc-v2", connNsId.toHexString(), bulkTables, true);
        mappingService.genShareCdcTableMappingsByLogCollectorTask(newV2Task, true, adminId.user());

        long bulkCount = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .countDocuments(new Document("connectionId", connNsId.toHexString()));
        Document sampleNs = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("sign", connNsId.toHexString() + "_tbl_0")).first();
        String expectedNsName = ShareCdcTableMappingService.SHARE_CDC_KEY_PREFIX
                + String.join("_", connNsId.toHexString(), "ORCL.HR.tbl_0").hashCode();
        assertAll("新结构批量 >1000 生成 V2 与命名空间哈希",
                () -> assertEquals(1005L, bulkCount),
                () -> assertNotNull(sampleNs),
                () -> assertEquals("v2", sampleNs.getString("version")),
                () -> assertEquals(expectedNsName, sampleNs.getString("externalStorageTableName")));

        ObjectId legacyTaskId = new ObjectId();
        extraTaskIds.add(legacyTaskId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", legacyTaskId)
                .append("name", "lc-legacy")
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(new Document("id", "lc-1")
                        .append("type", "logCollector")
                        .append("connectionIds", List.of(connNoNsId.toHexString()))
                        .append("tableNames", List.of("t_old", "t_keep_v1"))))
                        .append("edges", List.of())));
        mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING).insertOne(new Document("_id", new ObjectId())
                .append("connectionId", connNoNsId.toHexString())
                .append("tableName", "t_keep_v1")
                .append("sign", connNoNsId.toHexString() + "_t_keep_v1")
                .append("version", "v1")
                .append("externalStorageTableName", "keep-original-v1"));

        TaskDto expandedLegacyTask = buildLogCollectorTask(legacyTaskId, "lc-legacy", connNoNsId.toHexString(),
                List.of("t_old", "t_keep_v1", "t_added"), false);
        mappingService.genShareCdcTableMappingsByLogCollectorTask(expandedLegacyTask, false, adminId.user());

        Document addedDoc = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("sign", connNoNsId.toHexString() + "_t_added")).first();
        Document skippedOldDoc = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("sign", connNoNsId.toHexString() + "_t_old")).first();
        Document keepV1Doc = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("sign", connNoNsId.toHexString() + "_t_keep_v1")).first();
        String expectedNoNsName = ShareCdcTableMappingService.SHARE_CDC_KEY_PREFIX
                + String.join("_", connNoNsId.toHexString(), "t_added").hashCode();
        assertAll("旧结构增量差集与跳过存量",
                () -> assertNotNull(addedDoc),
                () -> assertEquals("v2", addedDoc.getString("version")),
                () -> assertEquals(expectedNoNsName, addedDoc.getString("externalStorageTableName")),
                () -> assertNull(skippedOldDoc),
                () -> assertEquals("v1", keepV1Doc.getString("version")),
                () -> assertEquals("keep-original-v1", keepV1Doc.getString("externalStorageTableName")));

        TaskDto withExistingV1 = buildLogCollectorTask(legacyTaskId, "lc-legacy", connNoNsId.toHexString(),
                List.of("t_keep_v1"), true);
        mappingService.genShareCdcTableMappingsByLogCollectorTask(withExistingV1, true, adminId.user());
        assertEquals("v1", mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("sign", connNoNsId.toHexString() + "_t_keep_v1")).first().getString("version"));
    }

    @Test
    @DisplayName("TM-09.3-03 存量升级补丁 v3_3_5 初始化索引、筛选挖掘任务与幂等重跑")
    void tm09_3_03_shouldInitIndexesGenerateV1MappingsAndBeIdempotent() {
        ObjectId connId = seed.seedConnection(seed.uniqueName("patch-conn"), "Mysql", "mysql", Map.of(), adminId.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId), new Document("$set", new Document("namespace", List.of("db1"))));
        mappingConnIds.add(connId.toHexString());

        ObjectId validTask = seedLogTaskForPatch(seed.uniqueName("lc-valid"), false, true, connId.toHexString(), List.of("p1", "p2"));
        ObjectId deletedTask = seedLogTaskForPatch(seed.uniqueName("lc-deleted"), true, true, connId.toHexString(), List.of("p_del"));
        ObjectId noLcNodeTask = seedLogTaskForPatch(seed.uniqueName("lc-nonode"), false, false, connId.toHexString(), List.of("p_no_node"));
        extraTaskIds.addAll(List.of(validTask, deletedTask, noLcNodeTask));

        v3_3_5_Share_Cdc_Table_Mapping_Init patch = new v3_3_5_Share_Cdc_Table_Mapping_Init(
                new PatchType(AppType.DAAS, PatchTypeEnums.Script), PatchVersion.valueOf("3.3-5"));
        patch.run();
        long countAfterFirst = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .countDocuments(new Document("connectionId", connId.toHexString()));
        patch.run();
        long countAfterSecond = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .countDocuments(new Document("connectionId", connId.toHexString()));

        List<Document> indexes = new ArrayList<>();
        mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING).listIndexes().into(indexes);
        boolean hasUniqueSign = indexes.stream().anyMatch(idx ->
                Boolean.TRUE.equals(idx.getBoolean("unique"))
                        && Document.parse("{\"sign\":1}").equals(idx.get("key", Document.class)));
        boolean hasCompound = indexes.stream().anyMatch(idx ->
                new Document("connectionId", 1).append("tableName", 1).append("shareCdcTaskId", 1)
                        .equals(idx.get("key", Document.class)));

        Document p1 = mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                .find(new Document("sign", connId.toHexString() + "_p1")).first();
        assertAll("补丁索引、过滤与幂等性",
                () -> assertTrue(hasUniqueSign, "应创建 sign 唯一索引"),
                () -> assertTrue(hasCompound, "应创建 (connectionId, tableName, shareCdcTaskId) 复合索引"),
                () -> assertEquals(2L, countAfterFirst),
                () -> assertEquals(2L, countAfterSecond),
                () -> assertNotNull(p1),
                () -> assertEquals("v1", p1.getString("version")),
                () -> assertNull(mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                        .find(new Document("sign", connId.toHexString() + "_p_del")).first()),
                () -> assertNull(mongoTemplate.getCollection(COLL_SHARE_CDC_MAPPING)
                        .find(new Document("sign", connId.toHexString() + "_p_no_node")).first()));
    }

    @Test
    @DisplayName("TM-09.3-04 表级指标 saveOrUpdateDaily 参数校验、同日累加与首尾时间戳保护")
    void tm09_3_04_shouldValidateDailyMetricsAccumulateAndProtectFirstEventTime() {
        assertHttpOk(httpPostJson("/api/ShareCdcTableMetrics/saveOrUpdateDaily", "[]", adminId.bearerHeaders()),
                "空列表直接成功");

        ShareCdcTableMetricsDto missingTask = dailyDto(null, "n1", new ObjectId().toHexString(), "t1", 10L, 1000L);
        ShareCdcTableMetricsDto missingNode = dailyDto("task1", " ", new ObjectId().toHexString(), "t1", 10L, 1000L);
        ShareCdcTableMetricsDto missingConn = dailyDto("task1", "n1", "", "t1", 10L, 1000L);
        ShareCdcTableMetricsDto missingTable = dailyDto("task1", "n1", new ObjectId().toHexString(), null, 10L, 1000L);
        assertAll("必填字段校验",
                () -> assertThrows(IllegalArgumentException.class, () -> metricsService.saveOrUpdateDaily(missingTask, adminId.user())),
                () -> assertThrows(IllegalArgumentException.class, () -> metricsService.saveOrUpdateDaily(missingNode, adminId.user())),
                () -> assertThrows(IllegalArgumentException.class, () -> metricsService.saveOrUpdateDaily(missingConn, adminId.user())),
                () -> assertThrows(IllegalArgumentException.class, () -> metricsService.saveOrUpdateDaily(missingTable, adminId.user())));

        String taskId = new ObjectId().toHexString();
        String connId = new ObjectId().toHexString();
        metricsTaskIds.add(taskId);

        assertHttpOk(httpPostJson("/api/ShareCdcTableMetrics/saveOrUpdateDaily",
                toJson(List.of(dailyDto(taskId, "n1", connId, "orders", -5L, 0L))), adminId.bearerHeaders()),
                "首次负 count 钳制为 0");
        Document first = mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                .find(new Document("taskId", taskId).append("tableName", "orders")).first();
        assertEquals(0L, first.getLong("count"));
        assertEquals(0L, first.getLong("allCount"));

        assertHttpOk(httpPostJson("/api/ShareCdcTableMetrics/saveOrUpdateDaily",
                toJson(List.of(dailyDto(taskId, "n1", connId, "orders", 10L, 1111L))), adminId.bearerHeaders()),
                "同日更新回填 firstEventTime");
        assertHttpOk(httpPostJson("/api/ShareCdcTableMetrics/saveOrUpdateDaily",
                toJson(List.of(dailyDto(taskId, "n1", connId, "orders", 15L, 2222L))), adminId.bearerHeaders()),
                "同日再次累加且不覆写 firstEventTime");
        assertHttpOk(httpPostJson("/api/ShareCdcTableMetrics/saveOrUpdateDaily",
                toJson(List.of(dailyDto(taskId, "n1", connId, "orders", -3L, 3333L))), adminId.bearerHeaders()),
                "同日负 count 跳过不扣减");

        Document after = mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                .find(new Document("taskId", taskId).append("tableName", "orders")).first();
        assertAll("同日累加与时间戳保护",
                () -> assertEquals(1L, mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                        .countDocuments(new Document("taskId", taskId))),
                () -> assertEquals(25L, after.getLong("count")),
                () -> assertEquals(25L, after.getLong("allCount")),
                () -> assertEquals(1111L, after.getLong("firstEventTime")),
                () -> assertEquals(2222L, after.getLong("currentEventTime")));
    }

    @Test
    @DisplayName("TM-09.3-05 表级指标 saveOrUpdateDaily 跨自然日切新文档与累计吞吐继承")
    void tm09_3_05_shouldSplitNewDocumentAcrossDayAndInheritAccumulatedFields() {
        String taskId = new ObjectId().toHexString();
        String connId = new ObjectId().toHexString();
        metricsTaskIds.add(taskId);
        Date yesterday = Date.from(LocalDate.now(ZoneId.systemDefault()).minusDays(1)
                .atTime(12, 0).atZone(ZoneId.systemDefault()).toInstant());
        mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS).insertOne(new Document("_id", new ObjectId())
                .append("taskId", taskId)
                .append("nodeId", "n1")
                .append("connectionId", connId)
                .append("tableName", "items")
                .append("count", 100L)
                .append("allCount", 100L)
                .append("startCdcTime", 500L)
                .append("firstEventTime", 600L)
                .append("currentEventTime", 700L)
                .append("createAt", yesterday)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        ShareCdcTableMetricsDto todayDto = dailyDto(taskId, "n1", connId, "items", 25L, null);
        metricsService.saveOrUpdateDaily(todayDto, adminId.user());

        List<Document> docs = new ArrayList<>();
        mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                .find(new Document("taskId", taskId))
                .sort(new Document("_id", 1))
                .into(docs);
        assertEquals(2, docs.size());
        Document latest = docs.get(1);
        assertAll("跨日新文档继承昨日累计字段",
                () -> assertEquals(25L, latest.getLong("count")),
                () -> assertEquals(125L, latest.getLong("allCount")),
                () -> assertEquals(500L, latest.getLong("startCdcTime")),
                () -> assertEquals(600L, latest.getLong("firstEventTime")),
                () -> assertEquals(700L, latest.getLong("currentEventTime")));
    }

    @Test
    @DisplayName("TM-09.3-06 表级指标 list_task 聚合去重分页、关联任务过滤与 size<=100 截断")
    void tm09_3_06_shouldAggregateListTaskFilterByTableTaskAndCapSizeAt100() {
        String connName = seed.uniqueName("metrics-conn");
        ObjectId connId = seed.seedConnection(connName, "Mysql", "mysql", Map.of(), adminId.user());
        String taskId = new ObjectId().toHexString();
        metricsTaskIds.add(taskId);

        mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS).insertMany(List.of(
                metricDoc(taskId, "n1", connId.toHexString(), "orders", 10L, 10L, 1000L),
                metricDoc(taskId, "n1", connId.toHexString(), "orders", 20L, 30L, 2000L),
                metricDoc(taskId, "n1", connId.toHexString(), "users", 5L, 5L, 1500L),
                metricDoc(taskId, "n1", connId.toHexString(), "audit_log", 7L, 7L, 1800L)));

        ObjectId tableNodeTaskId = new ObjectId();
        ObjectId dbNodeTaskId = new ObjectId();
        extraTaskIds.addAll(List.of(tableNodeTaskId, dbNodeTaskId));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", tableNodeTaskId)
                .append("name", "tbl-task")
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(new Document("id", "s1")
                        .append("type", "table")
                        .append("connectionId", connId.toHexString())
                        .append("tableName", "orders")))
                        .append("edges", List.of())));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", dbNodeTaskId)
                .append("name", "db-task")
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(new Document("id", "s2")
                        .append("type", "database")
                        .append("connectionId", connId.toHexString())
                        .append("tableNames", List.of("users", "audit_log"))))
                        .append("edges", List.of())));

        JsonNode allPage = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + taskId,
                adminId.bearerHeaders()), "全量聚合去重");
        assertEquals(3L, allPage.path("total").asLong());
        JsonNode latestOrders = null;
        for (JsonNode item : allPage.path("items")) {
            if ("orders".equals(item.path("tableName").asText())) {
                latestOrders = item;
            }
        }
        assertNotNull(latestOrders);
        assertEquals(2000L, latestOrders.path("currentEventTime").asLong());
        assertEquals(connName, latestOrders.path("connectionName").asText());

        JsonNode byTableTask = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + taskId
                + "&tableTaskId=" + tableNodeTaskId.toHexString(), adminId.bearerHeaders()), "TableNode 关联过滤");
        assertEquals(1L, byTableTask.path("total").asLong());
        assertEquals("orders", byTableTask.path("items").get(0).path("tableName").asText());

        JsonNode byDbTask = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + taskId
                + "&tableTaskId=" + dbNodeTaskId.toHexString(), adminId.bearerHeaders()), "DatabaseNode 关联过滤");
        assertEquals(2L, byDbTask.path("total").asLong());

        JsonNode byKeyword = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + taskId
                + "&keyword=audit", adminId.bearerHeaders()), "keyword 正则过滤");
        assertEquals(1L, byKeyword.path("total").asLong());

        JsonNode empty = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + new ObjectId().toHexString(),
                adminId.bearerHeaders()), "无匹配数据返回空");
        assertEquals(0L, empty.path("total").asLong());
        assertEquals(0, empty.path("items").size());

        List<ShareCdcTableMetricsVo> collectInfo = metricsService.getCollectInfoByTaskId(taskId);
        assertEquals(3, collectInfo.size());

        String capTaskId = new ObjectId().toHexString();
        metricsTaskIds.add(capTaskId);
        List<Document> many = IntStream.range(0, 105)
                .mapToObj(i -> metricDoc(capTaskId, "n1", connId.toHexString(), "t_" + i, 1L, 1L, 1000L + i))
                .toList();
        mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS).insertMany(many);
        JsonNode capped = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + capTaskId + "&size=500",
                adminId.bearerHeaders()), "size=500 收敛 <=100");
        assertEquals(105L, capped.path("total").asLong());
        assertEquals(100, capped.path("items").size());

        JsonNode page2 = assertHttpOk(httpGet("/api/ShareCdcTableMetrics/list_task?taskId=" + taskId + "&page=2&size=2",
                adminId.bearerHeaders()), "page=2&size=2 分页偏移缺陷探测");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#49/TM-DEF-139",
                "ShareCdcTableMetricsServiceImpl#getPageInfo:L103 误用 Aggregation.skip(page - 1) 未乘 size，导致 page=2&size=2 跳过 1 条返回 2 条而非跳过 2 条返回 1 条",
                "expected: <1> but was: <2>",
                () -> assertEquals(1, page2.path("items").size(), "total=3 时 page=2&size=2 应仅返回 1 条记录"));
    }

    @Test
    @DisplayName("TM-09.3-10 LogCollectorService delayTime 投影与空 delayTime 防拆箱 NPE 回归（TAP-12415）")
    void tm09_3_10_shouldVerifyLogCollectorDelayTimeOrOssStubContract() {
        if (!isEnterpriseRuntime()) {
            assertFalse(isFromEnterpriseJar(logCollectorService.getClass()),
                    "OSS 运行时应装配 tm-oss LogCollectorServiceImpl 占位桩，findTaskByConnectionIds/convert 位于企业仓 tm-enterprise");
            assertEquals("TapOssNonSupportFunctionException",
                    assertThrows(BizException.class,
                            () -> logCollectorService.findByConnectionName("n", "c", adminId.user(), 0, 10, List.of()))
                            .getErrorCode());

            TaskDto taskWithNullDelay = new TaskDto();
            taskWithNullDelay.setDelayTime(null);
            assertNull(taskWithNullDelay.getDelayTime());
            return;
        }

        String connName = seed.uniqueName("lc-delay-conn");
        ObjectId connId = seed.seedConnection(connName, "Mysql", "mysql", Map.of(), adminId.user());
        String fullProgress = "{\"e\":\"{\\\"eventTime\\\":2000,\\\"sourceTime\\\":1000}\"}";
        String partialProgress = "{\"e\":\"{\\\"eventTime\\\":2000}\"}";
        ObjectId posId = seedLogTaskWithDelay(seed.uniqueName("lc-delay-pos"), connId.toHexString(), 2500L, fullProgress);
        ObjectId zeroId = seedLogTaskWithDelay(seed.uniqueName("lc-delay-zero"), connId.toHexString(), -10L, fullProgress);
        ObjectId noTsId = seedLogTaskWithDelay(seed.uniqueName("lc-delay-nots"), connId.toHexString(), 999L, partialProgress);
        ObjectId nullId = seedLogTaskWithDelay(seed.uniqueName("lc-delay-null"), connId.toHexString(), null, fullProgress);
        extraTaskIds.addAll(List.of(posId, zeroId, noTsId, nullId));

        Page<LogCollectorVo> page = logCollectorService.findByConnectionName("", connName, adminId.user(), 0, 20, List.of());
        Map<String, Long> delayById = new HashMap<>();
        for (LogCollectorVo vo : page.getItems()) {
            delayById.put(vo.getId(), vo.getDelayTime());
        }
        assertAll("企业版 LogCollectorServiceImpl delayTime 投影与空值防 NPE",
                () -> assertEquals(2500L, delayById.get(posId.toHexString())),
                () -> assertEquals(0L, delayById.get(zeroId.toHexString())),
                () -> assertEquals(-1L, delayById.get(noTsId.toHexString())),
                () -> assertTrue(delayById.containsKey(nullId.toHexString())));
    }

    private ObjectId seedLogTaskWithDelay(String name, String connId, Long delayTime, String progressJson) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("is_deleted", false)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("attrs", new Document("syncProgress", Document.parse(progressJson)))
                .append("dag", new Document("nodes", List.of(new Document("id", "lc-" + shortTag())
                        .append("type", "logCollector")
                        .append("connectionIds", List.of(connId))
                        .append("tableNames", List.of("orders"))))
                        .append("edges", List.of()));
        if (delayTime != null) {
            doc.append("delayTime", delayTime);
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(doc);
        return id;
    }

    private TaskDto buildLogCollectorTask(ObjectId id, String name, String connId, List<String> tables, boolean useNewConfig) {
        LogCollectorNode node = new LogCollectorNode();
        node.setId("lc-" + shortTag());
        node.setName(name);
        if (useNewConfig) {
            LogCollecotrConnConfig cfg = new LogCollecotrConnConfig();
            cfg.setTableNames(new ArrayList<>(tables));
            Map<String, LogCollecotrConnConfig> map = new HashMap<>();
            map.put(connId, cfg);
            node.setLogCollectorConnConfigs(map);
        } else {
            node.setConnectionIds(List.of(connId));
            node.setTableNames(new ArrayList<>(tables));
        }
        TaskDto dto = new TaskDto();
        dto.setId(id);
        dto.setName(name);
        dto.setSyncType(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        dto.setDag(DAG.build(new Dag(List.of(), List.of(node))));
        return dto;
    }

    private ObjectId seedLogTaskForPatch(String name, boolean deleted, boolean includeLcNode, String connId, List<String> tables) {
        ObjectId id = new ObjectId();
        List<Document> nodes = new ArrayList<>();
        if (includeLcNode) {
            nodes.add(new Document("id", "lc-patch-" + shortTag())
                    .append("type", "logCollector")
                    .append("connectionIds", List.of(connId))
                    .append("tableNames", tables));
        } else {
            nodes.add(new Document("id", "tbl-" + shortTag()).append("type", "table"));
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", id)
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("is_deleted", deleted)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", nodes).append("edges", List.of())));
        return id;
    }

    private ShareCdcTableMetricsDto dailyDto(String taskId, String nodeId, String connId, String tableName, Long count, Long eventTime) {
        ShareCdcTableMetricsDto dto = new ShareCdcTableMetricsDto();
        dto.setTaskId(taskId);
        dto.setNodeId(nodeId);
        dto.setConnectionId(connId);
        dto.setTableName(tableName);
        dto.setCount(count);
        dto.setCurrentEventTime(eventTime);
        return dto;
    }

    private Document metricDoc(String taskId, String nodeId, String connId, String tableName, long count, long allCount, long eventTime) {
        return new Document("_id", new ObjectId())
                .append("taskId", taskId)
                .append("nodeId", nodeId)
                .append("connectionId", connId)
                .append("tableName", tableName)
                .append("count", count)
                .append("allCount", allCount)
                .append("currentEventTime", eventTime)
                .append("createAt", new Date())
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId());
    }
}
