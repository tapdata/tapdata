package com.tapdata.tm.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.alarm.controller.AlarmController;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.databasetags.service.DatabaseTagsService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-20.4（tapdata/tapdata-baseit#104，PR 必跑，L1 真 Mongo）：
 * 跨租户与越权安全防线（DataFlow、BaseRepository#replaceById/replaceOrInsert、TypeMappings#deleteAll、
 * Metadata#delete、DatabaseTags/Alarm 越权、StateMachine、applyUserDetail 防注入、Customer、原始 BSON update 与 TAP-13349）。
 */
@Tag("tm-l1")
@DisplayName("TM-20.4 遗留控制器跨租户隔离、越权替换/删除漏洞与防注入防线（L1 真 Mongo）")
class LegacyControllerTenantIsolationMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private AlarmController alarmController;

    @Autowired
    private DatabaseTagsService databaseTagsService;

    @Autowired
    private SettingsService settingsService;

    @BeforeEach
    void initProfile() {
        seed.forceBuildProfile("DAAS");
    }

    @Test
    @DisplayName("TM-20.4-04 DataFlowController 读写/批量启停/updateByWhere 跨租户隔离与误写行为/消息漏洞防线")
    void tm20_4_04_shouldIsolateDataFlowCrossTenantAndPinUpdateByWhereSideEffectDefect() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        ObjectId dfId = new ObjectId();
        String dfName = "it-df-secret-" + tag;
        seed.seedRawBson("DataFlows", new Document("_id", dfId)
                .append("name", dfName)
                .append("status", "running")
                .append("customId", userA.getCustomerId())
                .append("user_id", userA.getUserId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));

        // 1. 租户 B 读/删/批量启停/removeAll 均不得触达租户 A DataFlow
        HttpResponse<String> listB = httpGet("/api/DataFlows", headersB);
        assertEquals(200, listB.statusCode());
        assertFalse(listB.body().contains(dfId.toHexString()), "租户 B 列表不得泄露租户 A DataFlow");

        HttpResponse<String> getB = httpGet("/api/DataFlows/" + dfId.toHexString(), headersB);
        JsonNode getBData = MAPPER.readTree(getB.body()).path("data");
        assertTrue(getBData.isMissingNode() || getBData.isNull(), "租户 B GET /{id} 应为空: " + getB.body());

        httpRequest("PATCH", "/api/DataFlows/" + dfId.toHexString(),
                "{\"name\":\"hacked-by-B\",\"status\":\"paused\"}", headersB);
        httpRequest("DELETE", "/api/DataFlows/" + dfId.toHexString(), null, headersB);
        // DataFlowController#startBatch/stopBatch 使用查询参数绑定 StateMachineDto.ids，传 ids=<dfId> 穿透至 getExecResult 实测跨租户隔离
        HttpResponse<String> startBatchB = httpPostJson("/api/DataFlows/startBatch?ids=" + dfId.toHexString(), null, headersB);
        HttpResponse<String> stopBatchB = httpPostJson("/api/DataFlows/stopBatch?ids=" + dfId.toHexString(), null, headersB);
        httpPostJson("/api/DataFlows/removeAll?where=" + enc("{\"_id\":\"" + dfId.toHexString() + "\"}"), null, headersB);

        assertTrue(startBatchB.body().contains("DataFlow.Not.Found") || startBatchB.body().contains("\"ok\":false"),
                "startBatch 跨租户必须返回失败: " + startBatchB.body());
        assertTrue(stopBatchB.body().contains("DataFlow.Not.Found") || stopBatchB.body().contains("\"ok\":false"),
                "stopBatch 跨租户必须返回失败: " + stopBatchB.body());

        // 2. 租户 B 调 POST /api/DataFlows/update?where={"_id":"<dfId>"}&reqBody={"status":"error"}：
        //    （因 DataFlowController 误导 Swagger @RequestBody，Spring MVC 经请求参数 reqBody 绑定进入主逻辑）
        //    updateByWhere count 必须为 0 且 A 文档完好；但 L249 调无 userDetail 的 findById 会误写 Behavior 与 Message！
        long behaviorBefore = mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR)
                .countDocuments(new Document("dataFlowId", dfId.toHexString()));
        long messageBefore = mongoTemplate.getCollection("Message")
                .countDocuments(new Document("sourceId", dfId.toHexString()));

        HttpResponse<String> updateWhereB = httpPostJson(
                "/api/DataFlows/update?where=" + enc("{\"_id\":\"" + dfId.toHexString() + "\"}")
                        + "&reqBody=" + enc("{\"status\":\"error\"}"),
                null, headersB);
        assertEquals(200, updateWhereB.statusCode(), updateWhereB.body());
        assertEquals(0L, MAPPER.readTree(updateWhereB.body()).path("data").path("count").asLong(),
                "跨租户 updateByWhere 必须命中 0 条");

        Document afterDoc = seed.findDocById("DataFlows", dfId);
        assertAll("租户 A DataFlow 文档主体字段完好",
                () -> assertNotNull(afterDoc),
                () -> assertEquals("running", afterDoc.getString("status")),
                () -> assertEquals(dfName, afterDoc.getString("name"))
        );

        long behaviorAfter = mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR)
                .countDocuments(new Document("dataFlowId", dfId.toHexString()));
        long messageAfter = mongoTemplate.getCollection("Message")
                .countDocuments(new Document("sourceId", dfId.toHexString()));

        try {
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-10",
                    "DataFlowController#updateByWhere(L249,L274,L326) 调用无 userDetail 的 findById 导致跨租户 0 匹配更新仍触发 Behavior 日志与告警 Message 副作用",
                    "DataFlowController#updateByWhere",
                    () -> {
                        assertEquals(behaviorBefore, behaviorAfter,
                                "DataFlowController#updateByWhere 跨租户 0 匹配时不得写入 Behavior 日志");
                        assertEquals(messageBefore, messageAfter,
                                "DataFlowController#updateByWhere 跨租户 0 匹配时不得写入 Message 告警");
                    });
        } finally {
            mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR).deleteMany(new Document("dataFlowId", dfId.toHexString()));
            mongoTemplate.getCollection("Message").deleteMany(new Document("sourceId", dfId.toHexString()));
        }
    }

    @Test
    @DisplayName("TM-20.4-05 BaseRepository#replaceById 与 replaceOrInsert 跨租户越权替换漏洞防线（6 个遗留 CRUD）")
    void tm20_4_05_shouldExposeCrossTenantOverwriteViaReplaceByIdAndReplaceOrInsert() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        record Target(String collection, String apiPath, String fieldName, String originalValue, String evilJson) {}
        List<Target> targets = List.of(
                new Target("Version", "/api/Version", "version", "orig-ver-" + tag,
                        "{\"type\":\"pwned\",\"version\":\"hacked-" + tag + "\"}"),
                new Target("Dictionary", "/api/Dictionaries", "name", "orig-dict-" + tag,
                        "{\"name\":\"hacked-" + tag + "\"}"),
                new Target("DeleteCaches", "/api/DeleteCaches", "collectionName", "orig-del-" + tag,
                        "{\"collectionName\":\"hacked-" + tag + "\"}"),
                new Target("Jobs", "/api/Jobs", "name", "orig-job-" + tag,
                        "{\"name\":\"hacked-" + tag + "\"}"),
                new Target("DataCatalog", "/api/DataCatalogs", "name", "orig-cat-" + tag,
                        "{\"name\":\"hacked-" + tag + "\"}"),
                new Target("ScheduleTasks", "/api/ScheduleTasks", "status", "orig-sched-" + tag,
                        "{\"status\":\"hacked-" + tag + "\"}")
        );

        List<String> breached = new java.util.ArrayList<>();
        for (Target t : targets) {
            ObjectId idPut = new ObjectId();
            ObjectId idReplace = new ObjectId();
            ObjectId idPutRoot = new ObjectId();
            for (ObjectId id : List.of(idPut, idReplace, idPutRoot)) {
                seed.seedRawBson(t.collection(), new Document("_id", id)
                        .append(t.fieldName(), t.originalValue())
                        .append("customId", userA.getCustomerId())
                        .append("user_id", userA.getUserId())
                        .append("createTime", new Date())
                        .append("last_updated", new Date()));
            }

            // 1. PUT /{id} -> replaceById
            httpPutJson(t.apiPath() + "/" + idPut.toHexString(), t.evilJson(), headersB);
            Document afterPut = seed.findDocById(t.collection(), idPut);
            if (!t.originalValue().equals(afterPut.getString(t.fieldName()))) {
                breached.add("PUT " + t.apiPath() + "/{id}");
            }

            // 2. POST /{id}/replace -> replaceById
            httpPostJson(t.apiPath() + "/" + idReplace.toHexString() + "/replace", t.evilJson(), headersB);
            Document afterReplace = seed.findDocById(t.collection(), idReplace);
            if (!t.originalValue().equals(afterReplace.getString(t.fieldName()))) {
                breached.add("POST " + t.apiPath() + "/{id}/replace");
            }

            // 3. PUT / 携带租户 A 的 id -> replaceOrInsert
            String bodyWithId = t.evilJson().replaceFirst("\\{", "{\"id\":\"" + idPutRoot.toHexString() + "\",");
            httpPutJson(t.apiPath(), bodyWithId, headersB);
            Document afterPutRoot = seed.findDocById(t.collection(), idPutRoot);
            if (!t.originalValue().equals(afterPutRoot.getString(t.fieldName()))) {
                breached.add("PUT " + t.apiPath() + "(root)");
            }
        }

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-11",
                "BaseRepository#replaceById(L978) 与 replaceOrInsert(L984) 写前未调用 applyUserDetail 导致普通租户跨租户覆盖他人文档",
                "跨租户越权替换",
                () -> assertTrue(breached.isEmpty(),
                        "租户 B 不得通过 replaceById/replaceOrInsert 跨租户越权替换租户 A 文档，实际被攻破端点: " + breached));
    }

    @Test
    @DisplayName("TM-20.4-06 TypeMappingsController#deleteAll 无租户过滤全量物理删除漏洞防线")
    void tm20_4_06_shouldExposeTypeMappingsDeleteAllUnscopedPhysicalDeleteVulnerability() {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        String scopedDbMarker = "it-tm20406-db-" + tag;

        // 使用专属测试 databaseType 标记复现无租户删库漏洞，同时避免破坏共享库系统预置映射
        ObjectId tenantADocId = new ObjectId();
        ObjectId globalDocId = new ObjectId();
        seed.seedRawBson("TypeMappings", new Document("_id", tenantADocId)
                .append("databaseType", scopedDbMarker)
                .append("dataType", "VARCHAR")
                .append("customId", userA.getCustomerId())
                .append("user_id", userA.getUserId()));
        seed.seedRawBson("TypeMappings", new Document("_id", globalDocId)
                .append("databaseType", scopedDbMarker)
                .append("dataType", "INT"));

        HttpResponse<String> resp = httpPostJson(
                "/api/TypeMappings/deleteAll?where=" + enc("{\"databaseType\":\"" + scopedDbMarker + "\"}"),
                null, tenants.tenantB().bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());

        long remaining = mongoTemplate.getCollection("TypeMappings")
                .countDocuments(new Document("databaseType", scopedDbMarker));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-12",
                "TypeMappingsController#deleteAll(L106) 调用 deleteAll(where) 未传 getLoginUser() 导致普通租户 B 可物理删除租户 A 与系统全局 TypeMappings",
                "TypeMappings",
                () -> assertEquals(2L, remaining,
                        "租户 B 调用 TypeMappings/deleteAll 不得删除租户 A 与系统全局 TypeMappings 文档，剩余=" + remaining));
    }

    @Test
    @DisplayName("TM-20.4-07 MetadataController#delete 无租户参数跨租户逻辑删除漏洞防线")
    void tm20_4_07_shouldGuardPatchAndExposeMetadataDeleteCrossTenantLogicalDeleteVulnerability() {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        ObjectId connA = seed.seedConnection(seed.uniqueName("meta-src"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId metaId = seed.seedMetadataTable(connA, "orders_secret_" + tag, "id", List.of("amt"), userA);

        // 1. PATCH /api/MetaData/{id}?name=hack 传入了 getLoginUser()，跨租户不得篡改 original_name
        httpRequest("PATCH", "/api/MetaData/" + metaId.toHexString() + "?name=hacked_" + tag, null, headersB);
        Document afterPatch = seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, metaId);
        assertEquals("orders_secret_" + tag, afterPatch.getString("original_name"),
                "跨租户 PATCH /api/MetaData/{id} 不得篡改租户 A original_name");

        // 2. DELETE /api/MetaData/{id} 调 deleteLogicsById(id) 未传 userDetail -> 跨租户逻辑删除漏洞
        httpRequest("DELETE", "/api/MetaData/" + metaId.toHexString(), null, headersB);
        Document afterDelete = seed.findDocById(TmTestData.COLL_METADATA_INSTANCES, metaId);
        boolean isDeleted = Boolean.TRUE.equals(afterDelete.getBoolean("is_deleted"));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-13",
                "MetadataController#delete(L47) 调用 deleteLogicsById(id) 未传 getLoginUser() 导致租户 B 可跨租户逻辑删除租户 A 元数据",
                "is_deleted",
                () -> assertFalse(isDeleted, "跨租户 DELETE /api/MetaData/{id} 后租户 A 元数据 is_deleted 必须保持 false"));
    }

    @Test
    @DisplayName("TM-20.4-08 DatabaseTags#cacheEvict 与 Alarm#update/addDatasourceMsg 普通用户越权 403/401 防线")
    void tm20_4_08_shouldExposeUnprivilegedAccessToGlobalCacheEvictAndLegacyAlarmWriteEndpoints() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        ObjectId srcA = seed.seedConnection(seed.uniqueName("al-src"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId tgtA = seed.seedConnection(seed.uniqueName("al-tgt"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId taskA = seed.seedMigrateTask(seed.uniqueName("al-task"), TaskDto.STATUS_RUNNING, srcA, tgtA, List.of("t1"), userA);

        // 1. 普通无权用户 B 调用 DELETE /api/DatabaseTags/cacheEvict 清全局缓存
        HttpResponse<String> evictResp = httpRequest("DELETE", "/api/DatabaseTags/cacheEvict", null, headersB);

        // 2. 普通用户 B 调用 POST /api/alarm/addDatasourceMsg 向他人数据源/系统注入伪造告警
        String forgedSummary = "forged-ds-alarm-" + tag;
        String dsAlarmJson = MAPPER.writeValueAsString(Map.of(
                "name", forgedSummary,
                "summary", forgedSummary,
                "status", "ING",
                "level", "ERROR",
                "taskId", taskA.toHexString()
        ));
        HttpResponse<String> dsAlarmResp = httpPostJson("/api/alarm/addDatasourceMsg", dsAlarmJson, headersB);
        long injectedAlarms = mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO)
                .countDocuments(new Document("summary", forgedSummary));

        // 3. 普通用户 B 调用 POST /api/alarm/update?where={"taskId":"<taskA>"} 尝试向租户 A 任务注入重试告警
        HttpResponse<String> retryAlarmResp = httpPostJson(
                "/api/alarm/update?where=" + enc("{\"taskId\":\"" + taskA.toHexString() + "\"}"),
                "{\"$set\":{\"status\":\"ING\",\"metric\":\"TASK_RETRY\"}}", headersB);

        try {
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-14A",
                    "DatabaseTagsController#cacheEvict(L34-39) 缺少管理员/模块权限校验，普通用户可直接清空全局标签缓存",
                    "cacheEvict",
                    () -> assertTrue(evictResp.statusCode() == 401 || evictResp.statusCode() == 403,
                            "普通用户调 /api/DatabaseTags/cacheEvict 必须越权拒绝(401/403)，实际=" + evictResp.statusCode()));

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-14B",
                    "AlarmController#addDatasourceMsg(L181) 与 updateByWhere(L517-526) 缺少管理员/模块权限校验，普通用户请求直接穿透至服务层",
                    "AlarmController",
                    () -> assertAll("AlarmController 遗留写入接口越权防线",
                            () -> assertTrue(dsAlarmResp.statusCode() == 401 || dsAlarmResp.statusCode() == 403,
                                    "普通用户调 /api/alarm/addDatasourceMsg 必须越权拒绝(401/403)，实际=" + dsAlarmResp.statusCode()),
                            () -> assertEquals(0L, injectedAlarms, "普通用户越权调用不得向 AlarmInfo 写入伪造告警"),
                            () -> assertTrue(retryAlarmResp.statusCode() == 401 || retryAlarmResp.statusCode() == 403,
                                    "普通用户调 /api/alarm/update 必须越权拒绝(401/403)，实际=" + retryAlarmResp.statusCode())
                    ));
        } finally {
            mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO).deleteMany(new Document("summary", forgedSummary));
        }
    }

    @Test
    @DisplayName("TM-20.4-09 StateMachineController 跨租户与同租户非创建者无编辑权越权防线")
    void tm20_4_09_shouldIsolateStateMachineTaskAndDataFlowCrossTenantAndNonOwner() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        ObjectId srcA = seed.seedConnection(seed.uniqueName("sm-src"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId tgtA = seed.seedConnection(seed.uniqueName("sm-tgt"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId taskA = seed.seedMigrateTask(seed.uniqueName("sm-task"), TaskDto.STATUS_RUNNING, srcA, tgtA, List.of("t1"), userA);
        ObjectId dfA = new ObjectId();
        seed.seedRawBson("DataFlows", new Document("_id", dfA)
                .append("name", "sm-df-" + tag)
                .append("status", "running")
                .append("customId", userA.getCustomerId())
                .append("user_id", userA.getUserId()));

        // 1. 跨租户普通用户 B 调用 GET /api/state/task/{id}/stop 与 POST /api/state/dataFlow/stop
        HttpResponse<String> taskRespB = httpGet("/api/state/task/" + taskA.toHexString() + "/stop", headersB);
        assertEquals("Task.NotFound", MAPPER.readTree(taskRespB.body()).path("code").asText(), taskRespB.body());

        HttpResponse<String> dfRespB = httpPostJson("/api/state/dataFlow/stop",
                "{\"ids\":[\"" + dfA.toHexString() + "\"]}", headersB);
        assertTrue(dfRespB.body().contains("DataFlow.Not.Found") || dfRespB.body().contains("\"ok\":false"), dfRespB.body());

        // 旁路直查跨租户隔离后 DataFlow 与 Task 状态完好不变
        assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskA).getString("status"));
        assertEquals("running", seed.findDocById("DataFlows", dfA).getString("status"));

        // 2. 同租户另一无编辑权普通用户调用 GET /api/state/task/{id}/stop：
        //    - 企业版（真实 DataPermissionHelper）下必须按数据权限阻断返回 Task.NotFound 且任务保持 running；
        //    - 开源版（tm-oss DataPermissionHelperImpl#setFilterConditions 硬编码 return true 放行同租户）按既定单租户无 RBAC 语义放行。
        MultiTenantAuthFixture.Identity sameTenantOther = auth.regularUser(tenants.tenantA().tenantId());
        HttpResponse<String> taskRespSameTenantOther = httpGet(
                "/api/state/task/" + taskA.toHexString() + "/stop", sameTenantOther.bearerHeaders());
        if (isEnterpriseRuntime()) {
            assertEquals("Task.NotFound", MAPPER.readTree(taskRespSameTenantOther.body()).path("code").asText(),
                    "企业版同租户无编辑权用户必须被拦截返回 Task.NotFound: " + taskRespSameTenantOther.body());
            assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskA).getString("status"),
                    "企业版同租户无编辑权用户调用后任务状态必须保持 running");
        } else {
            assertEquals(200, taskRespSameTenantOther.statusCode(),
                    "tm-oss 同租户场景按开源无 RBAC 语义返回 HTTP 200: " + taskRespSameTenantOther.body());
        }
    }

    @Test
    @DisplayName("TM-20.4-10 BaseRepository#applyUserDetail 剥离伪造 customId/user_id 注入条件防线（7 遗留集合）")
    void tm20_4_10_shouldStripForgedCustomIdAndUserIdAcrossSevenLegacyCollections() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        record ColSpec(String collection, String apiPath, String markerField) {}
        List<ColSpec> specs = List.of(
                new ColSpec("Version", "/api/Version", "version"),
                new ColSpec("Dictionary", "/api/Dictionaries", "name"),
                new ColSpec("DeleteCaches", "/api/DeleteCaches", "collectionName"),
                new ColSpec("Jobs", "/api/Jobs", "name"),
                new ColSpec("DataCatalog", "/api/DataCatalogs", "name"),
                new ColSpec("DataRules", "/api/DataRules", "name"),
                new ColSpec("TaskHistories", "/api/TaskHistories", "name")
        );

        String forgedWhere = MAPPER.writeValueAsString(Map.of(
                "customId", userA.getCustomerId(),
                "user_id", userA.getUserId()
        ));
        String forgedFilter = MAPPER.writeValueAsString(Map.of("where", Map.of(
                "customId", userA.getCustomerId(),
                "user_id", userA.getUserId()
        )));

        for (ColSpec spec : specs) {
            ObjectId docId = new ObjectId();
            String origVal = "tenantA-val-" + tag;
            seed.seedRawBson(spec.collection(), new Document("_id", docId)
                    .append(spec.markerField(), origVal)
                    .append("customId", userA.getCustomerId())
                    .append("user_id", userA.getUserId())
                    .append("createTime", new Date())
                    .append("last_updated", new Date()));

            HttpResponse<String> listResp = httpGet(spec.apiPath() + "?filter=" + enc(forgedFilter), headersB);
            HttpResponse<String> findOneResp = httpGet(spec.apiPath() + "/findOne?filter=" + enc(forgedFilter), headersB);
            HttpResponse<String> countResp = httpGet(spec.apiPath() + "/count?where=" + enc(forgedWhere), headersB);
            HttpResponse<String> updateResp = httpPostJson(spec.apiPath() + "/update?where=" + enc(forgedWhere),
                    "{\"$set\":{\"" + spec.markerField() + "\":\"injected-by-B\"}}", headersB);
            httpRequest("DELETE", spec.apiPath() + "/" + docId.toHexString(), null, headersB);

            Document stored = seed.findDocById(spec.collection(), docId);
            JsonNode findOneData = MAPPER.readTree(findOneResp.body()).path("data");
            assertAll("集合 " + spec.collection() + " 伪造 customId/user_id 注入必须完全归零隔离",
                    () -> assertFalse(listResp.body().contains(docId.toHexString()), listResp.body()),
                    () -> assertTrue(findOneData.isMissingNode() || findOneData.isNull(), findOneResp.body()),
                    () -> assertEquals(0L, MAPPER.readTree(countResp.body()).path("data").path("count").asLong(), countResp.body()),
                    () -> assertEquals(0L, MAPPER.readTree(updateResp.body()).path("data").path("count").asLong(), updateResp.body()),
                    () -> assertNotNull(stored, "租户 A 文档不得被跨租户删除"),
                    () -> assertEquals(origVal, stored.getString(spec.markerField()), "租户 A 文档不得被跨租户篡改")
            );
        }
    }

    @Test
    @DisplayName("TM-20.4-12 CustomerController 企业信息租户硬绑定与普通成员越权篡改拦截")
    void tm20_4_12_shouldBindCustomerToOwnTenantAndExposeNonAdminMemberMutationDefect() throws Exception {
        // CustomerController#get/#update 使用 new ObjectId(user.getCustomerId())，故构造合法 24 位 hex 租户 ID
        String tenantAOid = new ObjectId().toHexString();
        String tenantBOid = new ObjectId().toHexString();
        MultiTenantAuthFixture.Identity adminA = auth.admin(tenantAOid);
        MultiTenantAuthFixture.Identity memberA = auth.regularUser(tenantAOid);
        MultiTenantAuthFixture.Identity userB = auth.regularUser(tenantBOid);

        seed.seedRawBson("Customer", new Document("_id", new ObjectId(tenantAOid))
                .append("companyName", "TenantA-Corp")
                .append("customId", tenantAOid)
                .append("user_id", adminA.user().getUserId()));
        seed.seedRawBson("Customer", new Document("_id", new ObjectId(tenantBOid))
                .append("companyName", "TenantB-Corp")
                .append("customId", tenantBOid)
                .append("user_id", userB.user().getUserId()));

        // 1. GET /api/Customer 仅返回本租户信息，不泄露租户 A
        HttpResponse<String> getB = httpGet("/api/Customer", userB.bearerHeaders());
        assertEquals(200, getB.statusCode(), getB.body());
        assertEquals("TenantB-Corp", MAPPER.readTree(getB.body()).path("data").path("companyName").asText());
        assertFalse(getB.body().contains("TenantA-Corp"));

        // 2. 租户 B PATCH /api/Customer 显式伪造租户 A 的 id/customId -> 真 MongoDB 租户 A 文档完好不变
        String forgedPatchB = MAPPER.writeValueAsString(Map.of(
                "id", tenantAOid,
                "customId", tenantAOid,
                "companyName", "Hacked-By-B"
        ));
        httpPatchJson("/api/Customer", forgedPatchB, userB.bearerHeaders());
        Document tenantAAfterB = seed.findDocById("Customer", new ObjectId(tenantAOid));
        assertEquals("TenantA-Corp", tenantAAfterB.getString("companyName"),
                "租户 B 伪造租户 A id/customId 严禁修改租户 A Customer 文档");

        // 3. 同租户普通非管理员成员 memberA 调 PATCH /api/Customer 越权修改本租户企业配置
        HttpResponse<String> memberPatchResp = httpPatchJson("/api/Customer",
                "{\"companyName\":\"Mutated-By-Regular-Member\"}", memberA.bearerHeaders());
        Document tenantAAfterMember = seed.findDocById("Customer", new ObjectId(tenantAOid));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#104/TM-DEF-TBD-5B-15",
                "CustomerController#update(L52-71) 缺少企业管理/管理员角色权限校验，普通非管理员成员可直接篡改本租户企业信息",
                "普通成员越权",
                () -> {
                    assertTrue(memberPatchResp.statusCode() == 401 || memberPatchResp.statusCode() == 403,
                            "普通成员越权修改企业信息必须返回 401/403，实际=" + memberPatchResp.statusCode());
                    assertEquals("TenantA-Corp", tenantAAfterMember.getString("companyName"),
                            "普通成员越权调用不得修改本租户企业名称");
                });
    }

    @Test
    @DisplayName("TM-20.4-13 遗留原始 BSON POST /update 防操作符全表篡改与 ScheduleTask 缺 agent_id 守卫")
    void tm20_4_13_shouldBlockOperatorFullTableUpdateAcrossTenantsAndGuardMissingAgentId() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        UserDetail userB = tenants.tenantB().user();
        Map<String, String> headersB = tenants.tenantB().bearerHeaders();

        ObjectId schedA = new ObjectId();
        ObjectId jobA = new ObjectId();
        ObjectId insightA = new ObjectId();
        ObjectId schedOwnB = new ObjectId();

        seed.seedRawBson("ScheduleTasks", new Document("_id", schedA)
                .append("status", "running").append("agent_id", "ag-A").append("customId", userA.getCustomerId()).append("user_id", userA.getUserId()));
        seed.seedRawBson("Jobs", new Document("_id", jobA)
                .append("name", "job-A-" + tag).append("customId", userA.getCustomerId()).append("user_id", userA.getUserId()));
        seed.seedRawBson("DataFlowInsight", new Document("_id", insightA)
                .append("statsType", "orig-A-" + tag).append("customId", userA.getCustomerId()).append("user_id", userA.getUserId()));
        seed.seedRawBson("ScheduleTasks", new Document("_id", schedOwnB)
                .append("status", "running").append("agent_id", "ag-B").append("customId", userB.getCustomerId()).append("user_id", userB.getUserId()));

        String neNullWhere = enc("{\"_id\":{\"$ne\":null}}");

        // 1. 租户 B 用 where={"_id":{"$ne":null}} 企图全表改写租户 A 文档 -> 租户 A 必须 0 修改
        HttpResponse<String> schedRespB = httpPostJson("/api/ScheduleTasks/update?where=" + neNullWhere,
                "{\"$set\":{\"status\":\"pwned\",\"agent_id\":\"ag-B\"}}", headersB);
        HttpResponse<String> jobRespB = httpPostJson("/api/Jobs/update?where=" + neNullWhere,
                "{\"$set\":{\"name\":\"pwned\"}}", headersB);
        HttpResponse<String> insightRespB = httpPostJson("/api/DataFlowInsights/update?where=" + neNullWhere,
                "{\"$set\":{\"statsType\":\"pwned\"}}", headersB);

        assertAll("原始 BSON POST /update 必须强制绑定调用者租户隔离",
                () -> assertEquals(200, schedRespB.statusCode(), schedRespB.body()),
                () -> assertEquals(0L, MAPPER.readTree(jobRespB.body()).path("data").path("count").asLong(), jobRespB.body()),
                () -> assertEquals(0L, MAPPER.readTree(insightRespB.body()).path("data").path("count").asLong(), insightRespB.body()),
                () -> assertEquals("running", seed.findDocById("ScheduleTasks", schedA).getString("status")),
                () -> assertEquals("job-A-" + tag, seed.findDocById("Jobs", jobA).getString("name")),
                () -> assertEquals("orig-A-" + tag, seed.findDocById("DataFlowInsight", insightA).getString("statsType"))
        );

        // 2. ScheduleTaskController#updateByWhere 缺 agent_id 时即便命中本租户自身文档也直接返回 count=0 不写库
        HttpResponse<String> noAgentResp = httpPostJson(
                "/api/ScheduleTasks/update?where=" + enc("{\"_id\":\"" + schedOwnB.toHexString() + "\"}"),
                "{\"$set\":{\"status\":\"should-not-write\"}}", headersB);
        assertEquals(200, noAgentResp.statusCode(), noAgentResp.body());
        assertEquals(0L, MAPPER.readTree(noAgentResp.body()).path("data").path("count").asLong());
        assertEquals("pwned", seed.findDocById("ScheduleTasks", schedOwnB).getString("status"),
                "缺 agent_id 守卫触发后不得修改已落库状态");
    }

    @Test
    @DisplayName("TM-20.4-14 TAP-13349 遗留写接口防权限绕过回归（Alarm#close / CdcEvents#deleteAll / TaskInspect 边界）")
    void tm20_4_14_shouldEnforceAlarmClosePermissionVisibilityAndCdcEventsAuthBoundary() throws Exception {
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        UserDetail userA = tenants.tenantA().user();
        ObjectId srcA = seed.seedConnection(seed.uniqueName("t14-src"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId tgtA = seed.seedConnection(seed.uniqueName("t14-tgt"), "Mysql", "mysql-hash", Map.of(), userA);
        ObjectId taskA = seed.seedMigrateTask(seed.uniqueName("t14-task"), TaskDto.STATUS_RUNNING, srcA, tgtA, List.of("t1"), userA);
        ObjectId alarmA = seed.seedAlarmInfo(taskA, "task-a", "ING", userA);

        // 1. 匿名调用 POST /api/alarm/close 与 POST /api/CdcEvents/deleteAll 必拒 HTTP 401
        assertEquals(401, httpPostJson("/api/alarm/close?ids=" + alarmA.toHexString(), null, Map.of()).statusCode());
        assertEquals(401, httpPostJson("/api/CdcEvents/deleteAll?where=" + enc("{}"), null, Map.of()).statusCode());

        // 2. 跨租户用户 B 调 POST /api/alarm/close 只能收到 Alarm.NotFound 且租户 A 告警保持 ING
        HttpResponse<String> crossCloseResp = httpPostJson(
                "/api/alarm/close?ids=" + alarmA.toHexString(), null, tenants.tenantB().bearerHeaders());
        assertEquals(200, crossCloseResp.statusCode(), crossCloseResp.body());
        assertTrue(crossCloseResp.body().contains("Alarm.NotFound"), crossCloseResp.body());
        assertEquals("ING", seed.findDocById(TmTestData.COLL_ALARM_INFO, alarmA).getString("status"));

        // 3. TAP-13349 核心契约：无 V2_ALARM_EVENT_ACK_CLOSE 权限调用 POST /api/alarm/close 必拒 NotAuthorized(401)
        //    开源 tm-oss 的 PermissionServiceImpl 固定返回 true，使用临时 deny PermissionService 验证真实 ModuleAccess + HTTP 401 链路
        Object origModuleAccess = ReflectionTestUtils.getField(alarmController, "moduleAccess");
        PermissionService denyPerm = mock(PermissionService.class);
        when(denyPerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_ALARM_EVENT_ACK_CLOSE, userA.getUserId()))
                .thenReturn(false);
        try {
            if (!isEnterpriseRuntime()) {
                ReflectionTestUtils.setField(alarmController, "moduleAccess", new ModuleAccess(denyPerm, settingsService));
            }
            HttpResponse<String> unauthClose = httpPostJson(
                    "/api/alarm/close?ids=" + alarmA.toHexString(), null, tenants.tenantA().bearerHeaders());
            assertEquals(401, unauthClose.statusCode(), "无关闭权限必须返回 HTTP 401: " + unauthClose.body());
            assertEquals("NotAuthorized", MAPPER.readTree(unauthClose.body()).path("code").asText(), unauthClose.body());
            assertEquals("ING", seed.findDocById(TmTestData.COLL_ALARM_INFO, alarmA).getString("status"),
                    "被拒绝后 MongoDB 告警状态必须保持 ING");
        } finally {
            ReflectionTestUtils.setField(alarmController, "moduleAccess", origModuleAccess);
        }

        // 4. 遗留空壳端点 POST /api/CdcEvents/deleteAll 合法调用不误删集合数据
        long alarmCountBefore = mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO).countDocuments();
        HttpResponse<String> cdcDelOk = httpPostJson(
                "/api/CdcEvents/deleteAll?where=" + enc("{}"), null, tenants.tenantA().bearerHeaders());
        assertEquals(200, cdcDelOk.statusCode(), cdcDelOk.body());
        assertEquals("ok", MAPPER.readTree(cdcDelOk.body()).path("code").asText());
        assertEquals(alarmCountBefore, mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO).countDocuments());

        // 5. 企业运行时额外实测 /api/task-inspect/{taskId} 跨租户与非法 ObjectId 拦截（开源仓无该企业 Controller）
        if (isEnterpriseRuntime()) {
            HttpResponse<String> tiResp = httpGet("/api/task-inspect/" + taskA.toHexString(), tenants.tenantB().bearerHeaders());
            assertNotEquals("ok", MAPPER.readTree(tiResp.body()).path("code").asText(), tiResp.body());
        }
    }

    private static String enc(String raw) {
        return URLEncoder.encode(raw, StandardCharsets.UTF_8);
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
