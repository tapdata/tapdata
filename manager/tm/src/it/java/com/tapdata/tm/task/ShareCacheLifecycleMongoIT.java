package com.tapdata.tm.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.utils.TimeUtil;
import com.tapdata.tm.commons.schema.TransformerWsMessageResult;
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
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tapdata.tm.externalStorage.Stage8BTm09Support.COLL_CACHE_KEY_REVISIONS;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.assertHttpOk;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.cleanupMessageQueueByReceiver;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.encodeQuery;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.extractErrorCode;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.overrideDataPermissionHelper;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.restoreCollection;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.seedAvailableAgent;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.seedRawExternalStorage;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.shortTag;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.snapshotCollection;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.toJson;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("tm-l1")
@DisplayName("TM-09.4 共享缓存任务生命周期控制面（L1 真 Mongo）")
class ShareCacheLifecycleMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private TaskServiceImpl taskService;

    private MultiTenantAuthFixture.Identity adminId;
    private MultiTenantAuthFixture.Identity otherTenant;
    private ObjectId srcConnId;
    private ObjectId mongoStorageId;
    private ObjectId rocksStorageId;
    private List<Document> storageSnapshot;
    private final List<String> revisionCacheNames = new ArrayList<>();
    private final List<ObjectId> extraTaskIds = new ArrayList<>();
    private final List<String> agentProcessIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        storageSnapshot = snapshotCollection(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE);
        adminId = auth.admin("tm094-a-" + shortTag());
        otherTenant = auth.admin("tm094-b-" + shortTag());
        registerAvailableAgent("agent-sc-default-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("sc-src"), "MongoDB", "mongo-hash", Map.of(), adminId.user());
        mongoStorageId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("sc-es-mongo"))
                .append("type", "mongodb")
                .append("uri", "mongodb://u:p@127.0.0.1:27017/cache_db")
                .append("canDelete", true)
                .append("defaultStorage", false));
        rocksStorageId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("sc-es-rocks"))
                .append("type", "rocksdb")
                .append("uri", "/tmp/sc-rocks-" + shortTag())
                .append("canDelete", true)
                .append("defaultStorage", false));
    }

    @AfterEach
    void tearDown() {
        if (!revisionCacheNames.isEmpty()) {
            mongoTemplate.getCollection(COLL_CACHE_KEY_REVISIONS)
                    .deleteMany(new Document("_id", new Document("$in", revisionCacheNames)));
            revisionCacheNames.clear();
        }
        if (!extraTaskIds.isEmpty()) {
            List<String> hexIds = extraTaskIds.stream().map(ObjectId::toHexString).toList();
            mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .deleteMany(new Document("taskId", new Document("$in", hexIds)));
            mongoTemplate.getCollection(TmTestData.COLL_TASK)
                    .deleteMany(new Document("_id", new Document("$in", extraTaskIds)));
            extraTaskIds.clear();
        }
        for (String processId : agentProcessIds) {
            cleanupMessageQueueByReceiver(mongoTemplate, processId);
        }
        agentProcessIds.clear();
        restoreCollection(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE, storageSnapshot);
    }

    @Test
    @DisplayName("TM-10-07 共享缓存任务编辑与所选投影字段保真")
    void tm10_07_shouldPreserveSelectedProjectedFieldsAfterEdit() {
        String name = seed.uniqueName("sc-proj");
        ObjectId id = seedShareCacheTask(name, TaskDto.STATUS_STOP, "products", List.of("id", "name", "price"),
                "id", mongoStorageId.toHexString(), "000000000000000000000001", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("snapshotDoneAt", 12345L)));

        Map<String, Object> editBody = shareCachePayload(name, "products", List.of("id", "price"), "id,price",
                mongoStorageId.toHexString(), null, null, null);
        assertHttpOk(httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(editBody), adminId.bearerHeaders()),
                "编辑共享缓存投影字段");

        JsonNode detail = assertHttpOk(httpGet("/api/shareCache/" + id.toHexString(), adminId.bearerHeaders()),
                "读取编辑后详情");
        Document persisted = seed.findTaskDoc(id);
        List<Document> nodes = persisted.get("dag", Document.class).getList("nodes", Document.class);
        Document srcNode = nodes.stream().filter(n -> "table".equals(n.getString("type"))).findFirst().orElseThrow();
        Document cacheNode = nodes.stream().filter(n -> "mem_cache".equals(n.getString("type"))).findFirst().orElseThrow();
        assertAll("投影字段完整保真且旧版本与进度刷新",
                () -> assertEquals(List.of("id", "price"), srcNode.get("attrs", Document.class).getList("fields", String.class)),
                () -> assertEquals(List.of("id", "price"), cacheNode.getList("fields", String.class)),
                () -> assertEquals("id,price", detail.path("cacheKeys").asText()),
                () -> assertEquals(2, detail.path("fields").size()),
                () -> assertFalse(detail.path("fields").toString().contains("\"name\"")),
                () -> assertNotEquals("000000000000000000000001", cacheNode.getString("cacheKeyRevision")),
                () -> assertNull(persisted.get("snapshotDoneAt")));
    }

    @Test
    @DisplayName("TM-09.4-01 POST /api/shareCache 创建默认参数回填与缺失数据源拦截")
    void tm09_4_01_shouldApplyDefaultCacheParamsAndRejectMissingDatasource() {
        String name = seed.uniqueName("sc-create");
        Map<String, Object> body = shareCachePayload(name, "orders", List.of("id", "amount"), "id",
                mongoStorageId.toHexString(), null, null, null);
        JsonNode created = assertHttpOk(httpPostJson("/api/shareCache", toJson(body), adminId.bearerHeaders()),
                "创建共享缓存");
        String id = created.path("id").asText();
        extraTaskIds.add(new ObjectId(id));

        Document persisted = seed.findTaskDoc(new ObjectId(id));
        List<Document> nodes = persisted.get("dag", Document.class).getList("nodes", Document.class);
        Document cacheNode = nodes.stream().filter(n -> "mem_cache".equals(n.getString("type"))).findFirst().orElseThrow();
        assertAll("默认参数回填落库校验",
                () -> assertEquals(TaskDto.SYNC_TYPE_MEM_CACHE, persisted.getString("syncType")),
                () -> assertEquals(TaskDto.TYPE_CDC, persisted.getString("type")),
                () -> assertTrue(Boolean.TRUE.equals(persisted.getBoolean("shareCache"))),
                () -> assertEquals(name, cacheNode.getString("cacheName")),
                () -> assertEquals((long) Integer.MAX_VALUE, cacheNode.get("maxRows", Number.class).longValue()),
                () -> assertEquals(500, cacheNode.getInteger("maxMemory")),
                () -> assertEquals(Integer.MAX_VALUE, cacheNode.getInteger("ttl")));

        Map<String, Object> missingConn = Map.of(
                "name", seed.uniqueName("sc-miss"),
                "dag", Map.of("nodes", List.of(
                        Map.of("tableName", "orders", "connectionId", new ObjectId().toHexString(), "databaseType", "MongoDB"),
                        Map.of("cacheKeys", "id", "externalStorageId", mongoStorageId.toHexString()))));
        assertEquals("Datasource.NotFound",
                extractErrorCode(httpPostJson("/api/shareCache", toJson(missingConn), adminId.bearerHeaders())));
    }

    @Test
    @DisplayName("TM-09.4-02 共享缓存空名/重名拦截与多租户及软删隔离")
    void tm09_4_02_shouldRejectBlankAndDuplicateNamesWithTenantAndSoftDeleteIsolation() {
        String name = seed.uniqueName("sc-dup");
        ObjectId existingId = seedShareCacheTask(name, TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000002", adminId);

        assertEquals("Task.NameIsNull", extractErrorCode(httpPostJson("/api/shareCache",
                toJson(shareCachePayload("   ", "orders", List.of("id"), "id", mongoStorageId.toHexString(), null, null, null)),
                adminId.bearerHeaders())));
        assertEquals("Task.RepeatName", extractErrorCode(httpPostJson("/api/shareCache",
                toJson(shareCachePayload(name, "orders", List.of("id"), "id", mongoStorageId.toHexString(), null, null, null)),
                adminId.bearerHeaders())));

        ObjectId secondId = seedShareCacheTask(seed.uniqueName("sc-second"), TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000003", adminId);
        assertEquals("Task.RepeatName", extractErrorCode(httpPatchJson("/api/shareCache/" + secondId.toHexString(),
                toJson(shareCachePayload(name, "orders", List.of("id"), "id", mongoStorageId.toHexString(), null, null, null)),
                adminId.bearerHeaders())));

        assertHttpOk(httpPatchJson("/api/shareCache/" + existingId.toHexString(),
                toJson(shareCachePayload(name, "orders", List.of("id"), "id", mongoStorageId.toHexString(), null, null, null)),
                adminId.bearerHeaders()), "自身编辑保留原名应通过");

        String deletedName = seed.uniqueName("sc-softdel");
        ObjectId softDeletedId = seedShareCacheTask(deletedName, TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000004", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", softDeletedId), new Document("$set", new Document("is_deleted", true)));
        assertDoesNotConflict(deletedName, adminId);
        assertDoesNotConflict(name, otherTenant);
    }

    @Test
    @DisplayName("TM-09.4-03 GET /api/shareCache 列表固定过滤、connectionName 筛选与 VO 回填")
    void tm09_4_03_shouldFilterListByFixedConditionsAndConnectionName() {
        String connKeyword = "FilterConn" + shortTag();
        ObjectId matchedConn = seed.seedConnection(connKeyword, "MongoDB", "mongo-hash", Map.of(), adminId.user());
        ObjectId normalId = seedShareCacheTaskForConn(seed.uniqueName("sc-list-ok"), TaskDto.STATUS_RUNNING, false,
                TaskDto.SYNC_TYPE_MEM_CACHE, true, matchedConn, "users", List.of("id", "email"), mongoStorageId.toHexString(), adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", normalId), new Document("$set", new Document("currentEventTimestamp", 1700000000000L)));
        seedShareCacheTaskForConn(seed.uniqueName("sc-list-lc"), TaskDto.STATUS_RUNNING, false,
                TaskDto.SYNC_TYPE_LOG_COLLECTOR, true, matchedConn, "users", List.of("id"), mongoStorageId.toHexString(), adminId);
        seedShareCacheTaskForConn(seed.uniqueName("sc-list-del"), TaskDto.STATUS_RUNNING, true,
                TaskDto.SYNC_TYPE_MEM_CACHE, true, matchedConn, "users", List.of("id"), mongoStorageId.toHexString(), adminId);
        seedShareCacheTaskForConn(seed.uniqueName("sc-list-nonsc"), TaskDto.STATUS_RUNNING, false,
                TaskDto.SYNC_TYPE_MEM_CACHE, false, matchedConn, "users", List.of("id"), mongoStorageId.toHexString(), adminId);
        seedShareCacheTaskForConn(seed.uniqueName("sc-list-deleting"), TaskDto.STATUS_DELETING, false,
                TaskDto.SYNC_TYPE_MEM_CACHE, true, matchedConn, "users", List.of("id"), mongoStorageId.toHexString(), adminId);
        seedShareCacheTaskForConn(seed.uniqueName("sc-list-delfail"), TaskDto.STATUS_DELETE_FAILED, false,
                TaskDto.SYNC_TYPE_MEM_CACHE, true, matchedConn, "users", List.of("id"), mongoStorageId.toHexString(), adminId);

        String filterJson = toJson(Map.of("where", Map.of("connectionName", Map.of("$regex", connKeyword))));
        JsonNode page = assertHttpOk(httpGet("/api/shareCache?filter=" + encodeQuery(filterJson), adminId.bearerHeaders()),
                "列表过滤与 connectionName 关联筛选");
        assertEquals(1L, page.path("total").asLong());
        JsonNode item = page.path("items").get(0);
        String expectedStorageName = mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .find(new Document("_id", mongoStorageId)).first().getString("name");
        assertAll("VO 字段回填",
                () -> assertEquals(normalId.toHexString(), item.path("id").asText()),
                () -> assertEquals(connKeyword, item.path("connectionName").asText()),
                () -> assertEquals("users", item.path("tableName").asText()),
                () -> assertEquals(2, item.path("fields").size()),
                () -> assertFalse(item.path("cacheTimeAt").isNull()),
                () -> assertEquals(expectedStorageName, item.path("externalStorageName").asText()));
    }

    @Test
    @DisplayName("TM-09.4-04 GET /api/shareCache/{id} 详情字段映射、ttl 秒转天与节点缺失校验")
    void tm09_4_04_shouldReturnDetailWithTtlDaysAndRejectMissingNodes() {
        String name = seed.uniqueName("sc-detail");
        ObjectId id = seedShareCacheTask(name, TaskDto.STATUS_STOP, "customers", List.of("id", "name"),
                "id", mongoStorageId.toHexString(), "000000000000000000000010", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("shareCdcEnable", true)
                        .append("enforceShareCdc", true)
                        .append("dag.nodes.1.ttl", TimeUtil.parseDayToSeconds(7))
                        .append("dag.nodes.1.autoCreateIndex", true)
                        .append("dag.nodes.1.maxRows", 10000L)
                        .append("dag.nodes.1.maxMemory", 256)));

        JsonNode detail = assertHttpOk(httpGet("/api/shareCache/" + id.toHexString(), adminId.bearerHeaders()), "获取详情");
        assertAll("详情字段完整映射",
                () -> assertEquals("id", detail.path("cacheKeys").asText()),
                () -> assertTrue(detail.path("autoCreateIndex").asBoolean(false)),
                () -> assertEquals(2, detail.path("fields").size()),
                () -> assertEquals(10000L, detail.path("maxRows").asLong()),
                () -> assertEquals(256, detail.path("maxMemory").asInt()),
                () -> assertEquals(7, detail.path("ttl").asInt()),
                () -> assertEquals(mongoStorageId.toHexString(), detail.path("externalStorageId").asText()),
                () -> assertTrue(detail.path("shareCdcEnable").asBoolean(false)),
                () -> assertTrue(detail.path("enforceShareCdc").asBoolean(false)));

        ObjectId brokenId = new ObjectId();
        extraTaskIds.add(brokenId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", brokenId)
                .append("name", seed.uniqueName("sc-broken"))
                .append("syncType", TaskDto.SYNC_TYPE_MEM_CACHE)
                .append("shareCache", true)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of()).append("edges", List.of())));
        assertEquals("IllegalArgument",
                extractErrorCode(httpGet("/api/shareCache/" + brokenId.toHexString(), adminId.bearerHeaders())));
    }

    @Test
    @DisplayName("TM-09.4-05 PATCH /api/shareCache/{id} 权限组合控制启动与同键空间保 revision")
    void tm09_4_05_shouldControlAutoStartByPermissionsAndPreserveRevisionForEquivalentKeySpace() throws Exception {
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).updateMany(
                new Document("defaultStorage", true), new Document("$set", new Document("defaultStorage", false)));
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).updateOne(
                new Document("_id", mongoStorageId), new Document("$set", new Document("defaultStorage", true)));
        registerAvailableAgent("agent-sc-" + shortTag());

        String name = seed.uniqueName("sc-perm");
        String initRev = "0000000000000000000000aa";
        ObjectId id = seedShareCacheTask(name, TaskDto.STATUS_STOP, "orders", List.of("a", "b"),
                "a", mongoStorageId.toHexString(), initRev, adminId);

        Map<String, Object> sameSemanticDefault = shareCachePayload(name, "orders", List.of("b", "a"), "a",
                "default", null, null, null);
        try (AutoCloseable ignored = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.Edit), null)) {
            assertHttpOk(httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(sameSemanticDefault),
                    adminId.bearerHeaders()), "仅 Edit 权限更新");
        }
        Document afterEditOnly = seed.findTaskDoc(id);
        Document cacheAfterEdit = afterEditOnly.get("dag", Document.class).getList("nodes", Document.class)
                .stream().filter(n -> "mem_cache".equals(n.getString("type"))).findFirst().orElseThrow();
        assertAll("仅 Edit 不启动且等价键空间保 revision 与 type",
                () -> assertEquals(initRev, cacheAfterEdit.getString("cacheKeyRevision")),
                () -> assertEquals(TaskDto.TYPE_INITIAL_SYNC_CDC, afterEditOnly.getString("type")),
                () -> assertEquals(TaskDto.STATUS_STOP, afterEditOnly.getString("status")));

        try (AutoCloseable ignored = overrideDataPermissionHelper(
                Set.of(DataPermissionActionEnums.Edit, DataPermissionActionEnums.Start), null)) {
            assertHttpOk(httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(sameSemanticDefault),
                    adminId.bearerHeaders()), "Edit+Start 权限更新自动启动");
        }
        assertEquals(TaskDto.STATUS_WAIT_RUN, seed.findTaskDoc(id).getString("status"),
                "具备 Edit+Start 权限更新后应自动调用 start 推进状态");
    }

    @Test
    @DisplayName("TM-09.4-06 键空间/外存变更推进 cacheKeyRevision 并校验可启动态与存储类型")
    void tm09_4_06_shouldAdvanceCacheKeyRevisionAndValidateStatusAndStorageType() {
        String name = seed.uniqueName("sc-rev");
        revisionCacheNames.add(name);
        String publishedRev = "eeeeeeee0000000000000000";
        mongoTemplate.getCollection(COLL_CACHE_KEY_REVISIONS).insertOne(
                new Document("_id", name).append("revision", publishedRev));

        ObjectId id = seedShareCacheTask(name, TaskDto.STATUS_STOP, "orders", List.of("id", "sku"),
                "id", mongoStorageId.toHexString(), "000000000000000000000005", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("snapshotDoneAt", 111L)
                        .append("currentEventTimestamp", 222L)
                        .append("milestones", List.of(new Document("code", "SNAPSHOT")))));

        TaskDto prevForFlag = taskService.findById(id, adminId.user());
        TaskDto nextForFlag = taskService.findById(id, adminId.user());
        ((CacheNode) taskService.getCacheNode(nextForFlag)).setCacheKeys("id,sku,flag");
        ReflectionTestUtils.invokeMethod(taskService, "updateShareCacheKeyRevision", nextForFlag, prevForFlag);
        assertTrue(nextForFlag.isResetShareCacheTimestamps());

        Map<String, Object> keyChanged = shareCachePayload(name, "orders", List.of("id", "sku", "price"), "id,sku",
                mongoStorageId.toHexString(), null, null, null);
        assertHttpOk(httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(keyChanged), adminId.bearerHeaders()),
                "键空间变更推进 revision");
        Document updated = seed.findTaskDoc(id);
        Document cacheNode = updated.get("dag", Document.class).getList("nodes", Document.class)
                .stream().filter(n -> "mem_cache".equals(n.getString("type"))).findFirst().orElseThrow();
        String newRev = cacheNode.getString("cacheKeyRevision");
        assertAll("revision 超越历史 published 且清空进度",
                () -> assertNotNull(newRev),
                () -> assertTrue(newRev.compareTo(publishedRev) > 0, "newRev 应严格大于 publishedRev: " + newRev),
                () -> assertNull(updated.get("snapshotDoneAt")),
                () -> assertNull(updated.get("currentEventTimestamp")),
                () -> assertNull(updated.get("milestones")));

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("status", TaskDto.STATUS_WAIT_START)));
        Map<String, Object> waitStartChange = shareCachePayload(name, "orders", List.of("id", "sku", "price", "tag"), "id",
                mongoStorageId.toHexString(), null, null, null);
        assertHttpOk(httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(waitStartChange), adminId.bearerHeaders()),
                "WAIT_START 属于 TaskOpStatusEnum.to_start_status 允许修改");

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
        Map<String, Object> runningChange = shareCachePayload(name, "orders", List.of("id"), "id,x",
                mongoStorageId.toHexString(), null, null, null);
        assertEquals("Task.StartStatusInvalid", extractErrorCode(
                httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(runningChange), adminId.bearerHeaders())));

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
        Map<String, Object> rocksChange = shareCachePayload(name, "orders", List.of("id"), "id,rocks",
                rocksStorageId.toHexString(), null, null, null);
        assertEquals("Task.ShareCacheStorageUnsupported", extractErrorCode(
                httpPatchJson("/api/shareCache/" + id.toHexString(), toJson(rocksChange), adminId.bearerHeaders())));
    }

    @Test
    @DisplayName("TM-09.4-07 通用任务 DAG/节点写接口禁止篡改共享缓存节点与 revision")
    void tm09_4_07_shouldBlockGenericDagAndNodeWritesToShareCache() {
        String name = seed.uniqueName("sc-guard");
        ObjectId id = seedShareCacheTask(name, TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000009", adminId);
        TaskDto existing = taskService.findById(id, adminId.user());
        String cacheNodeId = taskService.getCacheNode(existing).getId();

        TableNode tn = new TableNode();
        tn.setId("t-1");
        tn.setConnectionId(srcConnId.toHexString());
        tn.setTableName("orders");
        CacheNode cn = new CacheNode();
        cn.setId("c-1");
        cn.setCacheName(name);
        DAG cacheDag = DAG.build(new Dag(List.of(), List.of(tn, cn)));
        TaskDto incomingWithCache = new TaskDto();
        incomingWithCache.setId(id);
        incomingWithCache.setDag(cacheDag);

        Where byIdWhere = Where.where("_id", id.toHexString());
        TransformerWsMessageResult wsResult = new TransformerWsMessageResult();
        wsResult.setTaskId(id.toHexString());
        wsResult.setDag(cacheDag);

        assertAll("全部通用写入口拦截 Task.ShareCacheUseDedicatedUpdate",
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.replaceById(id, incomingWithCache, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.replaceOrInsert(incomingWithCache, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.upsertByWhere(byIdWhere, incomingWithCache, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateByWhere(byIdWhere, incomingWithCache, adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateByWhere(byIdWhere,
                                new Document("$set", new Document("dag.nodes.1.cacheKeyRevision", "tamper")), adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateByWhere(byIdWhere,
                                new Document("$set", new Document("dag.nodes.1.catalog", "memCache")), adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateNode(id, cacheNodeId,
                                new Document("$set", new Document("type", "mem_cache")), adminId.user())).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.updateDag(incomingWithCache, adminId.user(), false)).getErrorCode()),
                () -> assertEquals("Task.ShareCacheUseDedicatedUpdate",
                        assertThrows(BizException.class, () -> taskService.saveTransformerHistory(wsResult, adminId.user(), false)).getErrorCode()));
    }

    @Test
    @DisplayName("TM-09.4-08 单任务 start/stop(force)/renew/delete 生命周期、亲和度清理与 pause 注释路由")
    void tm09_4_08_shouldExecuteSingleLifecycleClearAffinityAndRejectCommentedPauseRoute() throws Exception {
        registerAvailableAgent("agent-life-" + shortTag());
        ObjectId id = seedShareCacheTask(seed.uniqueName("sc-life"), TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000011", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("agentId", "stale-agent-id")));

        assertHttpOk(httpPutJson("/api/shareCache/start/" + id.toHexString(), "{}", adminId.bearerHeaders()), "start");
        Document afterStart = seed.findTaskDoc(id);
        assertAll("start 前清理 agentId 并推进状态",
                () -> assertNotEquals("stale-agent-id", afterStart.getString("agentId")),
                () -> assertEquals(TaskDto.STATUS_WAIT_RUN, afterStart.getString("status")));

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
        assertHttpOk(httpPutJson("/api/shareCache/stop/" + id.toHexString() + "?force=true", "{}", adminId.bearerHeaders()),
                "stop?force=true");
        assertTrue(List.of(TaskDto.STATUS_STOP, TaskDto.STATUS_STOPPING).contains(seed.findTaskDoc(id).getString("status")));

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
        assertHttpOk(httpPutJson("/api/shareCache/renew/" + id.toHexString(), "{}", adminId.bearerHeaders()), "renew");

        try (AutoCloseable ignored = overrideDataPermissionHelper(Set.of(), null)) {
            assertEquals("insufficient.permissions",
                    extractErrorCode(httpPutJson("/api/shareCache/start/" + id.toHexString(), "{}", adminId.bearerHeaders())));
            assertEquals("insufficient.permissions",
                    extractErrorCode(httpPutJson("/api/shareCache/stop/" + id.toHexString(), "{}", adminId.bearerHeaders())));
            assertEquals("insufficient.permissions",
                    extractErrorCode(httpPutJson("/api/shareCache/renew/" + id.toHexString(), "{}", adminId.bearerHeaders())));
            assertEquals("insufficient.permissions",
                    extractErrorCode(httpRequest("DELETE", "/api/shareCache/" + id.toHexString(), null, adminId.bearerHeaders())));
        }

        HttpResponse<String> pauseResp = httpPutJson("/api/shareCache/pause/" + id.toHexString(), "{}", adminId.bearerHeaders());
        assertTrue(pauseResp.statusCode() == 404 || pauseResp.statusCode() == 405,
                "pause/{id} 路由已注释，不应作为 REST 接口命中，实际 status=" + pauseResp.statusCode());

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
        assertHttpOk(httpRequest("DELETE", "/api/shareCache/" + id.toHexString(), null, adminId.bearerHeaders()), "delete");
        assertTrue(Boolean.TRUE.equals(seed.findTaskDoc(id).getBoolean("is_deleted"))
                || List.of(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED).contains(seed.findTaskDoc(id).getString("status")));
    }

    @Test
    @DisplayName("TM-09.4-09 batchStart/batchStop/batchDelete 混批部分授权逐 ID 返回结果")
    void tm09_4_09_shouldReturnPerIdResultsForMixedAuthorizationBatchOps() throws Exception {
        registerAvailableAgent("agent-batch-" + shortTag());
        ObjectId allowedId = seedShareCacheTask(seed.uniqueName("sc-b-ok"), TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000021", adminId);
        ObjectId deniedId = seedShareCacheTask(seed.uniqueName("sc-b-deny"), TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000022", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", allowedId), new Document("$set", new Document("agentId", "stale-batch-agent")));

        String idsParam = "taskIds=" + allowedId.toHexString() + "," + deniedId.toHexString();
        var original = ReflectionTestUtils.getField(com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper");
        com.tapdata.tm.permissions.IDataPermissionHelper allowOne = new com.tapdata.tm.permissions.IDataPermissionHelper() {
            private final com.tapdata.tm.permissions.IDataPermissionHelper base =
                    (com.tapdata.tm.permissions.IDataPermissionHelper) original;

            @Override
            public Set<String> mergeActions(Set<String> a, Set<String> r, List<com.tapdata.tm.commons.base.DataPermissionAction> p) {
                return base.mergeActions(a, r, p);
            }

            @Override
            public boolean setFilterConditions(boolean n, org.springframework.data.mongodb.core.query.Query q, com.tapdata.tm.config.security.UserDetail u) {
                return base.setFilterConditions(n, q, u);
            }

            @Override
            public <E extends com.tapdata.tm.base.entity.BaseEntity, D extends com.tapdata.tm.commons.base.dto.BaseDto> void convert(E e, D d) {
                base.convert(e, d);
            }

            @Override
            public void cleanAuthOfRoleDelete(Set<String> r) {
                base.cleanAuthOfRoleDelete(r);
            }

            @Override
            public <T> T check(com.tapdata.tm.config.security.UserDetail u, com.tapdata.tm.permissions.constants.DataPermissionMenuEnums m,
                               DataPermissionActionEnums a, com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums t,
                               String id, java.util.function.Supplier<T> s, java.util.function.Supplier<T> noAuth) {
                return base.check(u, m, a, t, id, s, noAuth);
            }

            @Override
            public <T, D extends com.tapdata.tm.commons.base.dto.BaseDto> T checkOfQuery(
                    com.tapdata.tm.config.security.UserDetail u,
                    com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums t,
                    DataPermissionActionEnums a,
                    java.util.function.Supplier<D> q,
                    java.util.function.Function<D, com.tapdata.tm.permissions.constants.DataPermissionMenuEnums> f,
                    java.util.function.Supplier<T> s,
                    java.util.function.Supplier<T> unAuth) {
                D dto = q.get();
                return dto != null && allowedId.equals(dto.getId()) ? s.get() : unAuth.get();
            }

            @Override
            public String signEncode(String c, String p) {
                return base.signEncode(c, p);
            }

            @Override
            public String signDecode(jakarta.servlet.http.HttpServletRequest r, String id) {
                return base.signDecode(r, id);
            }
        };
        new com.tapdata.tm.permissions.DataPermissionHelper(allowOne);
        try {
            JsonNode startMsgs = assertHttpOk(httpPutJson("/api/shareCache/batchStart?" + idsParam, "{}", adminId.bearerHeaders()),
                    "batchStart 混批");
            assertBatchDenied(startMsgs, deniedId.toHexString());
            assertNotEquals("stale-batch-agent", seed.findTaskDoc(allowedId).getString("agentId"));

            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", allowedId), new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
            JsonNode stopMsgs = assertHttpOk(httpPutJson("/api/shareCache/batchStop?" + idsParam, "{}", adminId.bearerHeaders()),
                    "batchStop 混批");
            assertBatchDenied(stopMsgs, deniedId.toHexString());
            assertTrue(List.of(TaskDto.STATUS_STOP, TaskDto.STATUS_STOPPING)
                    .contains(seed.findTaskDoc(allowedId).getString("status")),
                    "batchStop 后 allowedId 应进入 stop/stopping 态");

            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", allowedId), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
            JsonNode deleteMsgs = assertHttpOk(httpRequest("DELETE", "/api/shareCache/batchDelete?" + idsParam, null,
                    adminId.bearerHeaders()), "batchDelete 混批");
            assertBatchDenied(deleteMsgs, deniedId.toHexString());
            Document allowedAfterDelete = seed.findTaskDoc(allowedId);
            assertTrue(allowedAfterDelete == null
                    || Boolean.TRUE.equals(allowedAfterDelete.getBoolean("is_deleted"))
                    || List.of(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)
                            .contains(allowedAfterDelete.getString("status")),
                    "batchDelete 后 allowedId 应已删除或进入删除态");
            assertNotNull(seed.findTaskDoc(deniedId));
        } finally {
            new com.tapdata.tm.permissions.DataPermissionHelper((com.tapdata.tm.permissions.IDataPermissionHelper) original);
        }
    }

    @Test
    @DisplayName("TM-09.4-10 copy/update/upsertWithWhere/findOne 行为与缺少 shareCache/ID 级权限边界")
    void tm09_4_10_shouldVerifyCopyUpdateUpsertFindOneAndPermissionBoundaries() throws Exception {
        String origName = seed.uniqueName("sc-copy-orig");
        ObjectId id = seedShareCacheTask(origName, TaskDto.STATUS_STOP, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000031", adminId);

        ObjectId nonShareCacheId = new ObjectId();
        extraTaskIds.add(nonShareCacheId);
        String nonScName = seed.uniqueName("non-sc-task");
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", nonShareCacheId)
                .append("name", nonScName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("shareCache", false)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        AtomicInteger checkOfQueryCalls = new AtomicInteger();
        try (AutoCloseable ignored = overrideDataPermissionHelper(Set.of(DataPermissionActionEnums.View), checkOfQueryCalls)) {
            JsonNode copied = assertHttpOk(httpPutJson("/api/shareCache/copy/" + id.toHexString(), "{}", adminId.bearerHeaders()),
                    "copy");
            String copiedId = copied.path("id").asText();
            extraTaskIds.add(new ObjectId(copiedId));
            assertNotEquals(id.toHexString(), copiedId);

            JsonNode updatedCount = assertHttpOk(httpPostJson("/api/shareCache/update?where="
                            + encodeQuery(toJson(Map.of("_id", copiedId))),
                    toJson(Map.of("desc", "updated-desc")), adminId.bearerHeaders()), "update");
            assertEquals(1L, updatedCount.path("count").asLong());

            JsonNode upserted = assertHttpOk(httpPostJson("/api/shareCache/upsertWithWhere?where="
                            + encodeQuery(toJson(Map.of("_id", copiedId))),
                    toJson(Map.of("desc", "upserted-desc")), adminId.bearerHeaders()), "upsertWithWhere");
            assertEquals("upserted-desc", upserted.path("desc").asText());

            assertEquals(0, checkOfQueryCalls.get(), "copy/update/upsertWithWhere 未调用 dataPermissionCheckOfId");
        }

        JsonNode findOneNonSc = assertHttpOk(httpGet("/api/shareCache/findOne?filter="
                + encodeQuery(toJson(Map.of("where", Map.of("name", nonScName)))), adminId.bearerHeaders()),
                "findOne 未强制追加 shareCache=true");
        assertEquals(nonShareCacheId.toHexString(), findOneNonSc.path("id").asText());

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", nonShareCacheId), new Document("$set", new Document("is_deleted", true)));
        JsonNode findOneDeleted = assertHttpOk(httpGet("/api/shareCache/findOne?filter="
                + encodeQuery(toJson(Map.of("where", Map.of("name", nonScName)))), adminId.bearerHeaders()),
                "findOne 缺省注入 is_deleted=false 排除软删任务");
        assertTrue(isEmptyData(findOneDeleted));
    }

    @Test
    @DisplayName("TM-09.4-11 GET /api/Task/byCacheName/{cacheName} 反查与软删/非 memCache/租户隔离")
    void tm09_4_11_shouldLookupByCacheNameWithSoftDeleteCatalogAndTenantIsolation() {
        String cacheName = seed.uniqueName("lookup-cache");
        ObjectId validId = seedShareCacheTask(cacheName, TaskDto.STATUS_RUNNING, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000041", adminId);

        ObjectId deletedId = seedShareCacheTask(cacheName + "-del", TaskDto.STATUS_RUNNING, "orders", List.of("id"),
                "id", mongoStorageId.toHexString(), "000000000000000000000042", adminId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", deletedId),
                new Document("$set", new Document("is_deleted", true).append("dag.nodes.1.cacheName", cacheName + "-del-only")));

        ObjectId wrongCatalogId = new ObjectId();
        extraTaskIds.add(wrongCatalogId);
        String wrongCatalogName = cacheName + "-wrongcat";
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", wrongCatalogId)
                .append("name", wrongCatalogName)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(new Document("id", "n1")
                        .append("catalog", "processor")
                        .append("cacheName", wrongCatalogName)))
                        .append("edges", List.of())));

        JsonNode found = assertHttpOk(httpGet("/api/Task/byCacheName/" + cacheName, adminId.bearerHeaders()), "正常反查");
        assertEquals(validId.toHexString(), found.path("id").asText());
        assertTrue(isEmptyData(assertHttpOk(httpGet("/api/Task/byCacheName/" + cacheName + "-del-only", adminId.bearerHeaders()),
                "软删不返回")));
        assertTrue(isEmptyData(assertHttpOk(httpGet("/api/Task/byCacheName/" + wrongCatalogName, adminId.bearerHeaders()),
                "非 memCache 不返回")));
        assertTrue(isEmptyData(assertHttpOk(httpGet("/api/Task/byCacheName/" + cacheName, otherTenant.bearerHeaders()),
                "跨租户不返回")));
    }

    private void registerAvailableAgent(String processId) {
        agentProcessIds.add(processId);
        seedAvailableAgent(seed, processId, adminId.user());
    }

    private static boolean isEmptyData(JsonNode node) {
        return node == null || node.isNull() || node.isMissingNode();
    }

    private void assertDoesNotConflict(String name, MultiTenantAuthFixture.Identity identity) {
        ObjectId connId = seed.seedConnection(seed.uniqueName("iso-conn"), "MongoDB", "mongo-hash", Map.of(), identity.user());
        Map<String, Object> body = Map.of(
                "name", name,
                "dag", Map.of("nodes", List.of(
                        Map.of("tableName", "orders", "connectionId", connId.toHexString(), "databaseType", "MongoDB",
                                "attrs", Map.of("fields", List.of("id"))),
                        Map.of("cacheKeys", "id", "externalStorageId", mongoStorageId.toHexString()))));
        JsonNode created = assertHttpOk(httpPostJson("/api/shareCache", toJson(body), identity.bearerHeaders()),
                "隔离下同名应允许创建: " + name);
        extraTaskIds.add(new ObjectId(created.path("id").asText()));
    }

    private void assertBatchDenied(JsonNode msgs, String deniedId) {
        boolean foundDenied = false;
        for (JsonNode msg : msgs) {
            if (deniedId.equals(msg.path("id").asText())) {
                assertEquals("insufficient.permissions", msg.path("code").asText());
                foundDenied = true;
            }
        }
        assertTrue(foundDenied, "混批响应中应包含无权限任务 id=" + deniedId + ": " + msgs);
    }

    private Map<String, Object> shareCachePayload(String name, String tableName, List<String> fields, String cacheKeys,
                                                  String storageId, Integer maxRows, Integer maxMemory, Integer ttl) {
        Map<String, Object> target = new LinkedHashMap<>();
        target.put("cacheKeys", cacheKeys);
        target.put("externalStorageId", storageId);
        if (maxRows != null) {
            target.put("maxRows", maxRows);
        }
        if (maxMemory != null) {
            target.put("maxMemory", maxMemory);
        }
        if (ttl != null) {
            target.put("ttl", ttl);
        }
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("tableName", tableName);
        source.put("connectionId", srcConnId.toHexString());
        source.put("databaseType", "MongoDB");
        source.put("attrs", Map.of("fields", fields));
        return Map.of("name", name, "dag", Map.of("nodes", List.of(source, target)));
    }

    private ObjectId seedShareCacheTask(String name, String status, String tableName, List<String> fields,
                                        String cacheKeys, String storageId, String revision,
                                        MultiTenantAuthFixture.Identity owner) {
        ObjectId id = seedShareCacheTaskForConn(name, status, false, TaskDto.SYNC_TYPE_MEM_CACHE, true,
                srcConnId, tableName, fields, storageId, owner);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("dag.nodes.1.cacheKeys", cacheKeys)
                        .append("dag.nodes.1.cacheKeyRevision", revision)
                        .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)));
        return id;
    }

    private ObjectId seedShareCacheTaskForConn(String name, String status, boolean deleted, String syncType, boolean shareCache,
                                               ObjectId connId, String tableName, List<String> fields, String storageId,
                                               MultiTenantAuthFixture.Identity owner) {
        ObjectId id = new ObjectId();
        extraTaskIds.add(id);
        String srcNodeId = "src-" + id.toHexString().substring(16);
        String cacheNodeId = "cache-" + id.toHexString().substring(16);
        Document srcNode = new Document("id", srcNodeId)
                .append("type", "table")
                .append("catalog", "data")
                .append("connectionId", connId.toHexString())
                .append("tableName", tableName)
                .append("databaseType", "MongoDB")
                .append("attrs", new Document("fields", fields));
        Document cacheNode = new Document("id", cacheNodeId)
                .append("type", "mem_cache")
                .append("catalog", "memCache")
                .append("name", name)
                .append("cacheName", name)
                .append("cacheKeys", "id")
                .append("fields", fields)
                .append("externalStorageId", storageId)
                .append("maxRows", 1000L)
                .append("maxMemory", 128)
                .append("ttl", TimeUtil.parseDayToSeconds(3));
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("status", status)
                .append("syncType", syncType)
                .append("shareCache", shareCache)
                .append("is_deleted", deleted)
                .append("user_id", owner.user().getUserId())
                .append("customId", owner.user().getCustomerId())
                .append("createUser", owner.user().getUsername())
                .append("createAt", new Date())
                .append("last_updated", new Date())
                .append("dag", new Document("nodes", List.of(srcNode, cacheNode))
                        .append("edges", List.of(new Document("source", srcNodeId).append("target", cacheNodeId))));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(doc);
        return id;
    }
}
