package com.tapdata.tm.group;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.group.constant.GroupConstants;
import com.tapdata.tm.group.dto.GroupInfoDto;
import com.tapdata.tm.group.dto.GroupInfoRecordDto;
import com.tapdata.tm.group.dto.ResourceItem;
import com.tapdata.tm.group.dto.ResourceType;
import com.tapdata.tm.group.service.GroupInfoRecordService;
import com.tapdata.tm.group.service.GroupInfoService;
import com.tapdata.tm.group.vo.ExportGroupRequest;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.module.dto.ServingIndex;
import com.tapdata.tm.module.dto.ServingIndexField;
import com.tapdata.tm.module.dto.ServingIndexLandingPlan;
import com.tapdata.tm.module.dto.ServingIndexLandingReport;
import com.tapdata.tm.module.dto.ServingIndexLandingTarget;
import com.tapdata.tm.module.dto.ServingIndexLandingWorkList;
import com.tapdata.tm.module.dto.ServingIndexPlanDiffs;
import com.tapdata.tm.module.dto.ServingIndexTargetOutcome;
import com.tapdata.tm.module.dto.ServingIndexTargetReport;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.servingindex.ServingIndexLandingService;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import com.tapdata.tm.task.service.TaskServiceImpl;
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
import org.springframework.web.multipart.MultipartFile;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.*;

@Tag("tm-l1")
@DisplayName("TM-04.2 工程包（GroupInfo 27 端点）异步导出、7 类预览与 8 类分步导入 (L1 真 Mongo)")
class GroupInfoPackageLifecycleMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private GroupInfoService groupInfoService;

    @Autowired
    private GroupInfoRecordService groupInfoRecordService;

    @Autowired
    private DataSourceService dataSourceService;

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private ModulesService modulesService;

    private final List<String> touchedUserIds = new ArrayList<>();
    private final List<Object> extraUserIds = new ArrayList<>();
    private final List<Object> extraRoleIds = new ArrayList<>();
    private final List<Object> extraGroupIds = new ArrayList<>();
    private final List<Object> extraRecordIds = new ArrayList<>();
    private final List<Object> extraModuleIds = new ArrayList<>();
    private final List<Object> extraConnIds = new ArrayList<>();
    private final List<Object> extraTaskIds = new ArrayList<>();
    private final List<String> extraDropCollections = new ArrayList<>();
    private final List<String> extraMqAgents = new ArrayList<>();
    private java.util.concurrent.ScheduledExecutorService indexStubScheduler;

    @BeforeEach
    void setupProfile() {
        seed.forceBuildProfile("DAAS");
    }

    @AfterEach
    void cleanup() {
        if (indexStubScheduler != null) {
            indexStubScheduler.shutdownNow();
            indexStubScheduler = null;
        }
        if (!extraMqAgents.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                    .deleteMany(new Document("$or", List.of(
                            new Document("receiver", new Document("$in", extraMqAgents)),
                            new Document("sender", new Document("$in", extraMqAgents)))));
            extraMqAgents.clear();
        }
        for (String coll : extraDropCollections) {
            mongoTemplate.getCollection(coll).drop();
        }
        extraDropCollections.clear();
        for (String uid : touchedUserIds) {
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO_RECORD, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_CONNECTIONS, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_METADATA_INSTANCES, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_METADATA_DEFINITION, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_MODULES, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_INSPECT, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK_RECORD, uid);
        }
        Stage9ATm04Support.cleanupAuditByUsers(mongoTemplate, touchedUserIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_USER, extraUserIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_ROLE, extraRoleIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO, extraGroupIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_GROUP_INFO_RECORD, extraRecordIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_MODULES, extraModuleIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_CONNECTIONS, extraConnIds);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_TASK, extraTaskIds);
        touchedUserIds.clear();
        extraUserIds.clear();
        extraRoleIds.clear();
        extraGroupIds.clear();
        extraRecordIds.clear();
        extraModuleIds.clear();
        extraConnIds.clear();
        extraTaskIds.clear();
    }

    private UserDetail newAdmin(String tag) {
        UserDetail user = seed.seedAdminUser("ext-grp-" + tag + "-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(user.getUserId());
        return user;
    }

    private String encodeFilter(Map<String, Object> filter) {
        return URLEncoder.encode(Stage9ATm04Support.toJson(filter), StandardCharsets.UTF_8);
    }

    private HttpResponse<String> postTar(String path, String token, String fileName, byte[] tarBytes, Map<String, String> fields) {
        return httpPostMultipart(path, "file", fileName, tarBytes, "application/x-tar", fields, bearerHeaders(token));
    }

    private HttpResponse<String> postTarWithVault(String path, String token, byte[] tarBytes, byte[] vaultBytes, boolean sync) {
        String boundary = "----TapDataVaultIt" + Stage9ATm04Support.shortTag();
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try {
            out.write(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"sync\"\r\n\r\n" + sync + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"file\"; filename=\"pkg.tar\"\r\nContent-Type: application/x-tar\r\n\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(tarBytes);
            out.write("\r\n".getBytes(StandardCharsets.UTF_8));
            if (vaultBytes != null) {
                out.write(("--" + boundary + "\r\nContent-Disposition: form-data; name=\"vault\"; filename=\"vault.json\"\r\nContent-Type: application/json\r\n\r\n").getBytes(StandardCharsets.UTF_8));
                out.write(vaultBytes);
                out.write("\r\n".getBytes(StandardCharsets.UTF_8));
            }
            out.write(("--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
            java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder(java.net.URI.create(baseHttpUrl() + path))
                    .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                    .header("Authorization", "Bearer " + token)
                    .header("Accept-Language", "en-US")
                    .header("User-Agent", DEFAULT_BROWSER_USER_AGENT)
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofByteArray(out.toByteArray()))
                    .build();
            return java.net.http.HttpClient.newBuilder()
                    .version(java.net.http.HttpClient.Version.HTTP_1_1)
                    .build()
                    .send(req, HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new IllegalStateException("上传 tar+vault 失败", e);
        }
    }

    private AutoCloseable denyMenusIfOss(Set<DataPermissionMenuEnums> deniedMenus, Set<DataPermissionActionEnums> deniedActions) {
        if (isEnterpriseRuntime()) {
            return () -> {};
        }
        IDataPermissionHelper original = (IDataPermissionHelper) ReflectionTestUtils.getField(
                DataPermissionHelper.class, "iDataPermissionHelper");
        IDataPermissionHelper delegate = new IDataPermissionHelper() {
            @Override
            public Set<String> mergeActions(Set<String> actions, Set<String> roleIds,
                                            List<com.tapdata.tm.commons.base.DataPermissionAction> permissionItems) {
                return original.mergeActions(actions, roleIds, permissionItems);
            }

            @Override
            public boolean setFilterConditions(boolean need2SetFilter,
                                               org.springframework.data.mongodb.core.query.Query query,
                                               UserDetail userDetail) {
                return original.setFilterConditions(need2SetFilter, query, userDetail);
            }

            @Override
            public <E extends com.tapdata.tm.base.entity.BaseEntity, D extends com.tapdata.tm.commons.base.dto.BaseDto> void convert(E entity, D dto) {
                original.convert(entity, dto);
            }

            @Override
            public void cleanAuthOfRoleDelete(Set<String> roleIds) {
                original.cleanAuthOfRoleDelete(roleIds);
            }

            @Override
            public <T> T check(UserDetail userDetail,
                               DataPermissionMenuEnums menuEnums,
                               DataPermissionActionEnums actionEnums,
                               DataPermissionDataTypeEnums dataTypeEnums,
                               String id,
                               Supplier<T> supplier,
                               Supplier<T> noAuthSupplier) {
                if (deniedMenus.contains(menuEnums) && deniedActions.contains(actionEnums)) {
                    return noAuthSupplier.get();
                }
                return supplier.get();
            }

            @Override
            public <T, D extends com.tapdata.tm.commons.base.dto.BaseDto> T checkOfQuery(UserDetail userDetail,
                                                                                         DataPermissionDataTypeEnums dataTypeEnums,
                                                                                         DataPermissionActionEnums actionEnums,
                                                                                         Supplier<D> querySupplier,
                                                                                         Function<D, DataPermissionMenuEnums> menuEnumsFun,
                                                                                         Supplier<T> supplier,
                                                                                         Supplier<T> unAuthSupplier) {
                D dto = querySupplier.get();
                DataPermissionMenuEnums menu = dto == null ? DataPermissionMenuEnums.ProjectManagement : menuEnumsFun.apply(dto);
                if (deniedMenus.contains(menu) && deniedActions.contains(actionEnums)) {
                    return unAuthSupplier.get();
                }
                return supplier.get();
            }

            @Override
            public String signEncode(String currentId, String parentId) {
                return original.signEncode(currentId, parentId);
            }

            @Override
            public String signDecode(jakarta.servlet.http.HttpServletRequest request, String id) {
                return original.signDecode(request, id);
            }
        };
        new DataPermissionHelper(delegate);
        return () -> new DataPermissionHelper(original);
    }

    private ObjectId seedRichGroupConn(String name, String hash, Map<String, Object> config, UserDetail owner) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("status", "ready")
                .append("connection_type", "source_target")
                .append("database_type", "Mysql")
                .append("pdkType", "pdk")
                .append("pdkHash", hash)
                .append("definitionPdkAPIVersion", "1.0.0")
                .append("database_host", "10.1.0.1")
                .append("database_port", 3306)
                .append("database_username", "grp_user")
                .append("database_password", "GrpPwd#123")
                .append("config", new Document(config))
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        seed.seedRawBson(TmTestData.COLL_CONNECTIONS, doc);
        return id;
    }

    private byte[] exportGroupTar(String token, String groupId, Boolean removeSensitiveData) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("groupIds", List.of(groupId));
        body.put("groupTransferType", "FILE");
        if (removeSensitiveData != null) {
            body.put("removeSensitiveData", removeSensitiveData);
        }
        try {
            java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder(java.net.URI.create(baseHttpUrl() + "/api/groupInfo/batch/load"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + token)
                    .header("Accept-Language", "en-US")
                    .header("User-Agent", DEFAULT_BROWSER_USER_AGENT)
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(Stage9ATm04Support.toJson(body)))
                    .build();
            HttpResponse<byte[]> resp = java.net.http.HttpClient.newHttpClient()
                    .send(req, HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, resp.statusCode(), "导出分组应返回 200");
            return resp.body();
        } catch (Exception e) {
            throw new IllegalStateException("导出分组请求失败", e);
        }
    }

    @Test
    @DisplayName("TM-04.2-01 工程分组 CRUD、groupList 聚合资源名称与独占资源跨分组冲突拦截")
    void shouldCrudGroupListNamesAndRejectExclusiveResourceConflict() {
        UserDetail admin = newAdmin("04201");
        String token = seed.seedAccessToken(admin);
        String hash = "mysql-grp-" + Stage9ATm04Support.shortTag();
        ObjectId connId = seedRichGroupConn(seed.uniqueName("conn-04201"), hash, Map.of("host", "127.0.0.1"), admin);
        String taskName = seed.uniqueName("task-04201");
        ObjectId taskId = seed.seedMigrateTask(taskName, "edit", connId, connId, List.of("t1"), admin);
        String apiName = seed.uniqueName("api-04201");
        ObjectId modId = Stage9ATm04Support.seedModuleDoc(seed, apiName, connId, "conn-04201", "t1", "/v1/orders", "pending", admin);

        Map<String, Object> groupA = Map.of(
                "name", seed.uniqueName("grp-a"),
                "description", "group A",
                "resourceItemList", List.of(
                        Map.of("id", taskId.toHexString(), "type", "MIGRATE_TASK"),
                        Map.of("id", modId.toHexString(), "type", "MODULE")));
        JsonNode createdA = Stage9ATm04Support.assertHttpOk(
                httpPostJson("/api/groupInfo", Stage9ATm04Support.toJson(groupA), bearerHeaders(token)), "创建分组 A");
        String groupAId = createdA.path("id").asText();
        extraGroupIds.add(new ObjectId(groupAId));

        JsonNode listData = Stage9ATm04Support.assertHttpOk(
                httpGet("/api/groupInfo/groupList?filter=" + encodeFilter(Map.of("where", Map.of("name", groupA.get("name")))), bearerHeaders(token)),
                "groupList 查询");
        JsonNode items = listData.path("items").get(0).path("resourceItemList");
        assertEquals(taskName, items.get(0).path("name").asText());
        assertEquals(apiName, items.get(1).path("name").asText());

        Map<String, Object> updateSelf = new LinkedHashMap<>(groupA);
        updateSelf.put("id", groupAId);
        updateSelf.put("description", "group A updated");
        Stage9ATm04Support.assertHttpOk(
                httpPatchJson("/api/groupInfo", Stage9ATm04Support.toJson(updateSelf), bearerHeaders(token)),
                "更新分组 A 自身应因 excludeGroupId 放行");

        Map<String, Object> groupB = Map.of(
                "name", seed.uniqueName("grp-b"),
                "resourceItemList", List.of(Map.of("id", taskId.toHexString(), "type", "MIGRATE_TASK")));
        HttpResponse<String> conflict = httpPostJson("/api/groupInfo", Stage9ATm04Support.toJson(groupB), bearerHeaders(token));
        assertEquals("Group.Resource.AlreadyInGroup", Stage9ATm04Support.extractCode(conflict));
    }

    @Test
    @DisplayName("TM-04.2-02 逻辑删除分组释放归属与 removeResourceReferences 级联解绑 resourceItemList 引用")
    void shouldSoftDeleteGroupAndVerifyRemoveResourceReferences() {
        UserDetail admin = newAdmin("04202");
        String token = seed.seedAccessToken(admin);
        ObjectId connId = seedRichGroupConn(seed.uniqueName("conn-04202"), "h-04202", Map.of(), admin);
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("task-04202"), "edit", connId, connId, List.of("t1"), admin);
        ObjectId modId = Stage9ATm04Support.seedModuleDoc(seed, seed.uniqueName("api-04202"), connId, "c", "t1", "/v1/a", "pending", admin);

        // 经真实 POST /api/groupInfo 创建分组（Spring Data 将 ResourceItem.id 落库为 ObjectId _id）
        JsonNode created = Stage9ATm04Support.assertHttpOk(
                httpPostJson("/api/groupInfo", Stage9ATm04Support.toJson(Map.of(
                        "name", seed.uniqueName("grp-del"),
                        "resourceItemList", List.of(
                                Map.of("id", taskId.toHexString(), "type", "MIGRATE_TASK"),
                                Map.of("id", modId.toHexString(), "type", "MODULE")))),
                        bearerHeaders(token)),
                "创建待删分组");
        ObjectId grpId = new ObjectId(created.path("id").asText());
        extraGroupIds.add(grpId);

        groupInfoService.removeResourceReferences(List.of(modId.toHexString()), admin);
        Document afterPull = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
        List<Document> refs = afterPull.getList("resourceItemList", Document.class);
        assertEquals(1, refs.size(), "removeResourceReferences 应移除 MODULE 并保留 MIGRATE_TASK");
        assertEquals(taskId, refs.get(0).getObjectId("_id"));

        Stage9ATm04Support.assertHttpOk(
                httpRequest("DELETE", "/api/groupInfo/" + grpId.toHexString(), null, bearerHeaders(token)),
                "逻辑删除分组");
        Document deletedDoc = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
        assertEquals(true, deletedDoc.getBoolean("is_deleted"));
        assertNotNull(seed.findTaskDoc(taskId), "底层任务实体应保持存活");

        Map<String, Object> newGroup = Map.of(
                "name", seed.uniqueName("grp-rebind"),
                "resourceItemList", List.of(Map.of("id", taskId.toHexString(), "type", "MIGRATE_TASK")));
        JsonNode rebound = Stage9ATm04Support.assertHttpOk(
                httpPostJson("/api/groupInfo", Stage9ATm04Support.toJson(newGroup), bearerHeaders(token)),
                "释放后重绑新分组");
        extraGroupIds.add(new ObjectId(rebound.path("id").asText()));
    }

    @Test
    @DisplayName("TM-04.2-03 FILE 整包导出 tar 完整性、export-manifest.json 标记与记录落库")
    void shouldExportFullGroupTarWithManifestAndRecord() {
        UserDetail admin = newAdmin("04203");
        String token = seed.seedAccessToken(admin);
        String hash = "mysql-grp-" + Stage9ATm04Support.shortTag();
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);
        ObjectId connId = seedRichGroupConn(seed.uniqueName("conn-04203"), hash, Map.of("host", "10.0.0.3", "password", "FileExpPwd#03"), admin);
        Stage9ATm04Support.seedDatabaseMetadata(seed, connId, "conn-04203", admin);
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("mig-04203"), "edit", connId, connId, List.of("t1"), admin);
        ObjectId syncId = seed.seedSyncTask(seed.uniqueName("syn-04203"), "edit", connId, "s1", connId, "t1", admin);
        ObjectId modId = Stage9ATm04Support.seedModuleDoc(seed, seed.uniqueName("api-04203"), connId, "c", "t1", "/v1/p", "pending", admin);
        ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("grp-exp"), List.of(
                new Document("id", taskId.toHexString()).append("type", "MIGRATE_TASK"),
                new Document("id", syncId.toHexString()).append("type", "SYNC_TASK"),
                new Document("id", modId.toHexString()).append("type", "MODULE")), null, admin);

        byte[] unmaskedTar = exportGroupTar(token, grpId.toHexString(), null);
        Map<String, byte[]> unmaskedEntries = Stage9ATm04Support.readTar(unmaskedTar);
        assertTrue(unmaskedEntries.containsKey("GroupInfo.json"));
        assertTrue(unmaskedEntries.containsKey(GroupConstants.PACKAGE_MANIFEST_FILE));
        assertTrue(unmaskedEntries.keySet().stream().anyMatch(k -> k.endsWith("_Connection_Config.json")));
        assertTrue(unmaskedEntries.keySet().stream().anyMatch(k -> k.endsWith("_MigrateTask.json")));
        assertTrue(unmaskedEntries.keySet().stream().anyMatch(k -> k.endsWith("_SyncTask.json")));
        assertTrue(unmaskedEntries.keySet().stream().anyMatch(k -> k.endsWith("_Module.json")));
        JsonNode unmaskedManifest = Stage9ATm04Support.parseJson(new String(unmaskedEntries.get(GroupConstants.PACKAGE_MANIFEST_FILE), StandardCharsets.UTF_8));
        assertFalse(unmaskedManifest.path("secretsMasked").asBoolean(true), "FILE 默认 secretsMasked 应为 false");
        String groupInfoRaw = new String(unmaskedEntries.get("GroupInfo.json"), StandardCharsets.UTF_8);
        assertTrue(groupInfoRaw.contains(grpId.toHexString()));
        assertTrue(groupInfoRaw.contains(admin.getUserId()));

        byte[] maskedTar = exportGroupTar(token, grpId.toHexString(), true);
        Map<String, byte[]> maskedEntries = Stage9ATm04Support.readTar(maskedTar);
        JsonNode maskedManifest = Stage9ATm04Support.parseJson(new String(maskedEntries.get(GroupConstants.PACKAGE_MANIFEST_FILE), StandardCharsets.UTF_8));
        assertTrue(maskedManifest.path("secretsMasked").asBoolean(false), "removeSensitiveData=true 时 secretsMasked 应为 true");
        String maskedConnJson = new String(
                maskedEntries.entrySet().stream()
                        .filter(e -> e.getKey().endsWith("_Connection_Config.json"))
                        .findFirst().orElseThrow().getValue(),
                StandardCharsets.UTF_8);
        ItAssertions.assertNoSecretLeaked(maskedConnJson, "GrpPwd#123");

        Document rec = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO_RECORD)
                .find(new Document("type", "export").append("user_id", admin.getUserId())).first();
        assertNotNull(rec);
        assertEquals("completed", rec.getString("status"));

        ExportGroupRequest missingReq = new ExportGroupRequest();
        missingReq.setGroupIds(List.of(new ObjectId().toHexString()));
        missingReq.setGroupTransferType(com.tapdata.tm.group.service.transfer.GroupTransferType.FILE);
        BizException ex = assertThrows(BizException.class, () -> groupInfoService.exportGroupInfos(null, missingReq, admin));
        assertEquals("GroupInfo.Not.Found", ex.getErrorCode());
    }

    @Test
    @DisplayName("TM-04.2-04 整包异步导入 5 阶段推进至 completed、状态查询与记录分页（含跨用户 importEntity NPE 探测）")
    void shouldExecuteAsyncGroupImportAndExposeStatusAndRecordList() {
        UserDetail owner = newAdmin("04204-owner");
        UserDetail operator = newAdmin("04204-op");
        String ownerToken = seed.seedAccessToken(owner);
        String opToken = seed.seedAccessToken(operator);
        String hash = "mysql-grp-" + Stage9ATm04Support.shortTag();
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        ObjectId connId = seedRichGroupConn(seed.uniqueName("conn-04204"), hash, Map.of("host", "127.0.0.1"), owner);
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("task-04204"), "edit", connId, connId, List.of("t1"), owner);
        ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("grp-async"), List.of(
                new Document("id", taskId.toHexString()).append("type", "MIGRATE_TASK")), null, owner);

        byte[] tarBytes = exportGroupTar(ownerToken, grpId.toHexString(), false);
        // 清空目标分组与任务模拟整包导入（owner 执行验证 5 阶段 100%/completed）
        mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO).deleteOne(new Document("_id", grpId));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteOne(new Document("_id", taskId));

        JsonNode importResp = Stage9ATm04Support.assertHttpOk(
                postTar("/api/groupInfo/batch/import", ownerToken, "group.tar", tarBytes, Map.of("importMode", "group_import")),
                "触发整包异步导入");
        String recordId = importResp.path("recordId").asText();
        assertFalse(recordId.isBlank());
        extraRecordIds.add(new ObjectId(recordId));

        awaitUntil(Duration.ofSeconds(15), () -> {
            HttpResponse<String> statusResp = httpGet("/api/groupInfo/getGroupImportStatus/" + recordId, bearerHeaders(ownerToken));
            if (statusResp.statusCode() != 200) return false;
            JsonNode d = Stage9ATm04Support.parseJson(statusResp.body()).path("data");
            String st = d.path("status").asText();
            return "completed".equals(st) || "failed".equals(st);
        }, "等待整包异步导入到达终态");

        JsonNode finalStatus = Stage9ATm04Support.assertHttpOk(
                httpGet("/api/groupInfo/getGroupImportStatus/" + recordId, bearerHeaders(ownerToken)), "查询导入终态");
        assertEquals("completed", finalStatus.path("status").asText());
        assertEquals(100, finalStatus.path("progress").asInt());

        Document restoredGroup = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
        assertNotNull(restoredGroup);
        assertEquals(owner.getUserId(), restoredGroup.getString("user_id"), "Stage 5 应还原原 user_id");

        // 跨租户覆盖已有任务探测：当目标库仍存在 customId=owner 的任务时，TaskRepository#importEntity:65 按 operator 的 customId 查回返回 null 致 handleGroupImportTaskMode:4735 NPE
        mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO).deleteOne(new Document("_id", grpId));
        JsonNode crossImportResp = Stage9ATm04Support.assertHttpOk(
                postTar("/api/groupInfo/batch/import", opToken, "group-cross.tar", tarBytes, Map.of("importMode", "group_import")),
                "触发跨用户整包异步导入");
        String crossRecId = crossImportResp.path("recordId").asText();
        extraRecordIds.add(new ObjectId(crossRecId));
        awaitUntil(Duration.ofSeconds(15), () -> {
            Document rec = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO_RECORD, new ObjectId(crossRecId));
            return rec != null && ("completed".equals(rec.getString("status")) || "failed".equals(rec.getString("status")));
        }, "等待跨用户整包导入到达终态");
        Document crossRec = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO_RECORD, new ObjectId(crossRecId));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#21/TM-DEF-154",
                "目标库已存在原 owner customId 的任务时，TaskRepository#importEntity:65 按操作者 customId 查回返回 null，导致 handleGroupImportTaskMode:4735 NPE",
                "but was: <failed>",
                () -> assertEquals("completed", crossRec.getString("status")));

        HttpResponse<String> missingStatus = httpGet("/api/groupInfo/getGroupImportStatus/" + new ObjectId().toHexString(), bearerHeaders(ownerToken));
        assertEquals("GroupInfo.Not.Found", Stage9ATm04Support.extractCode(missingStatus));

        JsonNode recPage = Stage9ATm04Support.assertHttpOk(
                httpGet("/api/groupInfo/record/list?filter=" + encodeFilter(Map.of("limit", 10, "skip", 0)), bearerHeaders(ownerToken)),
                "记录分页查询");
        assertTrue(recPage.path("total").asLong() >= 1L);
    }

    @Test
    @DisplayName("TM-04.2-05 全量聚合预览（/preview）新旧 tar 格式与独立 .json 兼容且零写入副作用")
    void shouldPreviewOldNewTarAndRawJsonWithZeroWrites() {
        UserDetail admin = newAdmin("04205");
        String token = seed.seedAccessToken(admin);

        ObjectId connId = new ObjectId();
        Map<String, Object> connObj = Map.of("id", connId.toHexString(), "name", "prev-conn", "database_type", "Mysql", "connection_type", "source_target", "config", Map.of("host", "10.0.0.5"));
        ObjectId taskId = new ObjectId();
        Map<String, Object> taskObj = Map.of("id", taskId.toHexString(), "name", "prev-task", "syncType", "migrate", "type", "initial_sync+cdc");
        ObjectId modId = new ObjectId();
        Map<String, Object> modObj = Map.of("id", modId.toHexString(), "name", "prev-api", "path", "/v1/prev", "connectionName", "prev-conn", "tableName", "orders");

        // 新格式（nested json 对象 + {id}_xxx.json）
        byte[] newTar = Stage9ATm04Support.buildTar(Map.of(
                "Connection/" + connId.toHexString() + "_Connection_Config.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Connections", "json", connObj)))),
                "Task/" + taskId.toHexString() + "_MigrateTask.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Task", "json", taskObj)))),
                "API/" + modId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", modObj))))));
        JsonNode newPrev = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview", token, "new.tar", newTar, Map.of()), "新格式预览");
        assertEquals(1, newPrev.path("connections").path("add").size());
        assertEquals(1, newPrev.path("tasks").path("add").size());
        assertEquals(1, newPrev.path("apis").path("add").size());

        // 旧格式（转义字符串 json）
        byte[] oldTar = Stage9ATm04Support.buildTar(Map.of(
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(new TaskUpAndLoadDto("Connections", Stage9ATm04Support.toJson(connObj))))),
                "MigrateTask.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(new TaskUpAndLoadDto("Task", Stage9ATm04Support.toJson(taskObj)))))));
        JsonNode oldPrev = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview", token, "old.tar", oldTar, Map.of()), "旧格式预览");
        assertEquals(1, oldPrev.path("connections").path("add").size());
        assertEquals(1, oldPrev.path("tasks").path("add").size());

        // 独立 .json
        HttpResponse<String> jsonPrevResp = httpPostMultipart(
                "/api/groupInfo/preview", "file", "Connection.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Connections", "json", connObj)))),
                "application/json", Map.of(), bearerHeaders(token));
        JsonNode jsonPrev = Stage9ATm04Support.assertHttpOk(jsonPrevResp, "独立 JSON 预览");
        assertEquals(1, jsonPrev.path("connections").path("add").size());

        assertNull(seed.findDocById(TmTestData.COLL_CONNECTIONS, connId));
        assertNull(seed.findDocById(TmTestData.COLL_TASK, taskId));
        assertNull(seed.findDocById(Stage9ATm04Support.COLL_MODULES, modId));
    }

    @Test
    @DisplayName("TM-04.2-06 连接预览（/preview/connections）增改识别、FieldChange 与脱敏/Vault 对齐")
    void shouldPreviewConnectionDiffWithVaultAndMaskedSecretPreservation() {
        UserDetail admin = newAdmin("04206");
        String token = seed.seedAccessToken(admin);
        String hash = "mysql-grp-" + Stage9ATm04Support.shortTag();
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), Stage9ATm04Support.mysqlPasswordProperties());

        ObjectId existingId = seedRichGroupConn("PREV_CONN", hash, Map.of("host", "10.0.0.1", "password", "SameSecret#06"), admin);
        ObjectId newConnId = new ObjectId();

        Map<String, Object> unchangedMasked = Map.of(
                "id", existingId.toHexString(), "name", "PREV_CONN", "database_type", "Mysql", "connection_type", "source_target",
                "pdkHash", hash, "database_host", "", "database_username", "", "database_password", "", "database_uri", "",
                "config", Map.of("host", "10.0.0.1", "password", ""));
        Map<String, Object> newConn = Map.of(
                "id", newConnId.toHexString(), "name", "NEW_CONN", "database_type", "Mysql", "connection_type", "source_target",
                "pdkHash", hash, "config", Map.of("host", "10.0.0.2"));
        byte[] tarUnchanged = Stage9ATm04Support.buildTar(Map.of(
                "export-manifest.json", Stage9ATm04Support.utf8("{\"secretsMasked\":true}"),
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Connections", "json", unchangedMasked),
                        Map.of("collectionName", "Connections", "json", newConn))))));
        JsonNode diff1 = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/connections", token, "c1.tar", tarUnchanged, Map.of()), "脱敏未变更预览");
        assertEquals(1, diff1.path("add").size());
        assertEquals("Mysql", diff1.path("add").get(0).path("databaseType").asText());
        assertEquals(0, diff1.path("update").size(), "脱敏未变更凭据不应误报为 update");

        Map<String, Object> changedConn = Map.of(
                "id", existingId.toHexString(), "name", "PREV_CONN", "database_type", "Mysql", "connection_type", "source_target",
                "pdkHash", hash, "config", Map.of("host", "10.0.0.99", "password", ""));
        byte[] tarChanged = Stage9ATm04Support.buildTar(Map.of(
                "export-manifest.json", Stage9ATm04Support.utf8("{\"secretsMasked\":true}"),
                "vault.json", Stage9ATm04Support.utf8("{\"PREV_CONN_PASSWORD\":\"SameSecret#06\"}"),
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Connections", "json", changedConn))))));
        JsonNode diff2 = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/connections", token, "c2.tar", tarChanged, Map.of()), "配置变更预览");
        assertEquals(1, diff2.path("update").size());
        assertTrue(diff2.path("update").get(0).path("changes").size() >= 1);
    }

    @Test
    @DisplayName("TM-04.2-07 任务/迁移/同步 3 类预览隔离、忽略运行态差异与软删恢复识别")
    void shouldIsolateTaskPreviewsIgnoreRuntimeStateAndDetectSoftDeleteRestore() {
        UserDetail admin = newAdmin("04207");
        String token = seed.seedAccessToken(admin);
        ObjectId connId = seedRichGroupConn(seed.uniqueName("c-04207"), "h-04207", Map.of(), admin);

        ObjectId migId = seed.seedMigrateTask(seed.uniqueName("mig-04207"), "running", connId, connId, List.of("t1"), admin);
        ObjectId synId = seed.seedSyncTask(seed.uniqueName("syn-04207"), "edit", connId, "s1", connId, "t1", admin);
        ObjectId delMigId = seed.seedMigrateTask(seed.uniqueName("mig-del-04207"), "deleting", connId, connId, List.of("t2"), admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", delMigId), new Document("$set", new Document("is_deleted", true)));

        TaskDto migDto = taskService.findById(migId, admin);
        migDto.setStatus("edit");
        migDto.setReadBatchSize(555);
        migDto.getDag().getNodes().get(0).setName("renamed-source-db");
        TaskDto synDto = taskService.findById(synId, admin);
        TaskDto delDto = taskService.findById(delMigId, admin);

        byte[] tar = Stage9ATm04Support.buildTar(Map.of(
                "MigrateTask.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(migDto)),
                        new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(delDto))))),
                "SyncTask.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(synDto)))))));

        JsonNode allDiff = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/tasks", token, "t.tar", tar, Map.of()), "全部任务预览");
        assertEquals(1, allDiff.path("add").size(), "软删任务应归入 add（恢复）");
        assertEquals(1, allDiff.path("update").size(), "仅变更 readBatchSize 的迁移任务进 update");
        assertFalse(allDiff.path("update").get(0).path("dagChangeDetail").isMissingNode(), "DAG 节点变更应输出 dagChangeDetail");

        JsonNode migDiff = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/migrate/tasks", token, "t.tar", tar, Map.of()), "迁移预览");
        assertEquals(1, migDiff.path("add").size());
        assertEquals(1, migDiff.path("update").size());

        JsonNode synDiff = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/sync/tasks", token, "t.tar", tar, Map.of()), "同步预览");
        assertEquals(0, synDiff.path("add").size());
        assertEquals(0, synDiff.path("update").size(), "未变更同步任务不应误报 update");
    }

    @Test
    @DisplayName("TM-04.2-08 API 模块预览（/preview/apis）字段归约比对与新增项展示属性保真")
    void shouldNormalizeApiFieldsAndPreserveDisplayAttributesOnAdd() {
        UserDetail admin = newAdmin("04208");
        String token = seed.seedAccessToken(admin);
        ObjectId connId = seedRichGroupConn("API_CONN", "h-04208", Map.of(), admin);
        ObjectId existingModId = Stage9ATm04Support.seedModuleDoc(seed, "EXISTING_API", connId, "API_CONN", "orders", "/v1/orders", "active", admin);
        ModulesDto existingMod = modulesService.findById(existingModId, admin);
        Map<String, Object> sameModMap = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(existingMod), new com.fasterxml.jackson.core.type.TypeReference<>() {});
        sameModMap.put("id", existingModId.toHexString());
        sameModMap.put("status", "pending");

        ObjectId newModId = new ObjectId();
        Map<String, Object> newModMap = Map.of(
                "id", newModId.toHexString(), "name", "NEW_API", "path", "/v1/new",
                "connectionName", "API_CONN", "tableName", "items",
                "fields", List.of(Map.of("field_name", "id", "field_alias", "itemId")));

        byte[] tarSame = Stage9ATm04Support.buildTar(Map.of(
                "Module.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Modules", "json", sameModMap),
                        Map.of("collectionName", "Modules", "json", newModMap))))));
        JsonNode diff = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/apis", token, "a.tar", tarSame, Map.of()), "API 预览");
        assertEquals(0, diff.path("update").size(), () -> "排除字段与元数据抖动不应误报 update，实际: " + diff.path("update").toString());
        assertEquals(1, diff.path("add").size());
        JsonNode added = diff.path("add").get(0);
        assertEquals("/v1/new", added.path("apiPath").asText());
        assertEquals("API_CONN", added.path("apiConnectionName").asText());
        assertEquals("items", added.path("apiTableName").asText());

        Map<String, Object> aliasChangedMap = new LinkedHashMap<>(sameModMap);
        aliasChangedMap.put("fields", List.of(Map.of("field_name", "id", "field_alias", "idAliasNew", "data_type", "string")));
        byte[] tarAliasChanged = Stage9ATm04Support.buildTar(Map.of(
                "Module.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Modules", "json", aliasChangedMap))))));
        JsonNode aliasDiff = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/apis", token, "a2.tar", tarAliasChanged, Map.of()), "API 别名变更预览");
        assertEquals(1, aliasDiff.path("update").size(), "修改 field_alias 必须进入 update");
    }

    @Test
    @DisplayName("TM-04.2-09 服务型索引干跑预览（/preview/indexes）乐观计划、手工语句与标红契约")
    void shouldPreviewIndexesPendingPlansAndFlagProblems() throws Exception {
        UserDetail admin = newAdmin("04209");
        String token = seed.seedAccessToken(admin);
        ObjectId pkgConnId = new ObjectId();
        ObjectId modId = new ObjectId();
        Map<String, Object> modWithIdx = Map.of(
                "id", modId.toHexString(),
                "name", "IDX_API",
                "datasource", pkgConnId.toHexString(),
                "connectionName", "MONGO_TARGET",
                "tableName", "orders",
                "servingIndexes", List.of(Map.of(
                        "name", "idx_order_no",
                        "unique", false,
                        "fields", List.of(Map.of("field", "order_no", "direction", "ASC")))));
        Map<String, Object> connPayload = Map.of(
                "id", pkgConnId.toHexString(),
                "name", "MONGO_TARGET",
                "database_type", "MongoDB",
                "connection_type", "source_target");

        // 首次部署：包内有连接但目标暂无 -> pendingRows 乐观计划 + 手工建索引命令
        byte[] pendingTar = Stage9ATm04Support.buildTar(Map.of(
                "Connection/" + pkgConnId.toHexString() + "_Connection_Config.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Connections", "json", connPayload)))),
                "API/" + modId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", modWithIdx))))));
        JsonNode pendingData = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/preview/indexes", token, "idx1.tar", pendingTar, Map.of()), "乐观计划预览");
        assertEquals(1, pendingData.path("add").size());
        assertFalse(pendingData.path("commands").isEmpty(), "MongoDB 目标应附带手工建索引命令");

        // 包内与目标均无连接 -> ServingIndex.Landing.HasProblems 且保留 data
        byte[] unresolvedTar = Stage9ATm04Support.buildTar(Map.of(
                "API/" + modId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", modWithIdx))))));
        HttpResponse<String> unresolvedResp = postTar("/api/groupInfo/preview/indexes", token, "idx2.tar", unresolvedTar, Map.of());
        assertEquals(ServingIndexPlanDiffs.ERROR_CODE, Stage9ATm04Support.extractCode(unresolvedResp));
        assertFalse(Stage9ATm04Support.parseJson(unresolvedResp.body()).path("data").path("report").isMissingNode());

        // 超过 Mongo 64 上限标红
        ServingIndexLandingService stub = mock(ServingIndexLandingService.class);
        ServingIndexLandingReport exceedsReport = new ServingIndexLandingReport();
        ServingIndexTargetReport tr = new ServingIndexTargetReport();
        tr.setConnectionId(pkgConnId.toHexString());
        tr.setConnectionName("MONGO_TARGET");
        tr.setTableName("orders");
        tr.setLevel(ServingIndexTargetReport.IndexCountLevel.EXCEEDS_LIMIT);
        tr.setProjectedCount(65);
        exceedsReport.getTargets().add(tr);
        when(stub.preview(anyList(), anyMap(), any())).thenReturn(exceedsReport);
        ObjectId liveConn = seed.seedConnection("MONGO_LIVE", "MongoDB", "m-hash", Map.of(), admin);
        extraConnIds.add(liveConn);
        Map<String, Object> modLive = new LinkedHashMap<>(modWithIdx);
        modLive.put("datasource", liveConn.toHexString());
        byte[] liveTar = Stage9ATm04Support.buildTar(Map.of(
                "Connection/" + liveConn.toHexString() + "_Connection_Config.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Connections", "json",
                        Map.of("id", liveConn.toHexString(), "name", "MONGO_LIVE", "database_type", "MongoDB"))))),
                "API/" + modId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", modLive))))));
        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "servingIndexLandingService", stub)) {
            HttpResponse<String> limitResp = postTar("/api/groupInfo/preview/indexes", token, "idx3.tar", liveTar, Map.of());
            assertEquals(ServingIndexPlanDiffs.ERROR_CODE, Stage9ATm04Support.extractCode(limitResp));
        }
    }

    @Test
    @DisplayName("TM-04.2-10 分步导入连接（/import/connections）独立 Vault 优先与 sync=true/false 双模式")
    void shouldPrioritizeStandaloneVaultAndSupportSyncAndAsyncImport() {
        UserDetail admin = newAdmin("04210");
        String token = seed.seedAccessToken(admin);
        String hash = "mysql-grp-" + Stage9ATm04Support.shortTag();
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), Stage9ATm04Support.mysqlPasswordProperties());
        ObjectId tagId = new ObjectId();
        ObjectId connId = new ObjectId();
        Map<String, Object> connObj = Map.of(
                "id", connId.toHexString(), "name", "VAULT_CONN", "database_type", "Mysql", "connection_type", "source_target",
                "pdkHash", hash, "definitionPdkAPIVersion", "1.0.0",
                "listtags", List.of(Map.of("id", tagId.toHexString(), "value", "grp-tag-10")),
                "config", Map.of("host", "10.0.0.10", "password", ""));
        byte[] tar = Stage9ATm04Support.buildTar(Map.of(
                "export-manifest.json", Stage9ATm04Support.utf8("{\"secretsMasked\":true}"),
                "vault.json", Stage9ATm04Support.utf8("{\"VAULT_CONN_URL\":\"10.0.0.10:3306\",\"VAULT_CONN_USER\":\"u1\",\"VAULT_CONN_PASSWORD\":\"EmbeddedPwd#10\"}"),
                "API/MetadataDefinition.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "MetadataDefinition", "json", Map.of(
                                "id", tagId.toHexString(), "value", "grp-tag-10", "item_type", List.of("database")))))),
                "Connection/" + connId.toHexString() + "_Connection_Metadata.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "MetadataInstances", "json", Map.of(
                                "id", new ObjectId().toHexString(), "meta_type", "database", "original_name", "VAULT_CONN",
                                "qualified_name", "Database_" + connId.toHexString(),
                                "source", Map.of("_id", connId.toHexString(), "name", "VAULT_CONN")))))),
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Connections", "json", connObj))))));
        byte[] overrideVault = Stage9ATm04Support.utf8("{\"VAULT_CONN_URL\":\"10.0.0.10:3306\",\"VAULT_CONN_USER\":\"u1\",\"VAULT_CONN_PASSWORD\":\"OverridePwd#10\"}");

        JsonNode syncRes = Stage9ATm04Support.assertHttpOk(
                postTarWithVault("/api/groupInfo/import/connections", token, tar, overrideVault, true), "sync 导入连接");
        extraRecordIds.add(new ObjectId(syncRes.path("recordId").asText()));
        assertEquals("OverridePwd#10", dataSourceService.findById(connId, admin).getConfig().get("password"));
        assertTrue(mongoTemplate.getCollection(Stage9ATm04Support.COLL_METADATA_DEFINITION)
                .countDocuments(new Document("value", "grp-tag-10").append("user_id", admin.getUserId())) >= 1L);
        assertTrue(mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .countDocuments(new Document("source._id", connId.toHexString()).append("meta_type", "database")) >= 1L);

        JsonNode asyncRes = Stage9ATm04Support.assertHttpOk(
                postTarWithVault("/api/groupInfo/import/connections", token, tar, overrideVault, false), "async 导入连接");
        String asyncRecId = asyncRes.path("recordId").asText();
        extraRecordIds.add(new ObjectId(asyncRecId));
        awaitUntil(Duration.ofSeconds(10), () -> {
            Document rec = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO_RECORD, new ObjectId(asyncRecId));
            return rec != null && "completed".equals(rec.getString("status"));
        }, "等待 async 连接导入完成");

        // sync=true 未注册连接器抛 Group.Import.Failed
        Map<String, Object> badConn = Map.of(
                "id", new ObjectId().toHexString(), "name", "BAD_CONN", "database_type", "NoSuchDb",
                "pdkHash", "bad-hash", "definitionPdkAPIVersion", "1.0.0", "config", Map.of());
        byte[] badTar = Stage9ATm04Support.buildTar(Map.of(
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Connections", "json", badConn))))));
        HttpResponse<String> failResp = postTarWithVault("/api/groupInfo/import/connections", token, badTar, null, true);
        assertEquals("Group.Import.Failed", Stage9ATm04Support.extractCode(failResp));
    }

    @Test
    @DisplayName("TM-04.2-11 脱敏包无 Vault 保留既有凭据写入 details vs 保真包显式覆写 (ADR-0034)")
    void shouldPreserveSecretsForMaskedOrMissingManifestAndOverwriteForUnmaskedPackage() {
        UserDetail admin = newAdmin("04211");
        String token = seed.seedAccessToken(admin);
        String hash = "mysql-grp-" + Stage9ATm04Support.shortTag();
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), Stage9ATm04Support.mysqlPasswordProperties());

        ObjectId connId = seedRichGroupConn("ADR34_CONN", hash, Map.of("host", "10.0.0.1", "password", "KeepMe#34"), admin);
        Map<String, Object> incomingEmpty = Map.of(
                "id", connId.toHexString(), "name", "ADR34_CONN", "database_type", "Mysql", "connection_type", "source_target",
                "pdkHash", hash, "definitionPdkAPIVersion", "1.0.0", "database_password", "", "database_uri", "",
                "config", Map.of("host", "10.0.0.2", "password", ""));

        // 损坏/缺失 manifest 按脱敏包保护，保留原密码且写入 record.details
        byte[] corruptManifestTar = Stage9ATm04Support.buildTar(Map.of(
                "export-manifest.json", Stage9ATm04Support.utf8("{broken"),
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Connections", "json", incomingEmpty))))));
        JsonNode keptRes = Stage9ATm04Support.assertHttpOk(
                postTar("/api/groupInfo/import/connections", token, "masked.tar", corruptManifestTar, Map.of("sync", "true")),
                "损坏 manifest 脱敏保护");
        ObjectId keptRecId = new ObjectId(keptRes.path("recordId").asText());
        extraRecordIds.add(keptRecId);
        assertEquals("KeepMe#34", dataSourceService.findById(connId, admin).getConfig().get("password"));
        Document recDoc = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO_RECORD, keptRecId);
        assertFalse(recDoc.getList("details", Document.class).isEmpty(), "保留清单应写入 GroupInfoRecord.details");

        // 保真包 secretsMasked=false 按包内值覆写不回填旧值
        byte[] unmaskedTar = Stage9ATm04Support.buildTar(Map.of(
                "export-manifest.json", Stage9ATm04Support.utf8("{\"secretsMasked\":false}"),
                "Connection.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Connections", "json", incomingEmpty))))));
        JsonNode overwriteRes = Stage9ATm04Support.assertHttpOk(
                postTar("/api/groupInfo/import/connections", token, "unmasked.tar", unmaskedTar, Map.of("sync", "true")),
                "保真包显式覆写");
        extraRecordIds.add(new ObjectId(overwriteRes.path("recordId").asText()));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#21/TM-DEF-143",
                "DataSourceServiceImpl#handleGroupImportConnection:2877 无条件调用 restoreMaskedSecretsForOverwrite，推翻了 GroupInfoService 对保真包(secretsMasked=false)不回填旧凭据的 ADR-0034 语义且静默未写 details",
                "expected: <>",
                () -> assertEquals("", dataSourceService.findById(connId, admin).getConfig().get("password")));
    }

    @Test
    @DisplayName("TM-04.2-12 分步导入任务/迁移/同步仅导变更集、类型隔离与运行态任务停启衔接")
    void shouldImportOnlyChangedTasksWithTypeIsolation() throws Exception {
        UserDetail admin = newAdmin("04212");
        String token = seed.seedAccessToken(admin);
        ObjectId connId = seedRichGroupConn(seed.uniqueName("c-04212"), "h-04212", Map.of(), admin);
        ObjectId unchangedId = seed.seedMigrateTask(seed.uniqueName("mig-unchanged"), "edit", connId, connId, List.of("u1"), admin);
        TaskDto unchangedDto = taskService.findById(unchangedId, admin);
        ObjectId migExisting = seed.seedMigrateTask(seed.uniqueName("mig-same"), "running", connId, connId, List.of("t1"), admin);
        TaskDto migDto = taskService.findById(migExisting, admin);
        migDto.setReadBatchSize(777);
        ObjectId newSynId = new ObjectId();
        TaskDto synDto = new TaskDto();
        synDto.setId(newSynId);
        synDto.setName(seed.uniqueName("syn-new"));
        synDto.setSyncType("sync");
        synDto.setType("initial_sync+cdc");
        synDto.setStatus("edit");

        byte[] tar = Stage9ATm04Support.buildTar(Map.of(
                "MigrateTask.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(unchangedDto)),
                        new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(migDto))))),
                "SyncTask.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(synDto)))))));

        // 运行态任务停启衔接：spy 接管 pause（落库 stop）与 start，验证先停后导再重启；未变更任务保持原状
        TaskServiceImpl spyTaskSvc = spy((TaskServiceImpl) org.springframework.test.util.AopTestUtils.getUltimateTargetObject(taskService));
        List<String> lifecycleEvents = new ArrayList<>();
        doAnswer(inv -> {
            ObjectId tid = inv.getArgument(0);
            lifecycleEvents.add("pause:" + tid.toHexString());
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", tid), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
            return null;
        }).when(spyTaskSvc).pause(eq(migExisting), any(UserDetail.class), eq(false));
        doAnswer(inv -> {
            ObjectId tid = inv.getArgument(0);
            lifecycleEvents.add("start:" + tid.toHexString());
            return null;
        }).when(spyTaskSvc).start(eq(migExisting), any(UserDetail.class));

        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "taskService", spyTaskSvc)) {
            Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/migrate/tasks", token, "m.tar", tar, Map.of("sync", "true")), "迁移导入");
            assertEquals(777, seed.findTaskDoc(migExisting).getInteger("readBatchSize"));
            assertEquals(List.of("pause:" + migExisting.toHexString(), "start:" + migExisting.toHexString()), lifecycleEvents);
            assertEquals("edit", seed.findTaskDoc(unchangedId).getString("status"), "未变更任务应原封不动");
            assertNull(seed.findTaskDoc(newSynId));

            Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/sync/tasks", token, "s.tar", tar, Map.of("sync", "true")), "同步导入");
            assertNotNull(seed.findTaskDoc(newSynId));

            Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/tasks", token, "all.tar", tar, Map.of("sync", "true")), "全任务导入");
        }
    }

    @Test
    @DisplayName("TM-04.2-13 分步导入 API（/import/apis）仅导变更、按 _id 映射连接且不抢建索引")
    void shouldImportChangedApisByConnectionIdWithoutLandingIndexes() throws Exception {
        UserDetail admin = newAdmin("04213");
        UserDetail otherUser = newAdmin("04213-other");
        String token = seed.seedAccessToken(admin);
        ObjectId rightConnId = seedRichGroupConn("DUP_NAME_CONN", "h-04213", Map.of(), admin);
        ObjectId wrongSameNameConnId = seedRichGroupConn("DUP_NAME_CONN", "h-04213", Map.of(), otherUser);
        assertNotEquals(rightConnId, wrongSameNameConnId);

        ObjectId unchangedModId = Stage9ATm04Support.seedModuleDoc(seed, "UNCHANGED_API", rightConnId, "DUP_NAME_CONN", "orders", "/v1/unchanged", "pending", admin);
        ModulesDto unchangedDto = modulesService.findById(unchangedModId, admin);
        Map<String, Object> unchangedMap = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(unchangedDto), new com.fasterxml.jackson.core.type.TypeReference<>() {});
        unchangedMap.put("id", unchangedModId.toHexString());
        Date unchangedUpdatedAtBefore = seed.findDocById(Stage9ATm04Support.COLL_MODULES, unchangedModId).getDate("last_updated");

        ObjectId modId = new ObjectId();
        Map<String, Object> modMap = Map.of(
                "id", modId.toHexString(), "name", "API_BY_ID", "path", "/v1/byid", "status", "pending",
                "datasource", rightConnId.toHexString(), "connectionName", "DUP_NAME_CONN", "tableName", "orders");
        byte[] tar = Stage9ATm04Support.buildTar(Map.of(
                "Connection/" + rightConnId.toHexString() + "_Connection_Config.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Connections", "json",
                        Map.of("id", rightConnId.toHexString(), "name", "DUP_NAME_CONN", "database_type", "Mysql"))))),
                "API/" + unchangedModId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", unchangedMap)))),
                "API/" + modId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", modMap))))));

        ServingIndexLandingService spyLanding = mock(ServingIndexLandingService.class);
        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "servingIndexLandingService", spyLanding)) {
            JsonNode importRes = Stage9ATm04Support.assertHttpOk(
                    postTar("/api/groupInfo/import/apis", token, "api.tar", tar, Map.of("sync", "true")), "API 导入");
            verify(spyLanding, never()).landAfterImport(anyList(), anyMap(), any());
            assertEquals(1, importRes.path("diff").path("add").size());
            assertEquals(0, importRes.path("diff").path("update").size());
        }
        assertEquals(unchangedUpdatedAtBefore,
                seed.findDocById(Stage9ATm04Support.COLL_MODULES, unchangedModId).getDate("last_updated"),
                "未变更 API 不应被覆写");
        Document savedMod = seed.findDocById(Stage9ATm04Support.COLL_MODULES, modId);
        assertNotNull(savedMod);
        assertEquals(rightConnId.toHexString(), savedMod.getString("datasource"), "conMap 必须按 _id 而非连接名匹配");
    }

    @Test
    @DisplayName("TM-04.2-14 分步导入服务型索引（/import/indexes）空包、真 Mongo 临时集合幂等建索引与失败标红")
    void shouldImportIndexesEmptyAndFlagLandingProblems() throws Exception {
        UserDetail admin = newAdmin("04214");
        String token = seed.seedAccessToken(admin);

        byte[] emptyTar = Stage9ATm04Support.buildTar(Map.of("GroupInfo.json", Stage9ATm04Support.utf8("[]")));
        JsonNode emptyRes = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/indexes", token, "empty.tar", emptyTar, Map.of()), "无 API 索引导入");
        assertTrue(emptyRes.path("diff").path("add").isEmpty());

        // 正向路径：在当前测试 Mongo 创建临时物理集合，预置 1 个无关存量索引 + 1 个已存在目标索引，经真实 MessageQueue 落地新增索引并旁路核验
        String tmpColl = "it_si_tmp_" + Stage9ATm04Support.shortTag();
        extraDropCollections.add(tmpColl);
        mongoTemplate.getCollection(tmpColl).createIndex(new Document("legacy_col", 1), new com.mongodb.client.model.IndexOptions().name("extra_legacy_idx"));
        mongoTemplate.getCollection(tmpColl).createIndex(new Document("tenant_col", 1), new com.mongodb.client.model.IndexOptions().name("existing_tenant_idx"));

        String agentId = "eng-si-04214-" + Stage9ATm04Support.shortTag();
        extraMqAgents.add(agentId);
        seed.seedOnlineWorker(agentId, admin);
        ObjectId connId = seedRichGroupConn("IDX_LIVE", "mongo-hash", Map.of(), admin);

        indexStubScheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
        indexStubScheduler.scheduleAtFixedRate(() -> {
            try {
                while (true) {
                    Document msg = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                            .findOneAndDelete(new Document("receiver", agentId).append("type", "pipe"));
                    if (msg == null) break;
                    Document data = msg.get("data", Document.class);
                    String type = data.getString("type");
                    String reqId = data.getString("reqId");
                    String replyReceiver = msg.getString("sender");
                    Map<String, Object> reply = null;
                    if ("queryIndexes".equals(type)) {
                        List<Map<String, Object>> liveIndexes = new ArrayList<>();
                        for (Document idx : mongoTemplate.getCollection(tmpColl).listIndexes()) {
                            String idxName = idx.getString("name");
                            if ("_id_".equals(idxName)) continue;
                            Document keyDoc = idx.get("key", Document.class);
                            List<Map<String, Object>> idxFields = new ArrayList<>();
                            keyDoc.forEach((k, v) -> idxFields.add(Map.of("name", k, "fieldAsc", ((Number) v).intValue() >= 0)));
                            liveIndexes.add(Map.of("name", idxName, "unique", Boolean.TRUE.equals(idx.getBoolean("unique")), "indexFields", idxFields));
                        }
                        reply = Map.of("result", Map.of("reqId", reqId, "indexes", liveIndexes));
                    } else if ("createIndex".equals(type)) {
                        List<String> createdNames = new ArrayList<>();
                        for (Document reqIdx : data.getList("indexes", Document.class)) {
                            Document keys = new Document();
                            for (Document f : reqIdx.getList("fields", Document.class)) {
                                keys.append(f.getString("field"), Boolean.TRUE.equals(f.getBoolean("asc")) ? 1 : -1);
                            }
                            String idxName = reqIdx.getString("name");
                            mongoTemplate.getCollection(tmpColl).createIndex(keys,
                                    new com.mongodb.client.model.IndexOptions().name(idxName).unique(Boolean.TRUE.equals(reqIdx.getBoolean("unique"))));
                            createdNames.add(idxName);
                        }
                        reply = Map.of("result", Map.of("reqId", reqId, "created", createdNames, "failed", List.of()));
                    }
                    if (reply != null && replyReceiver != null) {
                        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).insertOne(new Document("_id", new ObjectId())
                                .append("type", "pipe").append("sender", agentId).append("receiver", replyReceiver).append("data", new Document(reply)));
                    }
                }
            } catch (Throwable ignored) {
            }
        }, 0L, 40L, java.util.concurrent.TimeUnit.MILLISECONDS);

        ObjectId modId = new ObjectId();
        Map<String, Object> modObj = Map.of("id", modId.toHexString(), "name", "IDX_MOD", "datasource", connId.toHexString(), "tableName", tmpColl,
                "servingIndexes", List.of(
                        Map.of("name", "existing_tenant_idx", "unique", false, "collected", true, "fields", List.of(Map.of("field", "tenant_col", "asc", true))),
                        Map.of("name", "idx_new_biz", "unique", true, "collected", true, "fields", List.of(Map.of("field", "biz_col", "asc", false)))));
        byte[] tar = Stage9ATm04Support.buildTar(Map.of(
                "Connection/" + connId.toHexString() + "_Connection_Config.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Connections", "json",
                        Map.of("id", connId.toHexString(), "name", "IDX_LIVE", "database_type", "MongoDB"))))),
                "API/" + modId.toHexString() + "_Module.json",
                Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(Map.of("collectionName", "Modules", "json", modObj))))));

        JsonNode okIdxRes = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/indexes", token, "idx-ok.tar", tar, Map.of()), "正向幂等建索引");
        assertEquals(1, okIdxRes.path("diff").path("add").size(), "仅真建成的 1 条新增索引应入 diff.add");
        List<Document> physicalIndexes = new ArrayList<>();
        mongoTemplate.getCollection(tmpColl).listIndexes().into(physicalIndexes);
        assertTrue(physicalIndexes.stream().anyMatch(d -> "extra_legacy_idx".equals(d.getString("name"))), "存量无关索引必须保留");
        assertTrue(physicalIndexes.stream().anyMatch(d -> "existing_tenant_idx".equals(d.getString("name"))), "已存在目标索引应幂等保留");
        assertTrue(physicalIndexes.stream().anyMatch(d ->
                Boolean.TRUE.equals(d.getBoolean("unique"))
                        && new Document("biz_col", -1).equals(d.get("key", Document.class))),
                "新增唯一倒序索引 biz_col:-1 必须在物理集合真实建成，实际=" + physicalIndexes);

        // 失败标红验证
        ServingIndexLandingService stub = mock(ServingIndexLandingService.class);
        ServingIndexLandingWorkList work = new ServingIndexLandingWorkList();
        DataSourceConnectionDto liveConnDto = dataSourceService.findById(connId, admin);
        ServingIndexLandingTarget t = new ServingIndexLandingTarget(liveConnDto, tmpColl);
        work.getTargets().add(t);
        ServingIndexTargetOutcome outcome = new ServingIndexTargetOutcome();
        outcome.setConnectionId(connId.toHexString());
        outcome.setConnectionName("IDX_LIVE");
        outcome.setTableName(tmpColl);
        outcome.setError("readback failed");
        work.getOutcomes().add(outcome);
        when(stub.landAfterImport(anyList(), anyMap(), any())).thenReturn(work);
        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(groupInfoService, "servingIndexLandingService", stub)) {
            HttpResponse<String> resp = postTar("/api/groupInfo/import/indexes", token, "idx-err.tar", tar, Map.of());
            assertEquals(ServingIndexPlanDiffs.ERROR_CODE, Stage9ATm04Support.extractCode(resp));
            assertFalse(Stage9ATm04Support.parseJson(resp.body()).path("data").path("report").isMissingNode());
        }
    }

    @Test
    @DisplayName("TM-04.2-15 分步同步导入分组（/import/groupInfo）按 _id/name Upsert 与原 user_id 还原")
    void shouldUpsertGroupInfoByIdOrNameRestoreUserIdAndRejectMissingFile() {
        UserDetail operator = newAdmin("04215-op");
        String origUserId = new ObjectId().toHexString();
        String token = seed.seedAccessToken(operator);
        ObjectId grpId = new ObjectId();
        extraGroupIds.add(grpId);
        String nameOnly = seed.uniqueName("grp-by-name");

        List<Map<String, Object>> payload = List.of(
                Map.of("collectionName", "GroupInfo", "json", Map.of("id", grpId.toHexString(), "name", seed.uniqueName("grp-by-id"), "user_id", origUserId)),
                Map.of("collectionName", "GroupInfo", "json", Map.of("name", nameOnly, "user_id", origUserId)),
                Map.of("collectionName", "GroupInfo", "json", Map.of("description", "skip-empty")));
        byte[] tar = Stage9ATm04Support.buildTar(Map.of("GroupInfo.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(payload))));
        JsonNode res = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/groupInfo", token, "g.tar", tar, Map.of()), "同步导入分组");
        extraRecordIds.add(new ObjectId(res.path("recordId").asText()));

        Document byId = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
        assertNotNull(byId);
        assertEquals(origUserId, byId.getString("user_id"));

        Document byName = mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO).find(new Document("name", nameOnly)).first();
        assertNotNull(byName);
        extraGroupIds.add(byName.getObjectId("_id"));
        assertEquals(origUserId, byName.getString("user_id"));

        byte[] emptyTar = Stage9ATm04Support.buildTar(Map.of("GroupInfo.json", Stage9ATm04Support.utf8("[]")));
        HttpResponse<String> missingResp = postTar("/api/groupInfo/import/groupInfo", token, "empty.tar", emptyTar, Map.of());
        assertEquals("GroupInfo.Not.Found", Stage9ATm04Support.extractCode(missingResp));
    }

    @Test
    @DisplayName("TM-04.2-16 分步导入用户与角色（/import/users）新建签发 accessCode 与存量密码保护")
    void shouldImportNewUsersWithAccessCodeAndProtectExistingCredentials() {
        UserDetail operator = newAdmin("04216");
        String token = seed.seedAccessToken(operator);
        UserDetail existing = seed.seedUserWithState("ext-exist-" + Stage9ATm04Support.shortTag(), "OldPlainPwd#16", 0, 1, true);
        touchedUserIds.add(existing.getUserId());
        String oldPwdHash = seed.findDocById(TmTestData.COLL_USER, new ObjectId(existing.getUserId())).getString("password");
        String oldAccessCode = seed.findDocById(TmTestData.COLL_USER, new ObjectId(existing.getUserId())).getString("accesscode");

        ObjectId newUserId = new ObjectId();
        extraUserIds.add(newUserId);
        ObjectId newRoleId = new ObjectId();
        extraRoleIds.add(newRoleId);

        byte[] tar = Stage9ATm04Support.buildTar(Map.of(
                "User/Users.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "User", "json", Map.of("_id", newUserId.toHexString(), "email", "new16@tapdata.it", "username", "new16", "password", "InitHash#16")),
                        Map.of("collectionName", "User", "json", Map.of("_id", existing.getUserId(), "email", existing.getEmail(), "username", existing.getUsername(), "password", "AttackerOverwriteHash"))))),
                "User/Roles.json", Stage9ATm04Support.utf8(Stage9ATm04Support.toJson(List.of(
                        Map.of("collectionName", "Role", "json", Map.of("_id", newRoleId.toHexString(), "name", "role-04216")))))));

        JsonNode data = Stage9ATm04Support.assertHttpOk(postTar("/api/groupInfo/import/users", token, "u.tar", tar, Map.of()), "导入用户");
        assertEquals(2, data.path("userIdMapSize").asInt());
        assertEquals(newUserId.toHexString(), data.path("userIdMap").path(newUserId.toHexString()).asText());

        Document insertedUser = seed.findDocById(TmTestData.COLL_USER, newUserId);
        assertNotNull(insertedUser);
        assertNotNull(insertedUser.getString("accesscode"));
        assertEquals("InitHash#16", insertedUser.getString("password"));

        Document existingAfter = seed.findDocById(TmTestData.COLL_USER, new ObjectId(existing.getUserId()));
        assertEquals(oldPwdHash, existingAfter.getString("password"), "存量用户密码绝不可被覆写");
        assertEquals(oldAccessCode, existingAfter.getString("accesscode"), "存量用户 accessCode 绝不可被覆写");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#21/TM-DEF-150",
                "RoleDto.registerUserDefault(Boolean) 拷入 RoleEntity.registerUserDefault(boolean) 时 null 触发 FatalBeanException，被 GroupInfoService#importUserData catch 吞掉导致新角色丢失",
                "expected: not <null>",
                () -> assertNotNull(seed.findDocById(TmTestData.COLL_ROLE, newRoleId)));
    }

    @Test
    @DisplayName("TM-04.2-17 带分组标签的任务与 API 列表（/tasks、/apis）及 syncType 动态权限菜单")
    void shouldAttachActiveGroupInfoAndSwitchPermissionMenuBySyncType() throws Exception {
        UserDetail admin = newAdmin("04217");
        String token = seed.seedAccessToken(admin);
        ObjectId connId = seedRichGroupConn(seed.uniqueName("c-04217"), "h-04217", Map.of(), admin);
        ObjectId synTaskId = seed.seedSyncTask(seed.uniqueName("syn-grp"), "edit", connId, "s", connId, "t", admin);
        ObjectId migTaskId = seed.seedMigrateTask(seed.uniqueName("mig-nogrp"), "edit", connId, connId, List.of("t1"), admin);
        ObjectId modId = Stage9ATm04Support.seedModuleDoc(seed, seed.uniqueName("mod-grp"), connId, "c", "t1", "/v1/g", "pending", admin);

        // 软删分组不应回填给 migTaskId
        ObjectId deletedGrpId = Stage9ATm04Support.seedGroupDoc(seed, seed.uniqueName("deleted-grp"),
                List.of(new Document("id", migTaskId.toHexString()).append("type", "MIGRATE_TASK")), null, admin);
        mongoTemplate.getCollection(Stage9ATm04Support.COLL_GROUP_INFO).updateOne(
                new Document("_id", deletedGrpId), new Document("$set", new Document("is_deleted", true)));

        String grpName = seed.uniqueName("active-grp");
        JsonNode createdGrp = Stage9ATm04Support.assertHttpOk(
                httpPostJson("/api/groupInfo", Stage9ATm04Support.toJson(Map.of(
                        "name", grpName,
                        "resourceItemList", List.of(
                                Map.of("id", synTaskId.toHexString(), "type", "SYNC_TASK"),
                                Map.of("id", modId.toHexString(), "type", "MODULE")))),
                        bearerHeaders(token)),
                "创建测试分组");
        String grpIdHex = createdGrp.path("id").asText();
        extraGroupIds.add(new ObjectId(grpIdHex));

        JsonNode synPage = Stage9ATm04Support.assertHttpOk(
                httpGet("/api/groupInfo/tasks?filter=" + encodeFilter(Map.of("where", Map.of("syncType", "sync"))), bearerHeaders(token)),
                "sync 任务列表");
        JsonNode synItem = synPage.path("items").get(0);
        assertEquals(grpIdHex, synItem.path("groupId").asText());
        assertEquals(grpName, synItem.path("groupName").asText());

        JsonNode migPage = Stage9ATm04Support.assertHttpOk(
                httpGet("/api/groupInfo/tasks?filter=" + encodeFilter(Map.of("where", Map.of("syncType", "migrate"))), bearerHeaders(token)),
                "migrate 任务列表");
        JsonNode migGroupId = migPage.path("items").get(0).path("groupId");
        assertTrue(migGroupId.isMissingNode() || migGroupId.isNull(), "未分组及仅关联软删分组任务 groupId 应为空或缺失，实际=" + migGroupId);

        JsonNode apiPage = Stage9ATm04Support.assertHttpOk(
                httpGet("/api/groupInfo/apis?filter=" + encodeFilter(Map.of("where", Map.of())), bearerHeaders(token)),
                "API 列表");
        assertEquals(grpIdHex, apiPage.path("items").get(0).path("groupId").asText());

        UserDetail noPermUser = seed.seedRegularUser("ext-grp-noperm-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(noPermUser.getUserId());
        String noPermToken = seed.seedAccessToken(noPermUser);
        try (AutoCloseable ignored = denyMenusIfOss(Set.of(DataPermissionMenuEnums.SyncTack), Set.of(DataPermissionActionEnums.View))) {
            HttpResponse<String> deniedSync = httpGet(
                    "/api/groupInfo/tasks?filter=" + encodeFilter(Map.of("where", Map.of("syncType", "sync"))), bearerHeaders(noPermToken));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(deniedSync));
            if (!isEnterpriseRuntime()) {
                Stage9ATm04Support.assertHttpOk(
                        httpGet("/api/groupInfo/tasks?filter=" + encodeFilter(Map.of("where", Map.of("syncType", "migrate"))), bearerHeaders(noPermToken)),
                        "仅拒绝 SyncTack 时 migrate 应仍放行");
            }
        }
        try (AutoCloseable ignored = denyMenusIfOss(Set.of(DataPermissionMenuEnums.MigrateTack), Set.of(DataPermissionActionEnums.View))) {
            HttpResponse<String> deniedMigrate = httpGet(
                    "/api/groupInfo/tasks?filter=" + encodeFilter(Map.of("where", Map.of("syncType", "migrate"))), bearerHeaders(noPermToken));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(deniedMigrate));
        }
        try (AutoCloseable ignored = denyMenusIfOss(Set.of(DataPermissionMenuEnums.Modules), Set.of(DataPermissionActionEnums.View))) {
            HttpResponse<String> deniedApis = httpGet(
                    "/api/groupInfo/apis?filter=" + encodeFilter(Map.of("where", Map.of())), bearerHeaders(noPermToken));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(deniedApis));
        }
    }

    @Test
    @DisplayName("TM-04.2-18 无权用户工程包导出/记录/分组管理拦截与跨租户操作隔离")
    void shouldDenyUnauthorizedProjectExportRecordAndManagementOps() throws Exception {
        UserDetail tenantA = newAdmin("04218-a");
        UserDetail tenantB = seed.seedRegularUser("ext-grp-04218-b-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(tenantB.getUserId());
        String tokenB = seed.seedAccessToken(tenantB);
        String origName = seed.uniqueName("grp-sec");
        ObjectId grpId = Stage9ATm04Support.seedGroupDoc(seed, origName, List.of(), null, tenantA);

        try (AutoCloseable ignored = denyMenusIfOss(
                Set.of(DataPermissionMenuEnums.ProjectImportAndExport),
                Set.of(DataPermissionActionEnums.View))) {
            HttpResponse<String> loadResp = httpPostJson("/api/groupInfo/batch/load",
                    Stage9ATm04Support.toJson(Map.of("groupIds", List.of(grpId.toHexString()), "groupTransferType", "FILE")),
                    bearerHeaders(tokenB));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(loadResp));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpGet("/api/groupInfo/record/list", bearerHeaders(tokenB))));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpGet("/api/groupInfo/getGroupImportStatus/" + new ObjectId().toHexString(), bearerHeaders(tokenB))));
        }

        try (AutoCloseable ignored = denyMenusIfOss(
                Set.of(DataPermissionMenuEnums.ProjectManagement),
                Set.of(DataPermissionActionEnums.View, DataPermissionActionEnums.Edit, DataPermissionActionEnums.Delete))) {
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpGet("/api/groupInfo/groupList", bearerHeaders(tokenB))));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpPatchJson("/api/groupInfo",
                    Stage9ATm04Support.toJson(Map.of("id", grpId.toHexString(), "name", "hacked")), bearerHeaders(tokenB))));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpRequest("DELETE", "/api/groupInfo/" + grpId.toHexString(), null, bearerHeaders(tokenB))));
        }

        Document intact = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
        assertEquals(false, intact.getBoolean("is_deleted"));
        assertNotEquals("hacked", intact.getString("name"));

        // 跨租户改删他人分组：Enterprise 走真实 RBAC 拦截；OSS 实测 GroupInfoController 未校验租户归属导致越权修改/逻辑删除
        if (isEnterpriseRuntime()) {
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpPatchJson("/api/groupInfo",
                    Stage9ATm04Support.toJson(Map.of("id", grpId.toHexString(), "name", "cross-tenant-hacked")), bearerHeaders(tokenB))));
            assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(httpRequest("DELETE", "/api/groupInfo/" + grpId.toHexString(), null, bearerHeaders(tokenB))));
            Document afterCross = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
            assertEquals(origName, afterCross.getString("name"));
            assertEquals(false, afterCross.getBoolean("is_deleted"));
        } else {
            HttpResponse<String> crossPatch = httpPatchJson("/api/groupInfo",
                    Stage9ATm04Support.toJson(Map.of("id", grpId.toHexString(), "name", "cross-tenant-hacked")), bearerHeaders(tokenB));
            HttpResponse<String> crossDel = httpRequest("DELETE", "/api/groupInfo/" + grpId.toHexString(), null, bearerHeaders(tokenB));
            Document afterCross = seed.findDocById(Stage9ATm04Support.COLL_GROUP_INFO, grpId);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#21/TM-DEF-153",
                    "OSS 运行时 GroupInfoController#update/#delete 无租户归属校验，跨租户 tenantB 可修改并逻辑删除 tenantA 分组",
                    "but was: <cross-tenant-hacked>",
                    () -> assertAll(
                            () -> assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(crossPatch)),
                            () -> assertEquals("insufficient.permissions", Stage9ATm04Support.extractCode(crossDel)),
                            () -> assertEquals(origName, afterCross.getString("name")),
                            () -> assertEquals(false, afterCross.getBoolean("is_deleted"))));
        }
    }
}
