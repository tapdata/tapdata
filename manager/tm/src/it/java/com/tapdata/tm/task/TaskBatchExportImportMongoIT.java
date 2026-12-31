package com.tapdata.tm.task;

import cn.hutool.core.date.DateUtil;
import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.task.constant.SyncStatus;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.group.Stage9ATm04Support;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.batchup.BatchUpChecker;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.testsupport.util.TestArchiveHelper;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l1")
@DisplayName("TM-04.1 任务包 .json.gz 脱敏导出与导入冲突策略矩阵 (L1 真 Mongo)")
class TaskBatchExportImportMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private DataSourceService dataSourceService;

    @Autowired
    private MetadataInstancesService metadataInstancesService;

    @Autowired
    private BatchUpChecker batchUpChecker;

    private final List<String> touchedUserIds = new ArrayList<>();
    private final List<Object> trackedExtraTasks = new ArrayList<>();
    private final List<Object> trackedExtraConnections = new ArrayList<>();
    private final List<Object> trackedExtraCustomNodes = new ArrayList<>();
    private final List<Object> trackedExtraMetadata = new ArrayList<>();
    private final List<Object> trackedExtraTags = new ArrayList<>();

    @BeforeEach
    void setupProfile() {
        seed.forceBuildProfile("DAAS");
    }

    @AfterEach
    void cleanupSideEffects() {
        for (String uid : touchedUserIds) {
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK_RECORD, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_CONNECTIONS, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_METADATA_INSTANCES, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_CUSTOM_NODE_TEMPS, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_METADATA_DEFINITION, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE, uid);
        }
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_TASK, trackedExtraTasks);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_CONNECTIONS, trackedExtraConnections);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_CUSTOM_NODE_TEMPS, trackedExtraCustomNodes);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, TmTestData.COLL_METADATA_INSTANCES, trackedExtraMetadata);
        Stage9ATm04Support.deleteByIdList(mongoTemplate, Stage9ATm04Support.COLL_METADATA_DEFINITION, trackedExtraTags);
        Stage9ATm04Support.cleanupAuditByUsers(mongoTemplate, touchedUserIds);
        touchedUserIds.clear();
        trackedExtraTasks.clear();
        trackedExtraConnections.clear();
        trackedExtraCustomNodes.clear();
        trackedExtraMetadata.clear();
        trackedExtraTags.clear();
    }

    private UserDetail newAdmin(String tag) {
        UserDetail user = seed.seedAdminUser("ext-" + tag + "-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(user.getUserId());
        return user;
    }

    private String pdkHash(String tag) {
        return "mysql-hash-" + tag + "-" + Stage9ATm04Support.shortTag();
    }

    private ObjectId seedRichConnection(String name, String hash, Map<String, Object> config, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("status", "ready")
                .append("connection_type", "source_target")
                .append("database_type", "Mysql")
                .append("pdkType", "pdk")
                .append("pdkHash", hash)
                .append("definitionPdkAPIVersion", "1.0.0")
                .append("connectionString", "jdbc:mysql://secret-host:3306/app?password=ConnStrSecret#99")
                .append("database_host", "10.0.0.88")
                .append("database_port", 3306)
                .append("database_username", "top_db_user")
                .append("database_password", "TopFieldPwd#88")
                .append("datasourceInstanceTag", "inst-tag-secret")
                .append("config", config != null ? new Document(config) : new Document())
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        seed.seedRawBson(TmTestData.COLL_CONNECTIONS, doc);
        return id;
    }

    private ObjectId seedSimpleSyncTask(String name, ObjectId srcConn, ObjectId tgtConn, String hash, UserDetail owner) {
        return seed.seedSyncTask(name, "edit", srcConn, "orders", tgtConn, "orders_tgt", owner);
    }

    private byte[] exportTaskGzip(String token, String... taskIds) {
        StringBuilder qs = new StringBuilder();
        for (int i = 0; i < taskIds.length; i++) {
            if (i > 0) qs.append("&");
            qs.append("taskId=").append(taskIds[i]);
        }
        HttpResponse<byte[]> resp = httpGetBytes("/api/Task/batch/load?" + qs, bearerHeaders(token));
        assertEquals(200, resp.statusCode(), "导出任务接口应返回 200");
        assertNotNull(resp.body());
        assertTrue(resp.body().length > 20, "导出 gzip 内容不应为空");
        return resp.body();
    }

    private HttpResponse<String> importTaskMultipart(
            String token, String fileName, byte[] content, Map<String, String> formFields) {
        return httpPostMultipart(
                "/api/Task/batch/import",
                "file",
                fileName,
                content,
                "application/gzip",
                formFields,
                bearerHeaders(token));
    }

    private TaskDto findTaskDtoByName(String name, UserDetail owner) {
        Document doc = mongoTemplate.getCollection(TmTestData.COLL_TASK)
                .find(new Document("name", name)
                        .append("user_id", owner.getUserId())
                        .append("is_deleted", new Document("$ne", true)))
                .first();
        return doc == null ? null : taskService.findById(doc.getObjectId("_id"), owner);
    }

    private long countUserTasks(UserDetail owner) {
        return mongoTemplate.getCollection(TmTestData.COLL_TASK)
                .countDocuments(new Document("user_id", owner.getUserId())
                        .append("is_deleted", new Document("$ne", true)));
    }

    private long countUserConnections(UserDetail owner) {
        return mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS)
                .countDocuments(new Document("user_id", owner.getUserId())
                        .append("is_deleted", new Document("$ne", true)));
    }

    private TaskDto buildMinimalSyncDto(ObjectId id, String name, String srcConnId, String tgtConnId, String srcNodeId, String tgtNodeId) {
        TaskDto dto = new TaskDto();
        dto.setId(id);
        dto.setName(name);
        dto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        dto.setType("initial_sync+cdc");
        dto.setStatus(TaskDto.STATUS_EDIT);
        dto.setSyncStatus(SyncStatus.NORMAL);
        TableNode src = new TableNode();
        src.setId(srcNodeId);
        src.setName("src_orders");
        src.setTableName("orders");
        src.setConnectionId(srcConnId);
        src.setDatabaseType("Mysql");
        TableNode tgt = new TableNode();
        tgt.setId(tgtNodeId);
        tgt.setName("tgt_orders");
        tgt.setTableName("orders_tgt");
        tgt.setConnectionId(tgtConnId);
        tgt.setDatabaseType("Mysql");
        DAG dag = DAG.build(new Dag(new ArrayList<>(List.of(new Edge(srcNodeId, tgtNodeId))), new ArrayList<>(List.of(src, tgt))));
        dto.setDag(dag);
        return dto;
    }

    private DataSourceConnectionDto buildConnDto(ObjectId id, String name, String dbType, String hash, String pdkVersion, Map<String, Object> config) {
        DataSourceConnectionDto conn = new DataSourceConnectionDto();
        conn.setId(id);
        conn.setName(name);
        conn.setDatabase_type(dbType);
        conn.setConnection_type("source_target");
        conn.setPdkType("pdk");
        conn.setPdkHash(hash);
        conn.setDefinitionPdkAPIVersion(pdkVersion);
        conn.setConfig(config != null ? new LinkedHashMap<>(config) : new LinkedHashMap<>());
        return conn;
    }

    @Test
    @DisplayName("TM-01-18 导出任务 .json.gz 包敏感凭据脱敏（顶层/config/connectionString/metadata）")
    void shouldMaskStandardSensitiveCredentialsInExportedGzip() {
        UserDetail admin = newAdmin("0118");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("0118");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("host", "10.0.0.88");
        cfg.put("password", "CfgPwd#118");
        cfg.put("sslPass", "CfgSslPass#118");
        cfg.put("uri", "mysql://u:UriPwd#118@10.0.0.88:3306/db");
        cfg.put("database_password", "CfgDbPwd#118");
        cfg.put("database_uri", "mysql://u:CfgDbUri#118@10.0.0.88:3306/db");

        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-0118"), hash, cfg, admin);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", srcConn),
                new Document("$set", new Document("database_uri", "mysql://top_db_user:TopUriPwd#77@10.0.0.88:3306/app")));
        ObjectId tgtConn = seedRichConnection(seed.uniqueName("tgt-0118"), hash, cfg, admin);
        seedDatabaseMetadata(srcConn, "src-0118", admin);
        String taskName = seed.uniqueName("task-0118");
        ObjectId taskId = seedSimpleSyncTask(taskName, srcConn, tgtConn, hash, admin);

        byte[] gzBytes = exportTaskGzip(token, taskId.toHexString());
        String exportedJson = gunzipToString(gzBytes);
        assertTrue(exportedJson.contains(taskName));
        ItAssertions.assertNoSecretLeaked(
                exportedJson,
                "ConnStrSecret#99",
                "TopFieldPwd#88",
                "TopUriPwd#77",
                "top_db_user",
                "CfgPwd#118",
                "CfgSslPass#118",
                "UriPwd#118",
                "CfgDbPwd#118",
                "CfgDbUri#118",
                "DbMetaSecret#1");
    }

    private void seedDatabaseMetadata(ObjectId connId, String connName, UserDetail admin) {
        String dbQualifiedName = MetaDataBuilderUtils.generateQualifiedName(
                "database", dataSourceService.findById(connId, admin), null);
        ObjectId metaId = new ObjectId();
        Document doc = new Document("_id", metaId)
                .append("original_name", connName)
                .append("name", connName)
                .append("meta_type", "database")
                .append("qualified_name", dbQualifiedName)
                .append("source", new Document("_id", connId.toHexString())
                        .append("database_host", "10.0.0.88")
                        .append("database_port", 3306)
                        .append("database_username", "metauser")
                        .append("database_password", "DbMetaSecret#1")
                        .append("database_uri", "mysql://metauser:DbMetaSecret#1@10.0.0.88:3306/app"))
                .append("is_deleted", false)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, doc);
    }

    @Test
    @DisplayName("TM-01-19 任务导入 replace 跨环境按名称覆盖保留原 _id；同 _id 软删任务可恢复")
    void shouldReplaceTaskByNameAcrossIdsAndReviveSameIdSoftDeletedTask() {
        UserDetail admin = newAdmin("0119");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("0119");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-0119"), hash, Map.of("host", "127.0.0.1"), admin);
        ObjectId tgtConn = seedRichConnection(seed.uniqueName("tgt-0119"), hash, Map.of("host", "127.0.0.1"), admin);
        String taskName = seed.uniqueName("replace-task");
        ObjectId existingId = seedSimpleSyncTask(taskName, srcConn, tgtConn, hash, admin);

        ObjectId foreignTaskId = new ObjectId();
        TaskDto incoming = buildMinimalSyncDto(
                foreignTaskId, taskName, srcConn.toHexString(), tgtConn.toHexString(), "src-new", "tgt-new");
        incoming.setDesc("updated-via-replace");
        List<TaskUpAndLoadDto> pkg = List.of(new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(incoming)));
        byte[] gz = TestArchiveHelper.gzip(JsonUtil.toJsonUseJackson(pkg));

        HttpResponse<String> resp = importTaskMultipart(token, "replace.json.gz", gz, Map.of("importMode", "replace", "cover", "true"));
        Stage9ATm04Support.assertHttpOk(resp, "replace 导入");

        Document after = seed.findTaskDoc(existingId);
        assertNotNull(after);
        assertEquals("updated-via-replace", after.getString("desc"));
        assertNull(seed.findTaskDoc(foreignTaskId), "跨环境不同 _id 同名覆盖不应产生新任务");

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", existingId),
                new Document("$set", new Document("is_deleted", true).append("status", TaskDto.STATUS_DELETING)));
        TaskDto reviveDto = buildMinimalSyncDto(
                existingId, taskName, srcConn.toHexString(), tgtConn.toHexString(), "src-revived", "tgt-revived");
        reviveDto.setDesc("revived-desc");
        byte[] reviveGz = TestArchiveHelper.gzip(JsonUtil.toJsonUseJackson(
                List.of(new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(reviveDto)))));
        HttpResponse<String> reviveResp = importTaskMultipart(token, "revive.json.gz", reviveGz, Map.of("importMode", "replace"));
        Stage9ATm04Support.assertHttpOk(reviveResp, "软删任务 replace 恢复");

        Document revived = seed.findTaskDoc(existingId);
        assertEquals(false, revived.getBoolean("is_deleted"));
        assertEquals("revived-desc", revived.getString("desc"));
        assertNotEquals(TaskDto.STATUS_DELETING, revived.getString("status"));
    }

    @Test
    @DisplayName("TM-01-20 import_as_copy 名称冲突自动追加 _import 并重映射 ID；损坏包与单条失败 fail-fast")
    void shouldCopyWithSuffixAndRejectCorruptPackageAndFailFast() {
        UserDetail admin = newAdmin("0120");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("0120");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-0120"), hash, Map.of("host", "127.0.0.1"), admin);
        ObjectId tgtConn = seedRichConnection(seed.uniqueName("tgt-0120"), hash, Map.of("host", "127.0.0.1"), admin);
        String taskName = seed.uniqueName("copy-task");
        ObjectId originalId = seedSimpleSyncTask(taskName, srcConn, tgtConn, hash, admin);

        byte[] exported = exportTaskGzip(token, originalId.toHexString());
        HttpResponse<String> copyResp = importTaskMultipart(token, "copy.json.gz", exported, Map.of("importMode", "import_as_copy"));
        Stage9ATm04Support.assertHttpOk(copyResp, "import_as_copy 导入");

        TaskDto copied = findTaskDtoByName(taskName + "_import", admin);
        assertNotNull(copied, "应创建追加 _import 后缀的副本任务");
        assertNotEquals(originalId, copied.getId());
        List<String> origNodeIds = taskService.findById(originalId, admin).getDag().getNodes().stream().map(Node::getId).toList();
        for (Node<?> copiedNode : copied.getDag().getNodes()) {
            assertFalse(origNodeIds.contains(copiedNode.getId()), "import_as_copy 同 _id 碰撞时节点 ID 应全部重映射");
        }

        HttpResponse<String> corruptResp = importTaskMultipart(
                token, "corrupt.json.gz", TestArchiveHelper.corruptGzipBytes(), Map.of("importMode", "import_as_copy"));
        assertEquals("Task.ImportFormatError", Stage9ATm04Support.extractCode(corruptResp));

        TaskDto secondTask = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("good-second"), srcConn.toHexString(), tgtConn.toHexString(), "n3", "n4");
        long beforeCount = countUserTasks(admin);
        assertThrows(RuntimeException.class, () -> {
            // 触发 CANCEL_IMPORT 重名异常在首条即 fail-fast，验证第二条不会落库
            TaskDto duplicate = buildMinimalSyncDto(
                    new ObjectId(), taskName, srcConn.toHexString(), tgtConn.toHexString(), "n1", "n2");
            taskService.batchImport(
                    List.of(duplicate, secondTask),
                    admin,
                    ImportModeEnum.CANCEL_IMPORT,
                    Collections.emptyList(),
                    Map.of(srcConn.toHexString(), dataSourceService.findById(srcConn, admin),
                            tgtConn.toHexString(), dataSourceService.findById(tgtConn, admin)),
                    new HashMap<>(),
                    new HashMap<>(),
                    Collections.emptyList());
        });
        assertEquals(beforeCount, countUserTasks(admin), "首条 fail-fast 后第二条任务不应落库");
    }

    @Test
    @DisplayName("TM-01-21 连接 replace、reuse_existing 复用同名连接、group_import 保留标签、cancel_import 零写入")
    void shouldHandleConnectionReplaceReuseGroupAndCancelModes() {
        UserDetail admin = newAdmin("0121");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("0121");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        String connName = seed.uniqueName("conn-0121");
        ObjectId existingConnId = seedRichConnection(connName, hash, Map.of("host", "10.0.0.1"), admin);
        ObjectId tagId = Stage9ATm04Support.seedTagDefinition(seed, "grp-tag-0121", List.of("task"), admin);
        trackedExtraTags.add(tagId);

        ObjectId incomingReplaceId = new ObjectId();
        DataSourceConnectionDto incomingConn = buildConnDto(
                incomingReplaceId, connName, "Mysql", hash, "1.0.0", Map.of("host", "10.0.0.9"));
        Map<String, DataSourceConnectionDto> replaceMap = dataSourceService.batchImport(
                List.of(incomingConn), admin, ImportModeEnum.REPLACE);
        assertEquals(existingConnId, replaceMap.get(incomingReplaceId.toHexString()).getId());
        assertEquals("10.0.0.9", dataSourceService.findById(existingConnId, admin).getConfig().get("host"));

        ObjectId incomingReuseId = new ObjectId();
        DataSourceConnectionDto reuseIncoming = buildConnDto(
                incomingReuseId, connName, "Mysql", hash, "1.0.0", Map.of("host", "10.0.0.99"));
        long connCountBeforeReuse = countUserConnections(admin);
        Map<String, DataSourceConnectionDto> reuseMap = dataSourceService.batchImport(
                List.of(reuseIncoming), admin, ImportModeEnum.REUSE_EXISTING);
        assertEquals(existingConnId, reuseMap.get(incomingReuseId.toHexString()).getId());
        assertEquals(connCountBeforeReuse, countUserConnections(admin), "reuse_existing 不应新建重复连接");

        TaskDto groupTask = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("group-task-0121"),
                reuseIncoming.getId().toHexString(), reuseIncoming.getId().toHexString(), "src-g", "tgt-g");
        List<TaskUpAndLoadDto> groupPkg = List.of(
                new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(reuseIncoming)),
                new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(groupTask)));
        HttpResponse<String> groupResp = importTaskMultipart(
                token,
                "group.json.gz",
                TestArchiveHelper.gzip(JsonUtil.toJsonUseJackson(groupPkg)),
                Map.of("importMode", "group_import", "listtags", "[\"" + tagId.toHexString() + "\"]"));
        Stage9ATm04Support.assertHttpOk(groupResp, "group_import 导入");
        Document savedGroupTask = seed.findTaskDoc(groupTask.getId());
        assertNotNull(savedGroupTask);
        List<Document> savedTags = savedGroupTask.getList("listtags", Document.class);
        assertNotNull(savedTags);
        assertEquals(tagId.toHexString(), savedTags.get(0).getString("id"), "group_import 应保留目录分组标签");

        long tasksBeforeCancel = countUserTasks(admin);
        long connsBeforeCancel = countUserConnections(admin);
        DataSourceConnectionDto cancelConn = buildConnDto(
                new ObjectId(), connName, "Mysql", hash, "1.0.0", Map.of("host", "10.0.0.5"));
        TaskDto cancelTask = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("cancel-task"), cancelConn.getId().toHexString(), cancelConn.getId().toHexString(), "s", "t");
        byte[] cancelGz = TestArchiveHelper.gzip(JsonUtil.toJsonUseJackson(List.of(
                new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(cancelConn)),
                new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(cancelTask)))));
        HttpResponse<String> cancelResp = importTaskMultipart(token, "cancel.json.gz", cancelGz, Map.of("importMode", "cancel_import"));
        assertEquals("Datasource.RepeatName", Stage9ATm04Support.extractCode(cancelResp));
        assertEquals(tasksBeforeCancel, countUserTasks(admin));
        assertEquals(connsBeforeCancel, countUserConnections(admin));
    }

    @Test
    @DisplayName("TM-01-22 主从合并 DAG 副本导入重映射全部源/子表/目标连接 ID（注：batchUpTask 不含 Inspect 集合）")
    void shouldRemapAllConnectionIdsInMergeTableDagOnCopyImport() {
        UserDetail admin = newAdmin("0122");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("0122");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        ObjectId oldSrc = new ObjectId();
        ObjectId oldSub = new ObjectId();
        ObjectId oldTgt = new ObjectId();
        DataSourceConnectionDto cSrc = buildConnDto(oldSrc, seed.uniqueName("m-src"), "Mysql", hash, "1.0.0", Map.of("host", "127.0.0.1"));
        DataSourceConnectionDto cSub = buildConnDto(oldSub, seed.uniqueName("m-sub"), "Mysql", hash, "1.0.0", Map.of("host", "127.0.0.1"));
        DataSourceConnectionDto cTgt = buildConnDto(oldTgt, seed.uniqueName("m-tgt"), "Mysql", hash, "1.0.0", Map.of("host", "127.0.0.1"));
        // 在同库提前占住 oldSrc/oldSub/oldTgt，模拟“删原资源后以副本导入生成新连接 ID”
        UserDetail otherTenant = newAdmin("0122-other");
        seedRichConnection("other-src", hash, Map.of(), otherTenant);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).insertOne(
                new Document("_id", oldSrc).append("name", "taken-src").append("user_id", otherTenant.getUserId()).append("is_deleted", false));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).insertOne(
                new Document("_id", oldSub).append("name", "taken-sub").append("user_id", otherTenant.getUserId()).append("is_deleted", false));
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).insertOne(
                new Document("_id", oldTgt).append("name", "taken-tgt").append("user_id", otherTenant.getUserId()).append("is_deleted", false));
        trackedExtraConnections.addAll(List.of(oldSrc, oldSub, oldTgt));

        TableNode srcNode = new TableNode();
        srcNode.setId("src-node-1");
        srcNode.setName("orders");
        srcNode.setTableName("orders");
        srcNode.setConnectionId(oldSrc.toHexString());
        srcNode.setDatabaseType("Mysql");
        TableNode subNode = new TableNode();
        subNode.setId("sub-node-1");
        subNode.setName("order_items");
        subNode.setTableName("order_items");
        subNode.setConnectionId(oldSub.toHexString());
        subNode.setDatabaseType("Mysql");
        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-node-1");
        mergeNode.setName("merge");
        MergeTableProperties rootProp = new MergeTableProperties();
        rootProp.setId("src-node-1");
        rootProp.setTableName("orders");
        rootProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        MergeTableProperties childProp = new MergeTableProperties();
        childProp.setId("sub-node-1");
        childProp.setTableName("order_items");
        childProp.setMergeType(MergeTableProperties.MergeType.updateWrite);
        rootProp.setChildren(List.of(childProp));
        mergeNode.setMergeProperties(List.of(rootProp));
        TableNode tgtNode = new TableNode();
        tgtNode.setId("tgt-node-1");
        tgtNode.setName("orders_merged");
        tgtNode.setTableName("orders_merged");
        tgtNode.setConnectionId(oldTgt.toHexString());
        tgtNode.setDatabaseType("Mysql");

        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName(seed.uniqueName("merge-dag-0122"));
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setType("initial_sync+cdc");
        task.setStatus(TaskDto.STATUS_EDIT);
        task.setDag(DAG.build(new Dag(
                new ArrayList<>(List.of(
                        new Edge("src-node-1", "merge-node-1"),
                        new Edge("sub-node-1", "merge-node-1"),
                        new Edge("merge-node-1", "tgt-node-1"))),
                new ArrayList<>(List.of(srcNode, subNode, mergeNode, tgtNode)))));

        byte[] gz = TestArchiveHelper.gzip(JsonUtil.toJsonUseJackson(List.of(
                new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(cSrc)),
                new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(cSub)),
                new TaskUpAndLoadDto("Connections", JsonUtil.toJsonUseJackson(cTgt)),
                new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(task)))));
        HttpResponse<String> resp = importTaskMultipart(token, "merge.json.gz", gz, Map.of("importMode", "import_as_copy"));
        Stage9ATm04Support.assertHttpOk(resp, "主从合并副本导入");

        TaskDto imported = findTaskDtoByName(task.getName(), admin);
        assertNotNull(imported);
        Map<String, String> connIdByNodeName = new HashMap<>();
        for (Node<?> node : imported.getDag().getNodes()) {
            if (node instanceof TableNode tableNode) {
                connIdByNodeName.put(tableNode.getTableName(), tableNode.getConnectionId());
            }
        }
        assertNotEquals(oldSrc.toHexString(), connIdByNodeName.get("orders"));
        assertNotEquals(oldSub.toHexString(), connIdByNodeName.get("order_items"));
        assertNotEquals(oldTgt.toHexString(), connIdByNodeName.get("orders_merged"));
        assertNotNull(dataSourceService.findById(new ObjectId(connIdByNodeName.get("orders")), admin));
        assertNotNull(dataSourceService.findById(new ObjectId(connIdByNodeName.get("order_items")), admin));
        assertNotNull(dataSourceService.findById(new ObjectId(connIdByNodeName.get("orders_merged")), admin));
    }

    @Test
    @DisplayName("TM-04.1-01 单/多任务导出文件名规则、运行时状态清洗与 PDK API 版本回填")
    void shouldFormatExportFileNameAndSanitizeRuntimeState() {
        UserDetail admin = newAdmin("04101");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("04101");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "2.3.4", "GA", List.of("All"), null);

        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-04101"), hash, Map.of("host", "127.0.0.1"), admin);
        ObjectId tgtConn = seedRichConnection(seed.uniqueName("tgt-04101"), hash, Map.of("host", "127.0.0.1"), admin);
        String taskName1 = seed.uniqueName("single-exp");
        String taskName2 = seed.uniqueName("multi-exp");
        ObjectId taskId1 = seedSimpleSyncTask(taskName1, srcConn, tgtConn, hash, admin);
        ObjectId taskId2 = seedSimpleSyncTask(taskName2, srcConn, tgtConn, hash, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId1),
                new Document("$set", new Document("status", "running")
                        .append("syncStatus", "error")
                        .append("agentId", "agent-01")
                        .append("attrs", new Document("runtimeKey", "runtimeVal"))
                        .append("statuses", List.of(new Document("status", "running")))
                        .append("listtags", List.of(new Document("id", "tag-1").append("value", "v1")))));

        String today = DateUtil.today().replace("-", "");
        HttpResponse<byte[]> singleResp = httpGetBytes("/api/Task/batch/load?taskId=" + taskId1.toHexString(), bearerHeaders(token));
        assertEquals(200, singleResp.statusCode());
        String singleDisp = singleResp.headers().firstValue("Content-Disposition").orElse("");
        assertTrue(singleDisp.contains(taskName1 + "-" + today + ".json.gz"), "单任务导出文件名异常: " + singleDisp);

        HttpResponse<byte[]> batchResp = httpGetBytes(
                "/api/Task/batch/load?taskId=" + taskId1.toHexString() + "&taskId=" + taskId2.toHexString(), bearerHeaders(token));
        assertEquals(200, batchResp.statusCode());
        String batchDisp = batchResp.headers().firstValue("Content-Disposition").orElse("");
        assertTrue(batchDisp.contains("task_batch-" + today + ".json.gz"), "多任务导出文件名异常: " + batchDisp);

        List<TaskUpAndLoadDto> entries = Stage9ATm04Support.parseExportedTaskPackage(gunzipToString(singleResp.body()));
        TaskDto exportedTask = entries.stream()
                .filter(e -> "Task".equals(e.getCollectionName()))
                .map(e -> JsonUtil.parseJsonUseJackson(e.getJson(), TaskDto.class))
                .findFirst().orElseThrow();
        assertAll(
                () -> assertEquals("edit", exportedTask.getStatus()),
                () -> assertEquals(SyncStatus.NORMAL, exportedTask.getSyncStatus()),
                () -> assertTrue(exportedTask.getStatuses() == null || exportedTask.getStatuses().isEmpty()),
                () -> assertTrue(exportedTask.getAttrs() == null || exportedTask.getAttrs().isEmpty()),
                () -> assertNull(exportedTask.getAgentId()),
                () -> assertNull(exportedTask.getListtags()),
                () -> assertNull(exportedTask.getUserId()));

        DataSourceConnectionDto exportedConn = entries.stream()
                .filter(e -> "Connections".equals(e.getCollectionName()))
                .map(e -> JsonUtil.parseJsonUseJackson(e.getJson(), DataSourceConnectionDto.class))
                .findFirst().orElseThrow();
        assertNull(exportedConn.getConnectionString());
        assertEquals("2.3.4", exportedConn.getDefinitionPdkAPIVersion());
    }

    @Test
    @DisplayName("TM-04.1-02 导出脱敏漏项探测：sslKey/sslKeyPassword 与嵌套 config 敏感键 (TAP-13439)")
    void shouldExposeMissingSslKeyAndNestedConfigMaskingInTaskExport() {
        UserDetail admin = newAdmin("04102");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("04102");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("password", "TopConfigPwd#02");
        cfg.put("sslPass", "TopSslPass#02");
        cfg.put("sslKey", "BEGIN-PRIVATE-KEY-SSL-02");
        cfg.put("sslKeyPassword", "SslKeySecretPwd#02");
        cfg.put("tls", Map.of("password", "NestedTlsPwd#02"));
        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-04102"), hash, cfg, admin);
        ObjectId tgtConn = seedRichConnection(seed.uniqueName("tgt-04102"), hash, cfg, admin);
        ObjectId taskId = seedSimpleSyncTask(seed.uniqueName("mask-gap"), srcConn, tgtConn, hash, admin);

        String exportedJson = gunzipToString(exportTaskGzip(token, taskId.toHexString()));
        // 顶层与 MASK_PROPERTIES 已覆盖的字段必被置空
        ItAssertions.assertNoSecretLeaked(exportedJson, "TopFieldPwd#88", "TopConfigPwd#02", "TopSslPass#02");

        // 源码 MASK_PROPERTIES 未含 sslKey/sslKeyPassword 且 maskExportConnection 不递归子 Map
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#20/TM-DEF-142",
                "TaskServiceImpl#MASK_PROPERTIES 未含 sslKey/sslKeyPassword 且 maskExportConnection 不递归嵌套 config",
                "检测到明文凭据泄露",
                () -> ItAssertions.assertNoSecretLeaked(
                        exportedJson,
                        "BEGIN-PRIVATE-KEY-SSL-02",
                        "SslKeySecretPwd#02",
                        "NestedTlsPwd#02"));
    }

    @Test
    @DisplayName("TM-04.1-03 导出含 CustomProcessorNode 与 MetadataInstances 任务包及 cover 差异")
    void shouldExportCustomNodeAndRespectCoverFlagOnImport() {
        UserDetail admin = newAdmin("04103");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("04103");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-04103"), hash, Map.of("host", "127.0.0.1"), admin);
        ObjectId tgtConn = seedRichConnection(seed.uniqueName("tgt-04103"), hash, Map.of("host", "127.0.0.1"), admin);
        seedDatabaseMetadata(srcConn, "src-04103", admin);
        ObjectId customNodeId = Stage9ATm04Support.seedCustomNode(seed, "cn-04103", "template-v1", admin);
        trackedExtraCustomNodes.add(customNodeId);

        Document srcNode = new Document("id", "src-cn").append("type", "table").append("name", "src").append("tableName", "t1").append("connectionId", srcConn.toHexString());
        Document customNode = new Document("id", "mid-cn").append("type", "custom_processor").append("name", "cn").append("customNodeId", customNodeId.toHexString());
        Document tgtNode = new Document("id", "tgt-cn").append("type", "table").append("name", "tgt").append("tableName", "t2").append("connectionId", tgtConn.toHexString());
        ObjectId nodeMetaId = new ObjectId();
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document("_id", nodeMetaId)
                .append("original_name", "t1")
                .append("name", "t1")
                .append("meta_type", "table")
                .append("nodeId", "src-cn")
                .append("qualified_name", "T_" + srcConn.toHexString() + "_src-cn")
                .append("source", new Document("_id", srcConn.toHexString())
                        .append("database_password", "NodeMetaSecret#03")
                        .append("database_uri", "mysql://u:NodeMetaUri#03@127.0.0.1:3306/db"))
                .append("is_deleted", false)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("custom-task"))
                .append("syncType", "sync")
                .append("type", "initial_sync+cdc")
                .append("status", "edit")
                .append("dag", new Document("nodes", List.of(srcNode, customNode, tgtNode))
                        .append("edges", List.of(
                                new Document("source", "src-cn").append("target", "mid-cn"),
                                new Document("source", "mid-cn").append("target", "tgt-cn"))))
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));

        byte[] gzBytes = exportTaskGzip(token, taskId.toHexString());
        String exportedJson = gunzipToString(gzBytes);
        ItAssertions.assertNoSecretLeaked(exportedJson, "NodeMetaSecret#03", "NodeMetaUri#03");
        List<TaskUpAndLoadDto> entries = Stage9ATm04Support.parseExportedTaskPackage(exportedJson);
        assertTrue(entries.stream().anyMatch(e -> "CustomNodeTemps".equals(e.getCollectionName())));
        assertTrue(entries.stream().anyMatch(e -> "MetadataInstances".equals(e.getCollectionName())));

        // 修改目标库 CustomNodeTemps 为 template-v2，验证非 replace 不覆盖，replace 覆盖为 template-v1（含跨用户按 _id 查重）
        UserDetail otherUser = newAdmin("04103-other");
        String otherToken = seed.seedAccessToken(otherUser);
        mongoTemplate.getCollection(Stage9ATm04Support.COLL_CUSTOM_NODE_TEMPS).updateOne(
                new Document("_id", customNodeId), new Document("$set", new Document("template", "template-v2")));

        Stage9ATm04Support.assertHttpOk(
                importTaskMultipart(otherToken, "cn-copy.json.gz", gzBytes, Map.of("importMode", "import_as_copy")),
                "跨用户 import_as_copy 不应覆写已有自定义节点");
        assertEquals("template-v2",
                seed.findDocById(Stage9ATm04Support.COLL_CUSTOM_NODE_TEMPS, customNodeId).getString("template"));

        Stage9ATm04Support.assertHttpOk(
                importTaskMultipart(token, "cn-replace.json.gz", gzBytes, Map.of("importMode", "replace")),
                "replace 应覆写自定义节点");
        assertEquals("template-v1",
                seed.findDocById(Stage9ATm04Support.COLL_CUSTOM_NODE_TEMPS, customNodeId).getString("template"));
    }

    @Test
    @DisplayName("TM-04.1-04 导入扩展名白名单旁路、null 数组与单条脏条目跳过容错")
    void shouldBypassUnknownExtensionRejectNullPayloadAndSkipCorruptEntry() {
        UserDetail admin = newAdmin("04104");
        String token = seed.seedAccessToken(admin);
        String hash = pdkHash("04104");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), null);

        long beforeTasks = countUserTasks(admin);
        HttpResponse<String> txtResp = importTaskMultipart(token, "ignored.txt", Stage9ATm04Support.utf8("plain"), Map.of());
        Stage9ATm04Support.assertHttpOk(txtResp, ".txt 后缀旁路");
        HttpResponse<String> zipResp = importTaskMultipart(token, "ignored.zip", Stage9ATm04Support.utf8("zip"), Map.of());
        Stage9ATm04Support.assertHttpOk(zipResp, ".zip 后缀旁路");
        assertEquals(beforeTasks, countUserTasks(admin));

        HttpResponse<String> nullResp = importTaskMultipart(
                token, "null.json.gz", TestArchiveHelper.gzip("null"), Map.of("importMode", "import_as_copy"));
        assertEquals("Task.ImportFormatError", Stage9ATm04Support.extractCode(nullResp));

        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-04104"), hash, Map.of("host", "127.0.0.1"), admin);
        TaskDto validTask = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("valid-mixed"), srcConn.toHexString(), srcConn.toHexString(), "s1", "t1");
        List<TaskUpAndLoadDto> mixed = List.of(
                new TaskUpAndLoadDto("Task", "{not-valid-json"),
                new TaskUpAndLoadDto("UnknownColl", "{\"foo\":\"bar\"}"),
                new TaskUpAndLoadDto("Task", JsonUtil.toJsonUseJackson(validTask)));
        HttpResponse<String> mixedResp = importTaskMultipart(
                token, "mixed.json.gz", TestArchiveHelper.gzip(JsonUtil.toJsonUseJackson(mixed)), Map.of("importMode", "import_as_copy"));
        Stage9ATm04Support.assertHttpOk(mixedResp, "混入脏条目应返回 ok");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#20/TM-DEF-152",
                "TaskServiceImpl#batchUpTask:4377 未判空 JsonUtil.parseJsonUseJackson 失败返回的 null，tasks.add(null) 致 batchImport NPE 被吞并导致后续合法任务丢失",
                "expected: not <null>",
                () -> assertNotNull(seed.findTaskDoc(validTask.getId()), "合法条目应落库（id=" + validTask.getId() + "）"));
    }

    @Test
    @DisplayName("TM-04.1-05 BatchUpChecker PDK 连接器注册与 API 版本三态矩阵及 groupImport 限制")
    void shouldEnforceBatchUpCheckerConnectorRegistrationAndVersionMatrix() {
        UserDetail admin = newAdmin("04105");
        String hashV2 = pdkHash("04105-v2");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql-pdk", hashV2, "Mysql", "2.0.0", "GA", List.of("All"), null);

        DataSourceConnectionDto unknownConn = buildConnDto(new ObjectId(), "unreg", "UnknownDbX", "h-x", "1.0.0", Map.of());
        BizException notRegEx = assertThrows(BizException.class,
                () -> batchUpChecker.checkDataSourceConnection(List.of(unknownConn), admin, false));
        assertEquals("task.import.connection.check.ConnectorNotRegister", notRegEx.getErrorCode());

        DataSourceConnectionDto lowerConn = buildConnDto(new ObjectId(), "low", "Mysql", hashV2, "1.0.0", Map.of());
        assertDoesNotThrow(() -> batchUpChecker.checkDataSourceConnection(List.of(lowerConn), admin, false));
        assertEquals("mysql-pdk", lowerConn.getDefinitionPdkId());

        DataSourceConnectionDto higherConn = buildConnDto(new ObjectId(), "high", "Mysql", hashV2, "9.0.0", Map.of());
        BizException tooHighEx = assertThrows(BizException.class,
                () -> batchUpChecker.checkDataSourceConnection(List.of(higherConn), admin, false));
        assertEquals("task.import.connection.check.ConnectorVersionTooHeight", tooHighEx.getErrorCode());

        DataSourceConnectionDto blankVerConn = buildConnDto(new ObjectId(), "blank", "Mysql", hashV2, "", Map.of());
        assertDoesNotThrow(() -> batchUpChecker.checkDataSourceConnection(List.of(blankVerConn), admin, false));

        String hashFile = pdkHash("04105-file");
        Stage9ATm04Support.seedPdkDefinition(seed, "csv-pdk", hashFile, "CSV", "1.0.0", "Alpha", List.of("File"), null);
        DataSourceConnectionDto fileConn = buildConnDto(new ObjectId(), "csv", "CSV", hashFile, "1.0.0", Map.of());
        BizException noSupportEx = assertThrows(BizException.class,
                () -> batchUpChecker.checkDataSourceConnection(List.of(fileConn), admin, true));
        assertEquals("Connection.No.Supported", noSupportEx.getErrorCode());

        String hashSaas = pdkHash("04105-saas");
        Stage9ATm04Support.seedPdkDefinition(seed, "hubspot-pdk", hashSaas, "HubSpot", "1.0.0", "GA", List.of("SaaS"), null);
        DataSourceConnectionDto saasConn = buildConnDto(new ObjectId(), "hubspot", "HubSpot", hashSaas, "1.0.0", Map.of());
        BizException saasEx = assertThrows(BizException.class,
                () -> batchUpChecker.checkDataSourceConnection(List.of(saasConn), admin, true));
        assertEquals("Connection.No.Supported", saasEx.getErrorCode());

        String hashMongo = pdkHash("04105-mongo");
        Stage9ATm04Support.seedPdkDefinition(seed, "mongodb", hashMongo, "MongoDB", "1.0.0", "GA", List.of("schema-free"), null);
        DataSourceConnectionDto mongoConn = buildConnDto(new ObjectId(), "mongo", "MongoDB", hashMongo, "1.0.0", Map.of());
        assertDoesNotThrow(() -> batchUpChecker.checkDataSourceConnection(List.of(mongoConn), admin, true));
    }

    @Test
    @DisplayName("TM-04.1-06 replace 实际仅按 name 查重（忽略 syncType/dbType）且缺 _id 连接硬拒")
    void shouldMatchReplaceByNameOnlyAndRejectConnectionMissingId() {
        UserDetail admin = newAdmin("04106");
        String hash = pdkHash("04106");
        ObjectId srcConn = seedRichConnection(seed.uniqueName("src-04106"), hash, Map.of("host", "127.0.0.1"), admin);
        String taskName = seed.uniqueName("name-only-task");
        ObjectId existingTaskId = seed.seedMigrateTask(taskName, "edit", srcConn, srcConn, List.of("t1"), admin);

        TaskDto syncWithSameName = buildMinimalSyncDto(
                new ObjectId(), taskName, srcConn.toHexString(), srcConn.toHexString(), "s", "t");
        syncWithSameName.setDesc("overwrote-migrate");
        taskService.batchImport(
                List.of(syncWithSameName), admin, ImportModeEnum.REPLACE,
                Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), Collections.emptyList());
        Document updatedTask = seed.findTaskDoc(existingTaskId);
        assertEquals("overwrote-migrate", updatedTask.getString("desc"));
        assertEquals("migrate", updatedTask.getString("syncType"),
                "TaskServiceImpl#batchImport 仅按 name 查重覆盖了同名 migrate 任务配置，但 checkTask:783 保留原 syncType=migrate");

        TaskDto reuseSameName = buildMinimalSyncDto(
                new ObjectId(), taskName, srcConn.toHexString(), srcConn.toHexString(), "s", "t");
        reuseSameName.setDesc("overwrote-via-reuse");
        taskService.batchImport(
                List.of(reuseSameName), admin, ImportModeEnum.REUSE_EXISTING,
                Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), Collections.emptyList());
        assertEquals("overwrote-via-reuse", seed.findTaskDoc(existingTaskId).getString("desc"));

        String pgHash = pdkHash("04106-pg");
        Stage9ATm04Support.seedPdkDefinition(seed, "postgres", pgHash, "Postgres", "1.0.0", "GA", List.of("All"), null);
        String connName = seed.uniqueName("name-only-conn");
        ObjectId existingConnId = seedRichConnection(connName, hash, Map.of("host", "10.0.0.1"), admin);
        ObjectId incomingPgId = new ObjectId();
        DataSourceConnectionDto pgSameName = buildConnDto(
                incomingPgId, connName, "Postgres", pgHash, "1.0.0", Map.of("host", "10.0.0.2"));
        Map<String, DataSourceConnectionDto> replaced = dataSourceService.batchImport(
                List.of(pgSameName), admin, ImportModeEnum.REPLACE);
        assertEquals(existingConnId, replaced.get(incomingPgId.toHexString()).getId());
        assertEquals("Postgres", dataSourceService.findById(existingConnId, admin).getDatabase_type());

        DataSourceConnectionDto missingId = buildConnDto(null, "no-id-conn", "Mysql", hash, "1.0.0", Map.of());
        BizException ex = assertThrows(BizException.class,
                () -> dataSourceService.batchImport(List.of(missingId), admin, ImportModeEnum.REPLACE));
        assertEquals("Import.ConnectionMissingId", ex.getErrorCode());
    }

    @Test
    @DisplayName("TM-04.1-07 伪删除态（deleting/delete_failed）任务按导入模式恢复矩阵")
    void shouldReviveDeletedTasksOnlyForOverwriteImportModes() {
        UserDetail admin = newAdmin("04107");
        String hash = pdkHash("04107");
        ObjectId connId = seedRichConnection(seed.uniqueName("conn-04107"), hash, Map.of(), admin);

        for (ImportModeEnum mode : List.of(ImportModeEnum.GROUP_IMPORT, ImportModeEnum.REPLACE, ImportModeEnum.REUSE_EXISTING)) {
            ObjectId tid = seedSimpleSyncTask(seed.uniqueName("revive-" + mode.name()), connId, connId, hash, admin);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", tid),
                    new Document("$set", new Document("is_deleted", true).append("status", TaskDto.STATUS_DELETE_FAILED).append("deleteName", "del-x")));
            TaskDto dto = buildMinimalSyncDto(tid, seed.findTaskDoc(tid).getString("name"), connId.toHexString(), connId.toHexString(), "s", "t");
            Map<String, DataSourceConnectionDto> conMap = mode == ImportModeEnum.CANCEL_IMPORT
                    ? Map.of(connId.toHexString(), dataSourceService.findById(connId, admin))
                    : Map.of();
            taskService.batchImport(List.of(dto), admin, mode, Collections.emptyList(), conMap, new HashMap<>(), new HashMap<>(), Collections.emptyList());
            Document after = seed.findTaskDoc(tid);
            assertEquals(false, after.getBoolean("is_deleted"), mode + " 应清除 is_deleted");
            assertNull(after.get("deleteName"), mode + " 应 unset deleteName");
            assertNotEquals(TaskDto.STATUS_DELETE_FAILED, after.getString("status"), mode + " 应离开 delete_failed");
        }

        for (ImportModeEnum mode : List.of(ImportModeEnum.IMPORT_AS_COPY, ImportModeEnum.CANCEL_IMPORT)) {
            ObjectId tid = seedSimpleSyncTask(seed.uniqueName("keep-del-" + mode.name()), connId, connId, hash, admin);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", tid),
                    new Document("$set", new Document("is_deleted", true).append("status", TaskDto.STATUS_DELETING)));
            TaskDto dto = buildMinimalSyncDto(tid, seed.findTaskDoc(tid).getString("name"), connId.toHexString(), connId.toHexString(), "s", "t");
            Map<String, DataSourceConnectionDto> conMap = mode == ImportModeEnum.CANCEL_IMPORT
                    ? Map.of(connId.toHexString(), dataSourceService.findById(connId, admin))
                    : Map.of();
            taskService.batchImport(List.of(dto), admin, mode, Collections.emptyList(), conMap, new HashMap<>(), new HashMap<>(), Collections.emptyList());
            Document after = seed.findTaskDoc(tid);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#20/TM-DEF-151",
                    "TaskServiceImpl#handleImportAsCopyMode:4806 的 idQuery 排除 is_deleted=true，导致 IMPORT_AS_COPY 与 CANCEL_IMPORT 均未分配新 ID 并原地覆写复活同 _id 软删任务",
                    "expected: <true> but was: <false>",
                    () -> assertEquals(true, after.getBoolean("is_deleted"), mode + " 不应恢复原删除态任务"));
        }
    }

    @Test
    @DisplayName("TM-04.1-08 GROUP_IMPORT 配置一致免停机跳过、resetTaskList 强制重置与 externalStorageMap 键缺陷")
    void shouldSkipEqualGroupImportResetWhenRequestedAndExposeExternalStorageMapBug() {
        UserDetail admin = newAdmin("04108");
        String hash = pdkHash("04108");
        ObjectId connId = seedRichConnection(seed.uniqueName("conn-04108"), hash, Map.of(), admin);
        Document systemDefaultExt = mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .find(new Document("defaultStorage", true)).first();
        ObjectId defaultExtId = systemDefaultExt != null
                ? systemDefaultExt.getObjectId("_id")
                : seed.seedExternalStorage("default-ext-04108", "mongodb", "mongodb://127.0.0.1:27017/ext", true, admin);
        ObjectId missingExtId = new ObjectId();

        TaskDto taskDto = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("grp-cfg-04108"), connId.toHexString(), connId.toHexString(), "s1", "t1");
        taskDto.getDag().getNodes().get(0).setExternalStorageId(defaultExtId.toHexString());
        taskService.batchImport(List.of(taskDto), admin, ImportModeEnum.GROUP_IMPORT,
                Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), new ArrayList<>());

        // 配置一致直接返 0L
        TaskDto sameDto = taskService.findById(taskDto.getId(), admin);
        Map<String, Object> skipResult = taskService.batchImport(List.of(sameDto), admin, ImportModeEnum.GROUP_IMPORT,
                Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), new ArrayList<>());
        assertEquals(0L, skipResult.get(taskDto.getId().toHexString()));

        // resetTaskList 强制重置并清理运行态 attrs
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskDto.getId()),
                new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN)
                        .append("attrs", new Document("edgeMilestones", Map.of("k", "v"))
                                .append("syncProgress", Map.of("p", "v")))));
        TaskDto resetDto = taskService.findById(taskDto.getId(), admin);
        resetDto.setAttrs(new HashMap<>(Map.of("edgeMilestones", Map.of("k", "v"), "syncProgress", Map.of("p", "v"))));
        taskService.batchImport(List.of(resetDto), admin, ImportModeEnum.GROUP_IMPORT,
                Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), List.of(taskDto.getId().toHexString()));
        Document afterReset = seed.findTaskDoc(taskDto.getId());
        Document attrsAfter = afterReset.get("attrs", Document.class);
        assertTrue(attrsAfter == null || (!attrsAfter.containsKey("edgeMilestones") && !attrsAfter.containsKey("syncProgress")));

        // running 任务配置不一致且未保留状态时触发 pause 并清空 5 项运行态 attrs（含 HeartbeatWatchdog）
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskDto.getId()),
                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
        TaskDto runningChanged = taskService.findById(taskDto.getId(), admin);
        runningChanged.setReadBatchSize(999);
        runningChanged.setAttrs(new HashMap<>(Map.of(
                TaskServiceImpl.EDGE_MILESTONES, Map.of("k", "v"),
                TaskServiceImpl.SYNC_PROGRESS, Map.of("p", "v"),
                com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog.CONFIG, Map.of("c", 1),
                com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog.HEALTH, Map.of("h", 1),
                com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog.RECOVERY, Map.of("r", 1))));
        TaskServiceImpl spyTaskService = org.mockito.Mockito.spy(
                (TaskServiceImpl) org.springframework.test.util.AopTestUtils.getUltimateTargetObject(taskService));
        java.util.concurrent.atomic.AtomicBoolean pauseCalled = new java.util.concurrent.atomic.AtomicBoolean(false);
        org.mockito.Mockito.doAnswer(inv -> {
            pauseCalled.set(true);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", inv.getArgument(0)),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
            return null;
        }).when(spyTaskService).pause(org.mockito.ArgumentMatchers.eq(taskDto.getId()), org.mockito.ArgumentMatchers.eq(admin), org.mockito.ArgumentMatchers.eq(false));
        Boolean equalWhenRunning = (Boolean) Stage9ATm04Support.invokeDeclared(
                spyTaskService,
                "checkTaskConfig",
                new Class<?>[]{TaskDto.class, UserDetail.class, ImportModeEnum.class, List.class, Map.class, boolean.class},
                runningChanged, admin, ImportModeEnum.GROUP_IMPORT, null, new HashMap<>(), false);
        assertFalse(equalWhenRunning);
        assertTrue(pauseCalled.get(), "running 且配置不一致应触发 pause");
        Map<String, Object> cleanedAttrs = runningChanged.getAttrs();
        assertAll(
                () -> assertFalse(cleanedAttrs.containsKey(TaskServiceImpl.EDGE_MILESTONES)),
                () -> assertFalse(cleanedAttrs.containsKey(TaskServiceImpl.SYNC_PROGRESS)),
                () -> assertFalse(cleanedAttrs.containsKey(com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog.CONFIG)),
                () -> assertFalse(cleanedAttrs.containsKey(com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog.HEALTH)),
                () -> assertFalse(cleanedAttrs.containsKey(com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog.RECOVERY)));

        // 验证 checkTaskConfig 中 externalStorageMap 键错缺陷：先 setExternalStorageId(newId) 再 put(node.getExternalStorageId(), newId)
        Map<String, String> externalStorageMap = new HashMap<>();
        TaskDto extDto = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("ext-cache-04108"), connId.toHexString(), connId.toHexString(), "s2", "t2");
        extDto.getDag().getNodes().get(0).setExternalStorageId(missingExtId.toHexString());
        Stage9ATm04Support.invokeDeclared(
                taskService,
                "checkTaskConfig",
                new Class<?>[]{TaskDto.class, UserDetail.class, ImportModeEnum.class, List.class, Map.class, boolean.class},
                extDto, admin, ImportModeEnum.GROUP_IMPORT, List.of(), externalStorageMap, false);
        assertEquals(defaultExtId.toHexString(), extDto.getDag().getNodes().get(0).getExternalStorageId());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#20/TM-DEF-157",
                "TaskServiceImpl#checkTaskConfig 先 setExternalStorageId(newId) 再 put(node.getExternalStorageId(), newId)，导致缓存键变成新 ID",
                "but was: <null>",
                () -> assertEquals(defaultExtId.toHexString(), externalStorageMap.get(missingExtId.toHexString())));
    }

    @Test
    @DisplayName("TM-04.1-09 REPLACE/GROUP_IMPORT 覆盖连接保留既有秘密凭据与默认外部存储回落")
    void shouldPreserveExistingSecretsAndFallbackDefaultExternalStorageOnOverwrite() {
        UserDetail admin = newAdmin("04109");
        String hash = pdkHash("04109");
        Stage9ATm04Support.seedPdkDefinition(seed, "mysql", hash, "Mysql", "1.0.0", "GA", List.of("All"), Stage9ATm04Support.mysqlPasswordProperties());
        Document systemDefaultExt = mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .find(new Document("defaultStorage", true)).first();
        ObjectId defaultExtId = systemDefaultExt != null
                ? systemDefaultExt.getObjectId("_id")
                : seed.seedExternalStorage("default-ext-04109", "mongodb", "mongodb://127.0.0.1:27017/ext", true, admin);

        String connName = seed.uniqueName("preserve-04109");
        ObjectId existingId = seedRichConnection(
                connName, hash,
                Map.of("host", "10.0.0.10", "password", "KeepCfgPwd#09", "sslKey", "KeepSslKey#09", "sslPass", "KeepSslPass#09"),
                admin);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", existingId),
                new Document("$set", new Document("database_uri", "mongodb://u:KeepUriPwd#09@127.0.0.1:27017/app")));

        DataSourceConnectionDto maskedIncoming = buildConnDto(
                existingId, connName, "Mysql", hash, "1.0.0",
                Map.of("host", "10.0.0.20", "password", "", "sslKey", "", "sslPass", ""));
        maskedIncoming.setDatabase_password("");
        maskedIncoming.setDatabase_uri("");
        maskedIncoming.setShareCDCExternalStorageId(new ObjectId().toHexString());

        dataSourceService.batchImport(List.of(maskedIncoming), admin, ImportModeEnum.REPLACE);
        DataSourceConnectionDto after = dataSourceService.findById(existingId, admin);
        assertAll(
                () -> assertEquals("10.0.0.20", after.getConfig().get("host")),
                () -> assertEquals("KeepCfgPwd#09", after.getConfig().get("password")),
                () -> assertEquals("KeepSslKey#09", after.getConfig().get("sslKey")),
                () -> assertEquals("KeepSslPass#09", after.getConfig().get("sslPass")),
                () -> assertEquals(com.tapdata.tm.utils.AES256Util.Aes256Encode("KeepUriPwd#09"), after.getDatabase_password()),
                () -> assertEquals("mongodb://u:KeepUriPwd#09@127.0.0.1:27017/app", after.getDatabase_uri()),
                () -> assertEquals(defaultExtId.toHexString(), after.getShareCDCExternalStorageId()));

        DataSourceConnectionDto groupMasked = buildConnDto(
                existingId, connName, "Mysql", hash, "1.0.0",
                Map.of("host", "10.0.0.30", "password", "", "sslKey", "", "sslPass", ""));
        groupMasked.setDatabase_password("");
        groupMasked.setDatabase_uri("");
        dataSourceService.batchImport(List.of(groupMasked), admin, ImportModeEnum.GROUP_IMPORT);
        DataSourceConnectionDto afterGroup = dataSourceService.findById(existingId, admin);
        assertAll(
                () -> assertEquals("10.0.0.30", afterGroup.getConfig().get("host")),
                () -> assertEquals("KeepCfgPwd#09", afterGroup.getConfig().get("password")),
                () -> assertEquals("mongodb://u:KeepUriPwd#09@127.0.0.1:27017/app", afterGroup.getDatabase_uri()));
    }

    @Test
    @DisplayName("TM-04.1-10 IMPORT_AS_COPY 无 _id 碰撞保留 ID vs 跨用户 _id 碰撞全重映射与 CacheNode 重置")
    void shouldDistinguishNameOnlyVsCrossUserIdCollisionAndResetCacheNode() {
        UserDetail adminA = newAdmin("04110-a");
        UserDetail adminB = newAdmin("04110-b");
        String hash = pdkHash("04110");
        ObjectId connA = seedRichConnection(seed.uniqueName("conn-a"), hash, Map.of(), adminA);
        ObjectId connB = seedRichConnection(seed.uniqueName("conn-b"), hash, Map.of(), adminB);

        // 1) 同名冲突但无 _id 碰撞：追加 _import / _import_import，保留原 _id 与节点 ID
        String conflictName = seed.uniqueName("dup-name");
        seedSimpleSyncTask(conflictName, connA, connA, hash, adminA);
        seedSimpleSyncTask(conflictName + "_import", connA, connA, hash, adminA);
        ObjectId freshId = new ObjectId();
        TaskDto noIdCollision = buildMinimalSyncDto(freshId, conflictName, connA.toHexString(), connA.toHexString(), "keep-src", "keep-tgt");
        taskService.batchImport(List.of(noIdCollision), adminA, ImportModeEnum.IMPORT_AS_COPY,
                Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), Collections.emptyList());
        Document copiedNoCollision = seed.findTaskDoc(freshId);
        assertNotNull(copiedNoCollision);
        assertEquals(conflictName + "_import_import", copiedNoCollision.getString("name"));
        assertEquals("keep-src", taskService.findById(freshId, adminA).getDag().getNodes().get(0).getId());

        // 2a) 跨用户同 _id 碰撞（不含 CacheNode）：重生成 _id/节点 UUID，同步重映射 Join/Merge/syncProgress
        ObjectId sharedTaskId = new ObjectId();
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", sharedTaskId)
                .append("name", seed.uniqueName("owner-b-collide"))
                .append("user_id", adminB.getUserId())
                .append("is_deleted", false));
        trackedExtraTasks.add(sharedTaskId);

        TableNode srcNode = new TableNode();
        srcNode.setId("old-src");
        srcNode.setName("src");
        srcNode.setTableName("src");
        srcNode.setConnectionId(connA.toHexString());
        TableNode rightNode = new TableNode();
        rightNode.setId("old-right");
        rightNode.setName("right");
        rightNode.setTableName("right");
        rightNode.setConnectionId(connA.toHexString());
        JoinProcessorNode joinNode = new JoinProcessorNode();
        joinNode.setId("old-join");
        joinNode.setName("join");
        joinNode.setLeftNodeId("old-src");
        joinNode.setRightNodeId("old-right");
        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("old-merge");
        mergeNode.setName("merge");
        MergeTableProperties mp = new MergeTableProperties();
        mp.setId("old-src");
        mergeNode.setMergeProperties(List.of(mp));
        TableNode tgtNode = new TableNode();
        tgtNode.setId("old-tgt");
        tgtNode.setName("tgt");
        tgtNode.setTableName("tgt");
        tgtNode.setConnectionId(connA.toHexString());

        TaskDto colliding = new TaskDto();
        colliding.setId(sharedTaskId);
        colliding.setName(seed.uniqueName("collide-copy"));
        colliding.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        colliding.setType("initial_sync+cdc");
        colliding.setStatus(TaskDto.STATUS_EDIT);
        String oldProgressKey = JsonUtil.toJsonUseJackson(List.of("old-src", "old-tgt"));
        colliding.setAttrs(new HashMap<>(Map.of("syncProgress", new LinkedHashMap<>(Map.of(oldProgressKey, Map.of("ok", true))))));
        colliding.setDag(DAG.build(new Dag(
                new ArrayList<>(List.of(
                        new Edge("old-src", "old-join"),
                        new Edge("old-right", "old-join"),
                        new Edge("old-join", "old-merge"),
                        new Edge("old-merge", "old-tgt"))),
                new ArrayList<>(List.of(srcNode, rightNode, joinNode, mergeNode, tgtNode)))));

        Map<String, String> taskMap = new HashMap<>();
        Map<String, String> nodeMap = new HashMap<>();
        taskService.batchImport(List.of(colliding), adminA, ImportModeEnum.IMPORT_AS_COPY,
                Collections.emptyList(), Map.of(), taskMap, nodeMap, Collections.emptyList());

        String newTaskIdHex = taskMap.get(sharedTaskId.toHexString());
        assertNotNull(newTaskIdHex);
        assertNotEquals(sharedTaskId.toHexString(), newTaskIdHex);
        TaskDto remapped = taskService.findById(new ObjectId(newTaskIdHex), adminA);
        assertAll(
                () -> assertEquals(nodeMap.get("old-src"), ((JoinProcessorNode) remapped.getDag().getNode(nodeMap.get("old-join"))).getLeftNodeId()),
                () -> assertEquals(nodeMap.get("old-right"), ((JoinProcessorNode) remapped.getDag().getNode(nodeMap.get("old-join"))).getRightNodeId()),
                () -> assertEquals(nodeMap.get("old-src"), ((MergeTableNode) remapped.getDag().getNode(nodeMap.get("old-merge"))).getMergeProperties().get(0).getId()));
        @SuppressWarnings("unchecked")
        Map<String, Object> sp = (Map<String, Object>) remapped.getAttrs().get("syncProgress");
        String expectedNewKey = JsonUtil.toJsonUseJackson(List.of(nodeMap.get("old-src"), nodeMap.get("old-tgt")));
        assertNotNull(sp);
        assertTrue(sp.containsKey(expectedNewKey), "syncProgress 节点列表 JSON key 应同步重映射: " + sp.keySet());

        // 2b) 含 CacheNode 时触发 resetCopiedCache 清空缓存位点与置 resetShareCacheTimestamps=true
        ObjectId cacheTaskId = new ObjectId();
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", cacheTaskId)
                .append("name", seed.uniqueName("owner-b-cache"))
                .append("user_id", adminB.getUserId())
                .append("is_deleted", false));
        trackedExtraTasks.add(cacheTaskId);
        TableNode cacheSrc = new TableNode();
        cacheSrc.setId("c-src");
        cacheSrc.setName("c-src");
        cacheSrc.setTableName("c_src");
        cacheSrc.setConnectionId(connA.toHexString());
        CacheNode cacheNode = new CacheNode();
        cacheNode.setId("c-node");
        cacheNode.setName("cache-old");
        cacheNode.setCacheName("cache-old");
        cacheNode.setCacheKeyRevision("rev-99");
        TaskDto cacheCopy = new TaskDto();
        cacheCopy.setId(cacheTaskId);
        cacheCopy.setName(seed.uniqueName("cache-copy"));
        cacheCopy.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        cacheCopy.setType("initial_sync");
        cacheCopy.setStatus(TaskDto.STATUS_EDIT);
        cacheCopy.setSnapshotDoneAt(123456L);
        cacheCopy.setCurrentEventTimestamp(654321L);
        cacheCopy.setDag(DAG.build(new Dag(
                new ArrayList<>(List.of(new Edge("c-src", "c-node"))),
                new ArrayList<>(List.of(cacheSrc, cacheNode)))));
        Map<String, String> cacheTaskMap = new HashMap<>();
        Map<String, String> cacheNodeMap = new HashMap<>();
        taskService.batchImport(List.of(cacheCopy), adminA, ImportModeEnum.IMPORT_AS_COPY,
                Collections.emptyList(), Map.of(), cacheTaskMap, cacheNodeMap, Collections.emptyList());
        TaskDto cacheRemapped = taskService.findById(new ObjectId(cacheTaskMap.get(cacheTaskId.toHexString())), adminA);
        assertAll(
                () -> assertTrue(cacheCopy.isResetShareCacheTimestamps()),
                () -> assertNull(cacheRemapped.getSnapshotDoneAt()),
                () -> assertNull(cacheRemapped.getCurrentEventTimestamp()),
                () -> assertNull(((CacheNode) cacheRemapped.getDag().getNode(cacheNodeMap.get("c-node"))).getCacheKeyRevision()));
    }

    @Test
    @DisplayName("TM-04.1-11 CANCEL_IMPORT 冲突拦截矩阵与元数据多段 qualifiedName 覆盖替换缺陷")
    void shouldRejectCancelImportConflictsAndExposeMetadataQualifiedNameOverwriteBug() {
        UserDetail admin = newAdmin("04111");
        String hash = pdkHash("04111");
        ObjectId connId = seedRichConnection(seed.uniqueName("conn-04111"), hash, Map.of(), admin);
        String existingName = seed.uniqueName("cancel-dup");
        seedSimpleSyncTask(existingName, connId, connId, hash, admin);

        long beforeCount = countUserTasks(admin);
        TaskDto dupNameTask = buildMinimalSyncDto(new ObjectId(), existingName, connId.toHexString(), connId.toHexString(), "s", "t");
        BizException dupTaskEx = assertThrows(BizException.class,
                () -> taskService.batchImport(List.of(dupNameTask), admin, ImportModeEnum.CANCEL_IMPORT,
                        Collections.emptyList(), Map.of(connId.toHexString(), dataSourceService.findById(connId, admin)),
                        new HashMap<>(), new HashMap<>(), Collections.emptyList()));
        assertEquals("Task.RepeatName", dupTaskEx.getErrorCode());

        TaskDto missingConnTask = buildMinimalSyncDto(
                new ObjectId(), seed.uniqueName("cancel-missing-conn"), new ObjectId().toHexString(), connId.toHexString(), "s", "t");
        BizException missingConnEx = assertThrows(BizException.class,
                () -> taskService.batchImport(List.of(missingConnTask), admin, ImportModeEnum.CANCEL_IMPORT,
                        Collections.emptyList(), Map.of(), new HashMap<>(), new HashMap<>(), Collections.emptyList()));
        assertEquals("Datasource.RepeatName", missingConnEx.getErrorCode());
        assertEquals(beforeCount, countUserTasks(admin));

        // 元数据多段 qualifiedName 覆盖缺陷：2307 行用 oldQualifiedName.replace(oldNodeId, newNodeId) 覆写了已替换的 connectionId/oldTaskId
        String oldConnId = new ObjectId().toHexString();
        String newConnId = new ObjectId().toHexString();
        String oldTaskId = new ObjectId().toHexString();
        String newTaskId = new ObjectId().toHexString();
        String oldNodeId = "node-old-" + UUID.randomUUID().toString().substring(0, 8);
        String newNodeId = "node-new-" + UUID.randomUUID().toString().substring(0, 8);

        DataSourceConnectionDto newConnDto = buildConnDto(new ObjectId(newConnId), "new-conn-04111", "Mysql", hash, "1.0.0", Map.of());
        MetadataInstancesDto meta = new MetadataInstancesDto();
        meta.setId(new ObjectId());
        meta.setMetaType("table");
        meta.setTaskId(oldTaskId);
        meta.setNodeId(oldNodeId);
        meta.setOriginalName("orders");
        meta.setQualifiedName("T_" + oldConnId + "_" + oldTaskId + "_" + oldNodeId);
        com.tapdata.tm.commons.schema.bean.SourceDto source = new com.tapdata.tm.commons.schema.bean.SourceDto();
        source.set_id(oldConnId);
        meta.setSource(source);

        metadataInstancesService.batchImport(
                List.of(meta),
                admin,
                Map.of(oldConnId, newConnDto),
                Map.of(oldTaskId, newTaskId),
                Map.of(oldNodeId, newNodeId));
        Document persisted = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("nodeId", newNodeId).append("user_id", admin.getUserId())).first();
        assertNotNull(persisted, "重映射后的节点元数据应落库");
        trackedExtraMetadata.add(persisted.getObjectId("_id"));
        String expectedQn = "T_" + newConnId + "_" + newTaskId + "_" + newNodeId;
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#20/TM-DEF-148",
                "MetadataInstancesServiceImpl#batchImport 使用 oldQualifiedName.replace(oldNodeId, newNodeId) 覆盖了已替换的 connectionId/oldTaskId",
                "but was: <T_" + oldConnId + "_" + oldTaskId + "_" + newNodeId + ">",
                () -> assertEquals(expectedQn, persisted.getString("qualified_name")));
    }
}
