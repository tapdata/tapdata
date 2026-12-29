package com.tapdata.tm.it.harness;

import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.service.DataPermissionService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * TM L1/L2 测试数据播种器与旁路查询助手。
 *
 * <p>字段名严格对齐生产实体映射（{@code User.externalUserId -> userId}、{@code BaseEntity.lastUpdAt -> last_updated}、
 * {@code BaseEntity.userId -> user_id}、{@code Worker.processId -> process_id} 等），
 * 所有写入与动态副作用集合均登记并在 {@link #reset()} 精确清理或还原，确保 DBForge 单库复用下零污染。
 */
public final class TmTestData {

    public static final String COLL_USER = "User";
    public static final String COLL_ACCESS_TOKEN = "AccessToken";
    public static final String COLL_WORKERS = "Workers";
    public static final String COLL_TASK = "Task";
    public static final String COLL_TASK_RECORD = "TaskRecord";
    public static final String COLL_CONNECTIONS = "Connections";
    public static final String COLL_DATABASE_TYPES = "DatabaseTypes";
    public static final String COLL_METADATA_INSTANCES = "MetadataInstances";
    public static final String COLL_EXTERNAL_STORAGE = "ExternalStorage";
    public static final String COLL_INSPECT = "Inspect";
    public static final String COLL_INSPECT_RESULT = "InspectResult";
    public static final String COLL_INSPECT_DETAILS = "InspectDetails";
    public static final String COLL_ALARM_INFO = "AlarmInfo";
    public static final String COLL_ALARM_RULE = "Settings_Alarm_Rule";
    public static final String COLL_ALARM_MAIL = "Settings_Alarm_Mail";
    public static final String COLL_USER_GROUP = "UserGroup";
    public static final String COLL_WEBHOOK_INFO = "WebHookInfo";
    public static final String COLL_WEBHOOK_HISTORY = "WebHookHistory";
    public static final String COLL_TASK_INSPECT = "TaskInspect";
    public static final String COLL_TASK_INSPECT_HISTORIES = "TaskInspectHistories";
    public static final String COLL_TASK_INSPECT_RESULTS = "TaskInspectResults";
    public static final String COLL_ROLE = "Role";
    public static final String COLL_ROLE_MAPPING = "RoleMapping";
    public static final String COLL_MONITORING_LOGS = "MonitoringLogs";
    public static final String COLL_MESSAGE_QUEUE = "MessageQueue";
    public static final String COLL_SETTINGS = "Settings";
    public static final String COLL_BEHAVIOR = "Behavior";
    public static final String COLL_CLUSTER_STATE = "ClusterState";
    public static final String COLL_SCHEDULE_LOCK = "DrsScheduleLock";

    private static final List<String> TENANT_SCOPED_COLLECTIONS = List.of(
            COLL_TASK,
            COLL_TASK_RECORD,
            COLL_CONNECTIONS,
            COLL_METADATA_INSTANCES,
            COLL_EXTERNAL_STORAGE,
            COLL_INSPECT,
            COLL_INSPECT_RESULT,
            COLL_INSPECT_DETAILS,
            COLL_TASK_INSPECT,
            COLL_TASK_INSPECT_HISTORIES,
            COLL_TASK_INSPECT_RESULTS,
            COLL_ALARM_INFO,
            COLL_ALARM_RULE,
            COLL_ALARM_MAIL,
            COLL_USER_GROUP,
            COLL_WEBHOOK_INFO,
            COLL_WEBHOOK_HISTORY,
            COLL_ROLE,
            COLL_ROLE_MAPPING,
            COLL_MONITORING_LOGS,
            COLL_MESSAGE_QUEUE,
            COLL_WORKERS
    );

    private record TrackedRecord(String collection, Object id) {
    }

    private record SettingSnapshot(String category, String key, Document previousDoc) {
    }

    private final MongoTemplate mongoTemplate;
    private final CacheManager cacheManager;
    private final List<TrackedRecord> tracked = new ArrayList<>();
    private final List<String> taskNamePrefixes = new ArrayList<>();
    private final Set<String> seededCustomerIds = new LinkedHashSet<>();
    private final Map<String, SettingSnapshot> settingSnapshots = new LinkedHashMap<>();
    private boolean dataPermissionCloudCaptured;
    private Boolean previousDataPermissionCloud;

    public TmTestData(MongoTemplate mongoTemplate, CacheManager cacheManager) {
        this.mongoTemplate = mongoTemplate;
        this.cacheManager = cacheManager;
    }

    /**
     * 强制设置系统 buildProfile（如 {@code DAAS} / {@code DFS}）并清空 Settings 缓存，
     * 同步刷新 {@link DataPermissionService#isCloud} 避免启动期缓存与测试配置脱节；{@link #reset()} 时自动恢复原值。
     */
    public void forceBuildProfile(String profile) {
        upsertSetting("System", "buildProfile", profile);
        DataPermissionService dp = DataPermissionService.getInstance();
        if (dp != null) {
            if (!dataPermissionCloudCaptured) {
                previousDataPermissionCloud = dp.isCloud;
                dataPermissionCloudCaptured = true;
            }
            dp.isCloud = "CLOUD".equals(profile) || "DRS".equals(profile) || "DFS".equals(profile);
        }
    }

    /**
     * 写入或覆盖单个 {@code Settings} 配置项，自动快照旧值并在 {@link #reset()} 恢复，确保用例间零串扰。
     */
    public void upsertSetting(String category, String key, Object value) {
        String mapKey = category + "::" + key;
        if (!settingSnapshots.containsKey(mapKey)) {
            Document existing = mongoTemplate.getCollection(COLL_SETTINGS)
                    .find(new Document("category", category).append("key", key))
                    .first();
            settingSnapshots.put(mapKey, new SettingSnapshot(category, key, existing));
        }
        Query query = Query.query(Criteria.where("category").is(category).and("key").is(key));
        Update update = new Update()
                .set("category", category)
                .set("key", key)
                .set("value", value)
                .set("default_value", value)
                .set("scope", "customer");
        mongoTemplate.upsert(query, update, COLL_SETTINGS);
        evictAllCaches();
    }

    /**
     * 播种进程内 SMTP 服务器配置到 {@code Settings(category=SMTP)}（明文协议，直接对接 {@code InProcessSmtpServer}）。
     */
    public void seedSmtpSettings(
            String host, int port, String user, String password, String from, String receivers, String titlePrefix) {
        upsertSetting("SMTP", "smtp.server.host", host);
        upsertSetting("SMTP", "smtp.server.port", String.valueOf(port));
        upsertSetting("SMTP", "smtp.server.user", user);
        upsertSetting("SMTP", "smtp.server.password", password);
        upsertSetting("SMTP", "email.send.address", from);
        upsertSetting("SMTP", "email.server.tls", "");
        if (receivers != null) {
            upsertSetting("SMTP", "email.receivers", receivers);
        }
        if (titlePrefix != null) {
            upsertSetting("SMTP", "email.title.prefix", titlePrefix);
        }
    }

    public void evictAllCaches() {
        if (cacheManager == null) {
            return;
        }
        for (String name : cacheManager.getCacheNames()) {
            Cache cache = cacheManager.getCache(name);
            if (cache != null) {
                cache.clear();
            }
        }
    }

    /**
     * 按真实 4 态账号字段与 BCrypt 密码哈希直插用户到 {@code User} 集合，供登录会话、单次会话互踢、
     * 冻结/未激活/未验证禁登及多租户隔离测试使用（退出自动清理）。
     */
    public UserDetail seedUserWithState(
            String externalUserId, String plainPassword, int role, int accountStatus, boolean emailVerified) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        String prefix = role == 1 ? "it-admin-" : "it-user-";
        String username = prefix + shortId();
        String email = username + "@tapdata.it";
        String passwordHash = (plainPassword != null && !plainPassword.isEmpty())
                ? cn.hutool.crypto.digest.BCrypt.hashpw(plainPassword)
                : "it-secret-hash";
        Document doc = new Document()
                .append("_id", id)
                .append("userId", externalUserId)
                .append("customId", externalUserId)
                .append("username", username)
                .append("email", email)
                .append("password", passwordHash)
                .append("accesscode", "it-access-code-" + shortId())
                .append("role", role)
                .append("account_status", accountStatus)
                .append("emailVerified", emailVerified)
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_USER).insertOne(doc);
        track(COLL_USER, id);
        seededCustomerIds.add(externalUserId);

        UserDetail detail = new UserDetail(
                id.toHexString(),
                externalUserId,
                username,
                passwordHash,
                "DAAS",
                doc.getString("accesscode"),
                true, true, true, accountStatus == 1,
                Collections.singletonList(new SimpleGrantedAuthority(role == 1 ? "ADMIN" : "USER"))
        );
        detail.setExternalUserId(externalUserId);
        detail.setEmail(email);
        return detail;
    }

    /**
     * 直接向指定 MongoDB 集合写入原始存量 BSON 文档（绕过 Spring Data 实体转换，自动补 {@code _id} 并在 {@link #reset()} 清理），
     * 用于回归历史版本存量漂移文档反序列化与升级兼容场景（{@code TM-20.2} / {@code TM-09.2} / {@code TM-10.5}）。
     */
    public Object seedRawBson(String collection, Document rawDocument) {
        Document copy = Document.parse(rawDocument.toJson());
        Object id = copy.get("_id");
        if (id == null) {
            id = new ObjectId();
            copy.put("_id", id);
        }
        mongoTemplate.getCollection(collection).insertOne(copy);
        track(collection, id);
        return id;
    }

    /**
     * 直插管理员用户到 {@code User} 集合，设置新鲜的 {@code last_updated} 避免触发外部 TCM 远程查询。
     */
    public UserDetail seedAdminUser(String externalUserId) {
        return seedUser(externalUserId, 1, "ADMIN", "it-admin-");
    }

    /**
     * 直插普通非管理员用户到 {@code User} 集合（支持多租户隔离与权限边界测试）。
     */
    public UserDetail seedRegularUser(String externalUserId) {
        return seedUser(externalUserId, 0, "USER", "it-user-");
    }

    private UserDetail seedUser(String externalUserId, int role, String authority, String prefix) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        String username = prefix + shortId();
        String email = username + "@tapdata.it";
        Document doc = new Document()
                .append("_id", id)
                .append("userId", externalUserId)
                .append("customId", externalUserId)
                .append("username", username)
                .append("email", email)
                .append("password", "it-secret-hash")
                .append("accesscode", "it-access-code-" + shortId())
                .append("role", role)
                .append("account_status", 1)
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_USER).insertOne(doc);
        track(COLL_USER, id);
        seededCustomerIds.add(externalUserId);

        UserDetail detail = new UserDetail(
                id.toHexString(),
                externalUserId,
                username,
                "it-secret-hash",
                "DAAS",
                doc.getString("accesscode"),
                true, true, true, true,
                Collections.singletonList(new SimpleGrantedAuthority(authority))
        );
        detail.setExternalUserId(externalUserId);
        detail.setEmail(email);
        return detail;
    }

    /**
     * 为指定用户播种真实 {@code AccessToken}（可用于真实 HTTP {@code Authorization: Bearer <token>} 或 WS 鉴权）。
     */
    public String seedAccessToken(UserDetail owner) {
        return seedAccessToken(owner, 3600L);
    }

    /**
     * 为指定用户播种真实企业 RBAC 角色与权限点映射（写入 {@code Role} 与 {@code RoleMapping} 集合），
     * 用于企业版 {@code ModuleAccess} 与 {@code PermissionServiceImpl} 真库鉴权测试。
     */
    public ObjectId seedUserPermissions(UserDetail user, String... permissionNames) {
        ObjectId roleId = new ObjectId();
        Document roleDoc = new Document("_id", roleId)
                .append("name", uniqueName("it-role"))
                .append("customId", user.getCustomerId())
                .append("createAt", new Date())
                .append("last_updated", new Date());
        mongoTemplate.getCollection(COLL_ROLE).insertOne(roleDoc);
        track(COLL_ROLE, roleId);

        ObjectId userMappingId = new ObjectId();
        mongoTemplate.getCollection(COLL_ROLE_MAPPING).insertOne(new Document("_id", userMappingId)
                .append("principalType", "USER")
                .append("principalId", user.getUserId())
                .append("roleId", roleId)
                .append("customId", user.getCustomerId())
                .append("createAt", new Date())
                .append("last_updated", new Date()));
        track(COLL_ROLE_MAPPING, userMappingId);

        if (permissionNames != null) {
            for (String perm : permissionNames) {
                ObjectId permMappingId = new ObjectId();
                mongoTemplate.getCollection(COLL_ROLE_MAPPING).insertOne(new Document("_id", permMappingId)
                        .append("principalType", "PERMISSION")
                        .append("principalId", perm)
                        .append("roleId", roleId)
                        .append("customId", user.getCustomerId())
                        .append("createAt", new Date())
                        .append("last_updated", new Date()));
                track(COLL_ROLE_MAPPING, permMappingId);
            }
        }
        evictAllCaches();
        return roleId;
    }

    public String seedAccessToken(UserDetail owner, long ttlSeconds) {
        String token = "it-tok-" + UUID.randomUUID().toString().replace("-", "");
        Date now = new Date();
        Document doc = new Document()
                .append("_id", token)
                .append("ttl", ttlSeconds)
                .append("created", now)
                .append("userId", new ObjectId(owner.getUserId()))
                .append("last_updated", now)
                .append("authType", "access_code");
        mongoTemplate.getCollection(COLL_ACCESS_TOKEN).insertOne(doc);
        track(COLL_ACCESS_TOKEN, token);
        return token;
    }

    /**
     * 直插在线引擎节点到 {@code Workers} 集合（字段满足 {@code WorkerServiceImpl.getAvailableAgentCriteria()}）。
     */
    public ObjectId seedOnlineWorker(String agentId, UserDetail owner) {
        return seedWorker(agentId, owner, System.currentTimeMillis(), false);
    }

    /**
     * 直插失联/超时引擎节点到 {@code Workers} 集合。
     */
    public ObjectId seedOfflineWorker(String agentId, UserDetail owner, long pingTimeMillis) {
        return seedWorker(agentId, owner, pingTimeMillis, false);
    }

    private ObjectId seedWorker(String agentId, UserDetail owner, long pingTimeMillis, boolean stopping) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document()
                .append("_id", id)
                .append("process_id", agentId)
                .append("worker_type", "connector")
                .append("ping_time", pingTimeMillis)
                .append("worker_ip", "127.0.0.1")
                .append("hostname", "it-engine-" + shortId())
                .append("stopping", stopping)
                .append("isDeleted", false)
                .append("deleted", false)
                .append("running_thread", 0)
                .append("total_thread", 10)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_WORKERS).insertOne(doc);
        track(COLL_WORKERS, id);
        return id;
    }

    /**
     * 直插集群节点状态文档到 {@code ClusterState} 集合。
     */
    public ObjectId seedClusterState(String uuid, String processId, String status, Date ttl,
                                     String engineStatus, String apiServerStatus, String managementStatus) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document()
                .append("_id", id)
                .append("status", status)
                .append("ttl", ttl)
                .append("systemInfo", new Document()
                        .append("uuid", uuid)
                        .append("process_id", processId)
                        .append("hostname", "it-host-" + shortId())
                        .append("ip", "127.0.0.1")
                        .append("time", now.getTime()))
                .append("engine", new Document("status", engineStatus).append("process_id", processId))
                .append("apiServer", new Document("status", apiServerStatus).append("serverId", "api-" + shortId()))
                .append("management", new Document("status", managementStatus))
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_CLUSTER_STATE).insertOne(doc);
        track(COLL_CLUSTER_STATE, id);
        return id;
    }

    /**
     * 直插数据源文档到 {@code Connections} 集合。
     */
    public ObjectId seedConnection(
            String name, String databaseType, String pdkHash, Map<String, Object> config, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document()
                .append("_id", id)
                .append("name", name)
                .append("status", "ready")
                .append("connection_type", "source_target")
                .append("database_type", databaseType)
                .append("pdkType", "pdk")
                .append("pdkHash", pdkHash)
                .append("config", config != null ? new Document(config) : new Document())
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_CONNECTIONS).insertOne(doc);
        track(COLL_CONNECTIONS, id);
        return id;
    }

    /**
     * 直插外存配置到 {@code ExternalStorage} 集合。
     */
    public ObjectId seedExternalStorage(
            String name, String type, String uri, boolean defaultStorage, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document()
                .append("_id", id)
                .append("name", name)
                .append("type", type)
                .append("uri", uri)
                .append("defaultStorage", defaultStorage)
                .append("status", "ready")
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_EXTERNAL_STORAGE).insertOne(doc);
        track(COLL_EXTERNAL_STORAGE, id);
        return id;
    }

    /**
     * 直插任务文档到 {@code Task} 集合并返回 {@code _id}。
     */
    public ObjectId seedTask(Document taskDoc) {
        ObjectId id = taskDoc.getObjectId("_id");
        if (id == null) {
            id = new ObjectId();
            taskDoc.put("_id", id);
        }
        Date now = new Date();
        taskDoc.putIfAbsent("createTime", now);
        taskDoc.putIfAbsent("last_updated", now);
        taskDoc.putIfAbsent("is_deleted", false);
        mongoTemplate.getCollection(COLL_TASK).insertOne(taskDoc);
        track(COLL_TASK, id);
        return id;
    }

    /**
     * 一键播种自带合法 2 节点（{@code database -> database}）DAG 的数据复制（{@code migrate}）任务。
     */
    public ObjectId seedMigrateTask(
            String name, String status, ObjectId sourceConnId, ObjectId targetConnId, List<String> tables, UserDetail owner) {
        String srcNodeId = "src-" + shortId();
        String tgtNodeId = "tgt-" + shortId();
        List<String> tableList = (tables == null || tables.isEmpty()) ? List.of("orders") : tables;
        Document srcNode = new Document("id", srcNodeId)
                .append("type", "database")
                .append("name", "source-db")
                .append("connectionId", sourceConnId.toHexString())
                .append("databaseType", "Mysql")
                .append("migrateTableSelectType", "custom")
                .append("tableNames", tableList);
        Document tgtNode = new Document("id", tgtNodeId)
                .append("type", "database")
                .append("name", "target-db")
                .append("connectionId", targetConnId.toHexString())
                .append("databaseType", "Mysql");
        Document edge = new Document("source", srcNodeId).append("target", tgtNodeId);
        Document dag = new Document("nodes", List.of(srcNode, tgtNode)).append("edges", List.of(edge));

        return seedTask(new Document()
                .append("name", name)
                .append("syncType", "migrate")
                .append("type", "initial_sync+cdc")
                .append("status", status)
                .append("transformed", true)
                .append("dag", dag)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername()));
    }

    /**
     * 一键播种自带合法 2 节点（{@code table -> table}）DAG 的数据开发（{@code sync}）任务。
     */
    public ObjectId seedSyncTask(
            String name,
            String status,
            ObjectId sourceConnId,
            String sourceTable,
            ObjectId targetConnId,
            String targetTable,
            UserDetail owner) {
        String srcNodeId = "src-" + shortId();
        String tgtNodeId = "tgt-" + shortId();
        Document srcNode = new Document("id", srcNodeId)
                .append("type", "table")
                .append("name", sourceTable)
                .append("connectionId", sourceConnId.toHexString())
                .append("databaseType", "Mysql")
                .append("tableName", sourceTable);
        Document tgtNode = new Document("id", tgtNodeId)
                .append("type", "table")
                .append("name", targetTable)
                .append("connectionId", targetConnId.toHexString())
                .append("databaseType", "Mysql")
                .append("tableName", targetTable);
        Document edge = new Document("source", srcNodeId).append("target", tgtNodeId);
        Document dag = new Document("nodes", List.of(srcNode, tgtNode)).append("edges", List.of(edge));

        return seedTask(new Document()
                .append("name", name)
                .append("syncType", "sync")
                .append("type", "initial_sync+cdc")
                .append("status", status)
                .append("transformed", true)
                .append("dag", dag)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername()));
    }

    /**
     * 直插 PDK 连接器定义到 {@code DatabaseTypes} 集合。
     */
    public ObjectId seedDatabaseType(String pdkId, String pdkHash, String databaseType, String expression) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("pdkId", pdkId)
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("type", databaseType)
                .append("name", databaseType)
                .append("group", "tapdata")
                .append("version", "1.0-SNAPSHOT")
                .append("expression", expression != null ? expression : "{}")
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_DATABASE_TYPES).insertOne(doc);
        track(COLL_DATABASE_TYPES, id);
        return id;
    }

    /**
     * 直插表模型元数据到 {@code MetadataInstances} 集合。
     */
    public ObjectId seedMetadataTable(
            ObjectId connId, String tableName, String pkField, List<String> extraFields, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        List<Document> fields = new ArrayList<>();
        int pos = 1;
        fields.add(new Document("field_name", pkField)
                .append("original_field_name", pkField)
                .append("data_type", "bigint")
                .append("primary_key_position", 1)
                .append("primaryKey", true)
                .append("columnPosition", pos++));
        if (extraFields != null) {
            for (String f : extraFields) {
                fields.add(new Document("field_name", f)
                        .append("original_field_name", f)
                        .append("data_type", "varchar(128)")
                        .append("primary_key_position", 0)
                        .append("primaryKey", false)
                        .append("columnPosition", pos++));
            }
        }
        Document doc = new Document("_id", id)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("qualified_name", "T_" + connId.toHexString() + "_" + tableName)
                .append("source", new Document("_id", connId.toHexString()))
                .append("fields", fields)
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_METADATA_INSTANCES).insertOne(doc);
        track(COLL_METADATA_INSTANCES, id);
        return id;
    }

    /**
     * 直插数据校验任务到 {@code Inspect} 集合。
     */
    public ObjectId seedInspect(String name, String flowId, String mode, String inspectMethod, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("flowId", flowId)
                .append("mode", mode)
                .append("inspectMethod", inspectMethod)
                .append("status", "edit")
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_INSPECT).insertOne(doc);
        track(COLL_INSPECT, id);
        return id;
    }

    /**
     * 直插用户组（支持嵌套 {@code parentId}）到 {@code UserGroup} 集合。
     */
    public ObjectId seedUserGroup(String name, ObjectId parentGroupId, List<String> memberUserIds, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("parentId", parentGroupId != null ? parentGroupId.toHexString() : null)
                .append("memberIds", memberUserIds != null ? memberUserIds : Collections.emptyList())
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_USER_GROUP).insertOne(doc);
        track(COLL_USER_GROUP, id);
        return id;
    }

    /**
     * 直插告警规则到 {@code Settings_Alarm_Rule} 集合。
     */
    public ObjectId seedAlarmRule(String key, int ms, int times, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("key", key)
                .append("ms", ms)
                .append("times", times)
                .append("point", 1)
                .append("equalsFlag", 1)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_ALARM_RULE).insertOne(doc);
        track(COLL_ALARM_RULE, id);
        return id;
    }

    /**
     * 直插告警事件到 {@code AlarmInfo} 集合。
     */
    public ObjectId seedAlarmInfo(ObjectId taskId, String taskName, String status, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("taskId", taskId.toHexString())
                .append("name", taskName)
                .append("status", status)
                .append("level", "ERROR")
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(COLL_ALARM_INFO).insertOne(doc);
        track(COLL_ALARM_INFO, id);
        return id;
    }

    /**
     * 原子回拨 MongoDB 文档的 {@link Date} 字段时间（用于 50ms 确定性测试 25s/30s/60s/1h 超时补救与清理定时任务）。
     */
    public void backdateField(String collection, Object id, String field, java.time.Duration age) {
        Date past = new Date(System.currentTimeMillis() - age.toMillis());
        mongoTemplate.getCollection(collection)
                .updateOne(new Document("_id", id), new Document("$set", new Document(field, past)));
    }

    /**
     * 原子回拨 MongoDB 文档的毫秒级 {@code long} 时间戳字段（如 {@code ping_time} / {@code pingTime}）。
     */
    public void backdateEpochMillis(String collection, Object id, String field, java.time.Duration age) {
        long pastMs = System.currentTimeMillis() - age.toMillis();
        mongoTemplate.getCollection(collection)
                .updateOne(new Document("_id", id), new Document("$set", new Document(field, pastMs)));
    }

    /**
     * 清除指定 {@code @SchedulerLock} 在 {@code DrsScheduleLock} 集合中的锁记录，
     * 确保测试显式调用 {@code @Scheduled} 方法时不被后台刚持有的 {@code lockAtLeastFor} 静默跳过。
     */
    public void clearScheduleLock(String lockName) {
        mongoTemplate.getCollection(COLL_SCHEDULE_LOCK).deleteMany(new Document("_id", lockName));
    }

    /**
     * 旁路查询 {@code MessageQueue} 集合中发往指定 {@code receiver} 的待转发消息（支撑多 TM HA 跨实例转发验证）。
     */
    public List<Document> findMessageQueueDocs(String receiver) {
        List<Document> docs = new ArrayList<>();
        mongoTemplate.getCollection(COLL_MESSAGE_QUEUE)
                .find(new Document("receiver", receiver))
                .into(docs);
        return docs;
    }

    public Document findDocById(String collection, Object id) {
        return mongoTemplate.getCollection(collection).find(new Document("_id", id)).first();
    }

    public Document findClusterStateDoc(ObjectId id) {
        return findDocById(COLL_CLUSTER_STATE, id);
    }

    public Document findClusterStateByUuid(String uuid) {
        return mongoTemplate.getCollection(COLL_CLUSTER_STATE)
                .find(new Document("systemInfo.uuid", uuid))
                .first();
    }

    public Document findWorkerDoc(ObjectId id) {
        return findDocById(COLL_WORKERS, id);
    }

    /**
     * 旁路直查 MongoDB {@code Task} 集合（不经被测接口读回）。
     */
    public Document findTaskDoc(ObjectId taskId) {
        return findDocById(COLL_TASK, taskId);
    }

    /**
     * 旁路按任务名统计 {@code Task} 集合文档数。
     */
    public long countTasksByName(String name) {
        return mongoTemplate.getCollection(COLL_TASK)
                .countDocuments(new Document("name", name).append("is_deleted", new Document("$ne", true)));
    }

    public String uniqueName(String prefix) {
        String p = "it-" + prefix + "-";
        taskNamePrefixes.add(p);
        return p + shortId();
    }

    public void track(String collection, Object id) {
        tracked.add(new TrackedRecord(collection, id));
    }

    public void reset() {
        for (int i = tracked.size() - 1; i >= 0; i--) {
            TrackedRecord rec = tracked.get(i);
            mongoTemplate.getCollection(rec.collection()).deleteOne(new Document("_id", rec.id()));
        }
        tracked.clear();
        for (String prefix : taskNamePrefixes) {
            mongoTemplate.getCollection(COLL_TASK)
                    .deleteMany(new Document("name", new Document("$regex", "^" + prefix)));
        }
        taskNamePrefixes.clear();
        for (String customerId : seededCustomerIds) {
            Document tenantFilter = new Document("customId", customerId);
            for (String coll : TENANT_SCOPED_COLLECTIONS) {
                mongoTemplate.getCollection(coll).deleteMany(tenantFilter);
            }
        }
        seededCustomerIds.clear();
        for (SettingSnapshot snap : settingSnapshots.values()) {
            Document keyFilter = new Document("category", snap.category()).append("key", snap.key());
            mongoTemplate.getCollection(COLL_SETTINGS).deleteMany(keyFilter);
            if (snap.previousDoc() != null) {
                mongoTemplate.getCollection(COLL_SETTINGS).insertOne(snap.previousDoc());
            }
        }
        settingSnapshots.clear();
        if (dataPermissionCloudCaptured) {
            DataPermissionService dp = DataPermissionService.getInstance();
            if (dp != null) {
                dp.isCloud = previousDataPermissionCloud;
            }
            dataPermissionCloudCaptured = false;
            previousDataPermissionCloud = null;
        }
        evictAllCaches();
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
