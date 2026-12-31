package com.tapdata.tm.externalStorage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.externalStorage.controller.ExternalStorageController;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.handler.WebSocketHandler;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public final class Stage8BTm09Support {

    public static final ObjectMapper MAPPER = new ObjectMapper();
    public static final String COLL_SHARE_CDC_MAPPING = "ShareCdcTableMapping";
    public static final String COLL_SHARE_CDC_METRICS = "ShareCdcTableMetrics";
    public static final String COLL_CACHE_KEY_REVISIONS = "CacheKeyRevisions";

    private Stage8BTm09Support() {
    }

    public static String shortTag() {
        return new ObjectId().toHexString().substring(16);
    }

    public static JsonNode parseJson(String body) {
        try {
            return MAPPER.readTree(body);
        } catch (Exception e) {
            throw new IllegalStateException("解析 JSON 失败: " + body, e);
        }
    }

    public static String toJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("序列化 JSON 失败", e);
        }
    }

    public static String encodeQuery(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    public static JsonNode assertHttpOk(HttpResponse<String> response, String label) {
        assertEquals(200, response.statusCode(), label + " HTTP 状态码异常: " + response.body());
        JsonNode root = parseJson(response.body());
        assertEquals("ok", root.path("code").asText(), label + " 业务码异常: " + response.body());
        return root.path("data");
    }

    public static String extractErrorCode(HttpResponse<String> response) {
        assertNotNull(response.body(), "响应体不应为空");
        return parseJson(response.body()).path("code").asText();
    }

    public static List<Document> snapshotCollection(MongoTemplate mongoTemplate, String collection) {
        List<Document> docs = new ArrayList<>();
        mongoTemplate.getCollection(collection).find().into(docs);
        return docs;
    }

    public static void restoreCollection(MongoTemplate mongoTemplate, String collection, List<Document> snapshot) {
        mongoTemplate.getCollection(collection).deleteMany(new Document());
        if (!snapshot.isEmpty()) {
            mongoTemplate.getCollection(collection).insertMany(snapshot);
        }
    }

    public static AutoCloseable overrideControllerPermissionService(
            ExternalStorageController controller,
            PermissionService replacement) {
        Object target = AopTestUtils.getUltimateTargetObject(controller);
        Object original = ReflectionTestUtils.getField(target, "permissionService");
        ReflectionTestUtils.setField(target, "permissionService", replacement);
        return () -> ReflectionTestUtils.setField(target, "permissionService", original);
    }

    public static AutoCloseable overrideDataPermissionHelper(
            Set<DataPermissionActionEnums> allowedActions,
            AtomicInteger checkOfQueryCalls) {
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
            public <E extends com.tapdata.tm.base.entity.BaseEntity, D extends BaseDto> void convert(E entity, D dto) {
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
                return allowedActions.contains(actionEnums) ? supplier.get() : noAuthSupplier.get();
            }

            @Override
            public <T, D extends BaseDto> T checkOfQuery(UserDetail userDetail,
                                                         DataPermissionDataTypeEnums dataTypeEnums,
                                                         DataPermissionActionEnums actionEnums,
                                                         Supplier<D> querySupplier,
                                                         Function<D, DataPermissionMenuEnums> menuEnumsFun,
                                                         Supplier<T> supplier,
                                                         Supplier<T> unAuthSupplier) {
                if (checkOfQueryCalls != null) {
                    checkOfQueryCalls.incrementAndGet();
                }
                return allowedActions.contains(actionEnums) ? supplier.get() : unAuthSupplier.get();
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

    @SuppressWarnings("unchecked")
    public static AutoCloseable overrideWsHandler(String type, WebSocketHandler stub) {
        Map<String, WebSocketHandler> map = (Map<String, WebSocketHandler>) ReflectionTestUtils.getField(
                WebSocketManager.class, "webSocketHandlerMap");
        WebSocketHandler previous = map.get(type);
        map.put(type, stub);
        return () -> {
            if (previous == null) {
                map.remove(type);
            } else {
                map.put(type, previous);
            }
        };
    }

    public static ObjectId seedRawExternalStorage(TmTestData seed, Document doc) {
        ObjectId id = doc.getObjectId("_id");
        if (id == null) {
            id = new ObjectId();
            doc.put("_id", id);
        }
        seed.seedRawBson(TmTestData.COLL_EXTERNAL_STORAGE, doc);
        return id;
    }

    public static ObjectId seedMongoDatabaseType(TmTestData seed, String pdkHash) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("type", "MongoDB")
                .append("name", "MongoDB")
                .append("pdkId", "mongodb")
                .append("pdkType", "pdk")
                .append("pdkHash", pdkHash)
                .append("tag", "All")
                .append("authentication", "All")
                .append("scope", "public")
                .append("latest", true)
                .append("group", "database")
                .append("version", "1.0.0")
                .append("is_deleted", false)
                .append("createTime", new Date())
                .append("last_updated", new Date());
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, doc);
        return id;
    }

    public static ObjectId seedAvailableAgent(TmTestData seed, String processId, UserDetail user) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("worker_type", "connector")
                .append("process_id", processId)
                .append("ping_time", System.currentTimeMillis())
                .append("isDeleted", false)
                .append("stopping", false)
                .append("user_id", user.getUserId())
                .append("customId", user.getCustomerId())
                .append("createUser", user.getUsername())
                .append("hostname", "it-agent-" + processId)
                .append("agentTags", List.of());
        seed.seedRawBson(TmTestData.COLL_WORKERS, doc);
        return id;
    }

    public static void cleanupMessageQueueByReceiver(MongoTemplate mongoTemplate, String receiver) {
        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("receiver", receiver));
    }

    public static Document findExternalStorageDoc(MongoTemplate mongoTemplate, String idHex) {
        return mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .find(new Document("_id", new ObjectId(idHex)))
                .first();
    }
}
