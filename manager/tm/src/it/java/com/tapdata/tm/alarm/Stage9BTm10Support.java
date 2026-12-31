package com.tapdata.tm.alarm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.commons.base.DataPermissionAction;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionDataTypeEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public final class Stage9BTm10Support {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    public static final String COLL_MESSAGE = "Message";
    public static final String COLL_NOTIFICATION_DELIVERY = "NotificationDelivery";
    public static final String COLL_BLACKLIST = "Blacklist";
    public static final String COLL_EVENTS = "Events";
    public static final String COLL_USER_LOG = "UserLogs";

    private Stage9BTm10Support() {
    }

    public static String shortTag() {
        return new ObjectId().toHexString().substring(16);
    }

    public static JsonNode parseJson(String body) {
        try {
            return MAPPER.readTree(body);
        } catch (Exception e) {
            throw new IllegalStateException("JSON 解析失败: " + body, e);
        }
    }

    public static String toJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("JSON 序列化失败", e);
        }
    }

    public static JsonNode assertHttpOk(HttpResponse<String> response, String label) {
        assertEquals(200, response.statusCode(), label + " HTTP 状态码异常: " + response.body());
        JsonNode root = parseJson(response.body());
        assertEquals("ok", root.path("code").asText(), label + " 业务码异常: " + response.body());
        return root.path("data");
    }

    public static JsonNode assertMvcOk(String body, String label) {
        JsonNode root = parseJson(body);
        assertEquals("ok", root.path("code").asText(), label + " 业务码异常: " + body);
        return root.path("data");
    }

    public static String extractCode(String body) {
        assertNotNull(body, "响应体不应为空");
        return parseJson(body).path("code").asText();
    }

    public static AutoCloseable overrideField(Object bean, String fieldName, Object replacement) {
        Object target = AopTestUtils.getUltimateTargetObject(bean);
        Object original = ReflectionTestUtils.getField(target, fieldName);
        ReflectionTestUtils.setField(target, fieldName, replacement);
        return () -> ReflectionTestUtils.setField(target, fieldName, original);
    }

    public static AutoCloseable overridePermissionService(Object bean, PermissionService replacement) {
        return overrideField(bean, "permissionService", replacement);
    }

    public static AutoCloseable overrideDataPermissionHelper(
            Set<DataPermissionActionEnums> allowedTaskActions,
            Set<DataPermissionActionEnums> allowedInspectActions) {
        IDataPermissionHelper original = (IDataPermissionHelper) ReflectionTestUtils.getField(
                DataPermissionHelper.class, "iDataPermissionHelper");
        IDataPermissionHelper delegate = new IDataPermissionHelper() {
            @Override
            public Set<String> mergeActions(Set<String> actions, Set<String> roleIds,
                                            List<DataPermissionAction> permissionItems) {
                return original.mergeActions(actions, roleIds, permissionItems);
            }

            @Override
            public boolean setFilterConditions(boolean need2SetFilter, Query query, UserDetail userDetail) {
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
                Set<DataPermissionActionEnums> allowed = dataTypeEnums == DataPermissionDataTypeEnums.INSPECT
                        ? allowedInspectActions : allowedTaskActions;
                return allowed.contains(actionEnums) ? supplier.get() : noAuthSupplier.get();
            }

            @Override
            public <T, D extends BaseDto> T checkOfQuery(UserDetail userDetail,
                                                         DataPermissionDataTypeEnums dataTypeEnums,
                                                         DataPermissionActionEnums actionEnums,
                                                         Supplier<D> querySupplier,
                                                         Function<D, DataPermissionMenuEnums> menuEnumsFun,
                                                         Supplier<T> supplier,
                                                         Supplier<T> unAuthSupplier) {
                D dto = querySupplier.get();
                if (dto == null) {
                    return unAuthSupplier.get();
                }
                Set<DataPermissionActionEnums> allowed = dataTypeEnums == DataPermissionDataTypeEnums.INSPECT
                        ? allowedInspectActions : allowedTaskActions;
                return allowed.contains(actionEnums) ? supplier.get() : unAuthSupplier.get();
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

    public static AutoCloseable overrideDataPermissionByTaskId(
            Map<String, Set<DataPermissionActionEnums>> taskActionsById,
            Set<DataPermissionActionEnums> defaultInspectActions) {
        IDataPermissionHelper original = (IDataPermissionHelper) ReflectionTestUtils.getField(
                DataPermissionHelper.class, "iDataPermissionHelper");
        IDataPermissionHelper delegate = new IDataPermissionHelper() {
            @Override
            public Set<String> mergeActions(Set<String> actions, Set<String> roleIds,
                                            List<DataPermissionAction> permissionItems) {
                return original.mergeActions(actions, roleIds, permissionItems);
            }

            @Override
            public boolean setFilterConditions(boolean need2SetFilter, Query query, UserDetail userDetail) {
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
                Set<DataPermissionActionEnums> allowed = dataTypeEnums == DataPermissionDataTypeEnums.INSPECT
                        ? defaultInspectActions
                        : taskActionsById.getOrDefault(id, Set.of());
                return allowed.contains(actionEnums) ? supplier.get() : noAuthSupplier.get();
            }

            @Override
            public <T, D extends BaseDto> T checkOfQuery(UserDetail userDetail,
                                                         DataPermissionDataTypeEnums dataTypeEnums,
                                                         DataPermissionActionEnums actionEnums,
                                                         Supplier<D> querySupplier,
                                                         Function<D, DataPermissionMenuEnums> menuEnumsFun,
                                                         Supplier<T> supplier,
                                                         Supplier<T> unAuthSupplier) {
                D dto = querySupplier.get();
                if (dto == null || dto.getId() == null) {
                    return unAuthSupplier.get();
                }
                Set<DataPermissionActionEnums> allowed = dataTypeEnums == DataPermissionDataTypeEnums.INSPECT
                        ? defaultInspectActions
                        : taskActionsById.getOrDefault(dto.getId().toHexString(), Set.of());
                return allowed.contains(actionEnums) ? supplier.get() : unAuthSupplier.get();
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

    public static List<Document> snapshotCollection(MongoTemplate mongoTemplate, String collection) {
        List<Document> docs = new ArrayList<>();
        mongoTemplate.getCollection(collection).find().into(docs);
        return docs;
    }

    public static void deleteByIds(MongoTemplate mongoTemplate, String collection, Collection<?> ids) {
        if (ids == null || ids.isEmpty()) {
            return;
        }
        mongoTemplate.getCollection(collection).deleteMany(new Document("_id", new Document("$in", new ArrayList<>(ids))));
    }

    public static void restoreCollection(MongoTemplate mongoTemplate, String collection, List<Document> snapshot) {
        mongoTemplate.getCollection(collection).deleteMany(new Document());
        if (!snapshot.isEmpty()) {
            mongoTemplate.getCollection(collection).insertMany(snapshot);
        }
    }

    public static ObjectId seedRawTask(TmTestData seed, String name, String status, String syncType, UserDetail owner,
                                       Document extra) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("status", status)
                .append("syncType", syncType)
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createBy", owner.getUserId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        if (extra != null) {
            doc.putAll(extra);
        }
        seed.seedRawBson(TmTestData.COLL_TASK, doc);
        return id;
    }

    public static ObjectId seedRawInspect(TmTestData seed, String name, UserDetail owner, Document extra) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createBy", owner.getUserId())
                .append("createTime", now)
                .append("last_updated", now);
        if (extra != null) {
            doc.putAll(extra);
        }
        seed.seedRawBson(TmTestData.COLL_INSPECT, doc);
        return id;
    }

    public static ObjectId seedRawMessage(TmTestData seed, String msg, UserDetail owner, Document extra) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("msg", msg)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createBy", owner.getUserId())
                .append("customerId", owner.getCustomerId())
                .append("read", false)
                .append("isDeleted", false)
                .append("createTime", now)
                .append("last_updated", now);
        if (extra != null) {
            doc.putAll(extra);
        }
        seed.seedRawBson(COLL_MESSAGE, doc);
        return id;
    }

    public static ObjectId seedRawDelivery(TmTestData seed, String alarmEventId, String messageId,
                                           String batchId, String channel, String recipientAddress,
                                           String status, Date sentAt, Document extra) {
        ObjectId id = new ObjectId();
        Date now = sentAt != null ? sentAt : new Date();
        Document doc = new Document("_id", id)
                .append("alarmEventId", alarmEventId)
                .append("messageId", messageId)
                .append("batchId", batchId)
                .append("channel", channel)
                .append("recipientAddress", recipientAddress)
                .append("status", status)
                .append("createTime", now)
                .append("last_updated", now);
        if (sentAt != null) {
            doc.append("sentAt", sentAt);
        }
        if (extra != null) {
            doc.putAll(extra);
        }
        seed.seedRawBson(COLL_NOTIFICATION_DELIVERY, doc);
        return id;
    }

    public static ObjectId seedRawAlarmInfo(TmTestData seed, String status, String level, String metric,
                                            Date firstOccurrenceTime, Date lastOccurrenceTime, Document extra) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("status", status)
                .append("level", level)
                .append("metric", metric)
                .append("firstOccurrenceTime", firstOccurrenceTime)
                .append("lastOccurrenceTime", lastOccurrenceTime)
                .append("tally", 0);
        if (extra != null) {
            doc.putAll(extra);
        }
        seed.seedRawBson(TmTestData.COLL_ALARM_INFO, doc);
        return id;
    }

    public static ObjectId seedRawBlacklist(TmTestData seed, Document fields) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("createTime", new Date())
                .append("last_updated", new Date());
        doc.putAll(fields);
        seed.seedRawBson(COLL_BLACKLIST, doc);
        return id;
    }

    public static ObjectId seedRawUserGroup(TmTestData seed, String name, String gid, String parentId, String parentGid,
                                            UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        if (gid != null) {
            doc.append("gid", gid);
        }
        if (parentId != null) {
            doc.append("parentId", parentId);
        }
        if (parentGid != null) {
            doc.append("parent_gid", parentGid);
        }
        seed.seedRawBson(TmTestData.COLL_USER_GROUP, doc);
        return id;
    }
}
