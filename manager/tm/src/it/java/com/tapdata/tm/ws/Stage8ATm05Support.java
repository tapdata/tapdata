package com.tapdata.tm.ws;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.entity.utils.InstanceFactory;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class Stage8ATm05Support {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    public static final String COLL_AGENT_GROUP = "AgentGroup";
    public static final String COLL_CLUSTER_OPERATION = "ClusterOperation";
    public static final String COLL_RAW_SERVER_STATE = "RawStateMetrix";
    public static final String COLL_AGENT_PROCESS = "AgentProcess";
    public static final String COLL_REGISTERED_CLIENT = "RegisteredClient";
    public static final String COLL_WORKER_EXPIRE = "WorkerExpire";
    public static final String COLL_SERVER_USAGE = "ServerUsage";
    public static final String COLL_MESSAGE = "Message";
    public static final String COLL_LOGS = "Logs";

    private Stage8ATm05Support() {
    }

    public static String toJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("JSON 序列化失败", e);
        }
    }

    public static JsonNode parseJson(String raw) {
        try {
            return MAPPER.readTree(raw);
        } catch (Exception e) {
            throw new IllegalStateException("JSON 解析失败: " + raw, e);
        }
    }

    public static Map<String, String> browserHeaders(String accessToken) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer " + accessToken);
        headers.put("Accept-Language", "en-US");
        headers.put("User-Agent", "TapData-IT-Browser/1.0");
        return headers;
    }

    public static String encodeQueryParam(String value) {
        return java.net.URLEncoder.encode(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    public static long asLong(Document doc, String field) {
        Object val = doc == null ? null : doc.get(field);
        if (val instanceof Number n) {
            return n.longValue();
        }
        throw new AssertionError("字段 " + field + " 不是数字: " + val);
    }

    public static int asInt(Document doc, String field) {
        Object val = doc == null ? null : doc.get(field);
        if (val instanceof Number n) {
            return n.intValue();
        }
        throw new AssertionError("字段 " + field + " 不是数字: " + val);
    }

    public static PermissionService roleAwarePermissionService(MongoTemplate mongo) {
        PermissionService ps = mock(PermissionService.class);
        when(ps.checkCurrentUserHasPermission(anyString(), anyString())).thenAnswer(inv -> {
            String permission = inv.getArgument(0);
            String userId = inv.getArgument(1);
            if (permission == null || userId == null) {
                return false;
            }
            List<Document> userRoles = new ArrayList<>();
            mongo.getCollection(TmTestData.COLL_ROLE_MAPPING)
                    .find(new Document("principalType", "USER").append("principalId", userId))
                    .into(userRoles);
            if (userRoles.isEmpty()) {
                return false;
            }
            List<Object> roleIds = userRoles.stream().map(d -> d.get("roleId")).toList();
            return mongo.getCollection(TmTestData.COLL_ROLE_MAPPING).countDocuments(
                    new Document("principalType", "PERMISSION")
                            .append("principalId", permission)
                            .append("roleId", new Document("$in", roleIds))) > 0;
        });
        return ps;
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    public static void withPermissionService(Object target, PermissionService replacement, ThrowingRunnable action) {
        Object original = ReflectionTestUtils.getField(target, "permissionService");
        ReflectionTestUtils.setField(target, "permissionService", replacement);
        try {
            action.run();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            ReflectionTestUtils.setField(target, "permissionService", original);
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> void withInstanceOverride(Class<T> type, T replacement, ThrowingRunnable action) {
        try {
            Field field = InstanceFactory.class.getDeclaredField("instanceMap");
            field.setAccessible(true);
            Map<Class<?>, Object> map = (Map<Class<?>, Object>) field.get(null);
            boolean existed = map.containsKey(type);
            Object old = map.put(type, replacement);
            try {
                action.run();
            } finally {
                if (existed) {
                    map.put(type, old);
                } else {
                    map.remove(type);
                }
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> void withInstanceTypeOverride(Class<T> type, String name, T replacement, ThrowingRunnable action) {
        try {
            Field field = InstanceFactory.class.getDeclaredField("instanceTypeMap");
            field.setAccessible(true);
            Map<String, Object> map = (Map<String, Object>) field.get(null);
            String key = type.getName() + "#" + name;
            boolean existed = map.containsKey(key);
            Object old = map.put(key, replacement);
            try {
                action.run();
            } finally {
                if (existed) {
                    map.put(key, old);
                } else {
                    map.remove(key);
                }
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> void withBeanOverride(Class<T> type, T replacement, ThrowingRunnable action) {
        try {
            Field field = InstanceFactory.class.getDeclaredField("beanMap");
            field.setAccessible(true);
            Map<Class<?>, Object> map = (Map<Class<?>, Object>) field.get(null);
            Class<?> wrapperClass = Class.forName("io.tapdata.entity.utils.InstanceFactory$BeanWrapper");
            Constructor<?> ctor = wrapperClass.getDeclaredConstructor(Object.class, boolean.class);
            ctor.setAccessible(true);
            Object wrapper = ctor.newInstance(replacement, true);

            boolean existed = map.containsKey(type);
            Object old = map.put(type, wrapper);
            try {
                action.run();
            } finally {
                if (existed) {
                    map.put(type, old);
                } else {
                    map.remove(type);
                }
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static ObjectId seedAgentGroup(TmTestData seed, MongoTemplate mongo, String name,
                                          List<String> agentIds, boolean isDelete, String userId, String customId) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("groupId", id.toHexString())
                .append("name", name)
                .append("agentIds", agentIds == null ? new ArrayList<>() : new ArrayList<>(agentIds))
                .append("is_delete", isDelete)
                .append("user_id", userId)
                .append("customId", customId)
                .append("createTime", now)
                .append("last_updated", now);
        mongo.getCollection(COLL_AGENT_GROUP).insertOne(doc);
        seed.track(COLL_AGENT_GROUP, id);
        return id;
    }

    public static ObjectId seedClusterOperation(TmTestData seed, MongoTemplate mongo, String uuid,
                                                String processId, String type, String server,
                                                String operation, int status, long ttlMillis) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("uuid", uuid)
                .append("process_id", processId)
                .append("type", type)
                .append("server", server)
                .append("operation", operation)
                .append("status", status)
                .append("ttl", ttlMillis)
                .append("operationTime", now)
                .append("createTime", now)
                .append("last_updated", now);
        mongo.getCollection(COLL_CLUSTER_OPERATION).insertOne(doc);
        seed.track(COLL_CLUSTER_OPERATION, id);
        return id;
    }

    public static ObjectId seedRawServerState(TmTestData seed, MongoTemplate mongo, String serviceId,
                                              String dataSource, String ip, Integer port,
                                              String state, Date timestamp, boolean deleted) {
        ObjectId id = new ObjectId();
        Document reportedData = new Document("name", "olp-" + serviceId)
                .append("state", state)
                .append("pid", 12345L)
                .append("createTime", timestamp.getTime())
                .append("cpuPercent", 12.5)
                .append("memoryPercent", 24.0)
                .append("msg", "state=" + state);
        Document doc = new Document("_id", id)
                .append("serviceId", serviceId)
                .append("dataSource", dataSource)
                .append("serviceIP", ip)
                .append("servicePort", port)
                .append("timestamp", timestamp)
                .append("reportedData", reportedData)
                .append("delete", deleted);
        mongo.getCollection(COLL_RAW_SERVER_STATE).insertOne(doc);
        seed.track(COLL_RAW_SERVER_STATE, id);
        return id;
    }

    public static ObjectId seedWorkerExpire(TmTestData seed, MongoTemplate mongo, String userId,
                                            String shareUser, String shareTmUserId, Date expireTime) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("userId", userId)
                .append("shareUser", shareUser)
                .append("shareTmUserId", shareTmUserId)
                .append("shareTcmUserId", "tcm-" + shareTmUserId)
                .append("expireTime", expireTime)
                .append("is_deleted", false)
                .append("createTime", now)
                .append("last_updated", now);
        mongo.getCollection(COLL_WORKER_EXPIRE).insertOne(doc);
        seed.track(COLL_WORKER_EXPIRE, id);
        return id;
    }

    public static ObjectId seedRegisteredClient(TmTestData seed, MongoTemplate mongo, String clientId, String clientName) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("clientId", clientId)
                .append("clientName", clientName);
        mongo.getCollection(COLL_REGISTERED_CLIENT).insertOne(doc);
        seed.track(COLL_REGISTERED_CLIENT, id);
        return id;
    }

    public static List<Document> findAllByFilter(MongoTemplate mongo, String collection, Document filter) {
        List<Document> docs = new ArrayList<>();
        mongo.getCollection(collection).find(filter).into(docs);
        return docs;
    }

    public static void cleanupAgentProcessByAgentId(MongoTemplate mongo, String agentId) {
        mongo.getCollection(COLL_AGENT_PROCESS).deleteMany(new Document("agentId", agentId));
    }

    public static void cleanupMessageQueueBySenderOrReceiver(MongoTemplate mongo, String id) {
        mongo.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                .deleteMany(new Document("$or", List.of(
                        new Document("sender", id),
                        new Document("receiver", id)
                )));
    }
}
