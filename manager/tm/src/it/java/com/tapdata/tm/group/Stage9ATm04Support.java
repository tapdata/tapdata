package com.tapdata.tm.group;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.bean.TaskUpAndLoadDto;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.commons.io.IOUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public final class Stage9ATm04Support {

    public static final ObjectMapper MAPPER = new ObjectMapper();
    public static final String COLL_GROUP_INFO = "GroupInfo";
    public static final String COLL_GROUP_INFO_RECORD = "GroupInfoRecord";
    public static final String COLL_CUSTOM_NODE_TEMPS = "CustomNodeTemps";
    public static final String COLL_METADATA_DEFINITION = "MetadataDefinition";
    public static final String COLL_MODULES = "Modules";
    public static final String COLL_USER_LOGS = "UserLogs";
    public static final String COLL_AUDIT_OPERATIONS = "AuditOperations";

    private Stage9ATm04Support() {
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

    public static JsonNode assertHttpOk(HttpResponse<String> response, String label) {
        assertEquals(200, response.statusCode(), label + " HTTP 状态码异常: " + response.body());
        JsonNode root = parseJson(response.body());
        assertEquals("ok", root.path("code").asText(), label + " 业务码异常: " + response.body());
        return root.path("data");
    }

    public static String extractCode(HttpResponse<String> response) {
        assertNotNull(response.body(), "响应体不应为空");
        return parseJson(response.body()).path("code").asText();
    }

    public static List<TaskUpAndLoadDto> parseExportedTaskPackage(String json) {
        return JsonUtil.parseJsonUseJackson(json, new TypeReference<>() {});
    }

    public static byte[] buildTar(Map<String, byte[]> entries) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (TarArchiveOutputStream taos = new TarArchiveOutputStream(baos)) {
            taos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            for (Map.Entry<String, byte[]> entry : entries.entrySet()) {
                byte[] content = entry.getValue();
                TarArchiveEntry tarEntry = new TarArchiveEntry(entry.getKey());
                tarEntry.setSize(content.length);
                taos.putArchiveEntry(tarEntry);
                taos.write(content);
                taos.closeArchiveEntry();
            }
            taos.finish();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("构建 tar 包失败", e);
        }
    }

    public static Map<String, byte[]> readTar(byte[] tarBytes) {
        Map<String, byte[]> result = new LinkedHashMap<>();
        try (TarArchiveInputStream tais = new TarArchiveInputStream(new ByteArrayInputStream(tarBytes))) {
            TarArchiveEntry entry;
            while ((entry = tais.getNextTarEntry()) != null) {
                if (entry.isDirectory()) {
                    continue;
                }
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                IOUtils.copy(tais, out);
                result.put(entry.getName(), out.toByteArray());
            }
            return result;
        } catch (IOException e) {
            throw new IllegalStateException("解压 tar 包失败", e);
        }
    }

    public static MockMultipartFile multipart(String fieldName, String fileName, String contentType, byte[] bytes) {
        return new MockMultipartFile(fieldName, fileName, contentType, bytes);
    }

    public static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    public static AutoCloseable replaceField(Object bean, String fieldName, Object replacement) {
        Object target = AopTestUtils.getUltimateTargetObject(bean);
        Object original = ReflectionTestUtils.getField(target, fieldName);
        ReflectionTestUtils.setField(target, fieldName, replacement);
        return () -> ReflectionTestUtils.setField(target, fieldName, original);
    }

    public static Object invokeDeclared(Object bean, String methodName, Class<?>[] paramTypes, Object... args) {
        Object target = AopTestUtils.getUltimateTargetObject(bean);
        Class<?> cls = target.getClass();
        while (cls != null) {
            try {
                java.lang.reflect.Method method = cls.getDeclaredMethod(methodName, paramTypes);
                method.setAccessible(true);
                return method.invoke(java.lang.reflect.Modifier.isStatic(method.getModifiers()) ? null : target, args);
            } catch (NoSuchMethodException e) {
                cls = cls.getSuperclass();
            } catch (Exception e) {
                throw new IllegalStateException("调用方法失败: " + methodName, e);
            }
        }
        throw new IllegalStateException("未找到方法: " + methodName);
    }

    public static ObjectId seedPdkDefinition(
            TmTestData seed,
            String pdkId,
            String pdkHash,
            String databaseType,
            String pdkApiVersion,
            String qcType,
            List<String> tags,
            Map<String, Object> properties) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("pdkId", pdkId)
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("type", databaseType)
                .append("name", databaseType)
                .append("group", "database")
                .append("version", "1.0.0")
                .append("pdkAPIVersion", pdkApiVersion)
                .append("pdkAPIBuildNumber", parseBuildNumber(pdkApiVersion))
                .append("qcType", qcType != null ? qcType : "GA")
                .append("tags", tags != null ? tags : List.of("All"))
                .append("supplierType", "tapdata")
                .append("latest", true)
                .append("scope", "public")
                .append("expression", "{}")
                .append("is_deleted", false)
                .append("createTime", now)
                .append("last_updated", now);
        if (properties != null) {
            doc.append("properties", new Document(properties));
        }
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, doc);
        return id;
    }

    private static int parseBuildNumber(String version) {
        if (version == null || version.isBlank()) {
            return 0;
        }
        String digits = version.replaceAll("[^0-9]", "");
        return digits.isEmpty() ? 0 : Integer.parseInt(digits);
    }

    public static ObjectId seedDatabaseMetadata(TmTestData seed, ObjectId connId, String connName, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("original_name", connName)
                .append("name", connName)
                .append("meta_type", "database")
                .append("qualified_name", "Database_" + connId.toHexString())
                .append("source", new Document("_id", connId.toHexString())
                        .append("name", connName)
                        .append("database_type", "Mysql")
                        .append("database_host", "127.0.0.1")
                        .append("database_port", 3306)
                        .append("database_username", "dbuser")
                        .append("database_password", "DbMetaSecret#1")
                        .append("database_uri", "mysql://dbuser:DbMetaSecret#1@127.0.0.1:3306/app"))
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, doc);
        return id;
    }

    public static ObjectId seedCustomNode(TmTestData seed, String name, String template, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("desc", "custom-desc-" + name)
                .append("template", template)
                .append("formSchema", new Document("type", "object"))
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        seed.seedRawBson(COLL_CUSTOM_NODE_TEMPS, doc);
        return id;
    }

    public static ObjectId seedTagDefinition(TmTestData seed, String value, List<String> itemTypes, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("value", value)
                .append("item_type", itemTypes)
                .append("parent_id", null)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        seed.seedRawBson(COLL_METADATA_DEFINITION, doc);
        return id;
    }

    public static ObjectId seedGroupDoc(TmTestData seed, String name, List<Document> resourceItems, Document gitInfo, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        List<Document> normalizedItems = new ArrayList<>();
        if (resourceItems != null) {
            for (Document item : resourceItems) {
                Document copy = new Document(item);
                if (!copy.containsKey("_id") && copy.get("id") instanceof String hexId && ObjectId.isValid(hexId)) {
                    copy.remove("id");
                    copy.put("_id", new ObjectId(hexId));
                } else if (copy.get("_id") instanceof String hexId && ObjectId.isValid(hexId)) {
                    copy.put("_id", new ObjectId(hexId));
                }
                normalizedItems.add(copy);
            }
        }
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("description", "desc-" + name)
                .append("resourceItemList", normalizedItems)
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        if (gitInfo != null) {
            doc.append("gitInfo", gitInfo);
        }
        seed.seedRawBson(COLL_GROUP_INFO, doc);
        return id;
    }

    public static ObjectId seedModuleDoc(TmTestData seed, String name, ObjectId connId, String connName, String tableName, String path, String status, UserDetail owner) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document pathDoc = new Document("name", "findPage")
                .append("method", "GET")
                .append("path", path)
                .append("type", "preset")
                .append("result", "Page")
                .append("fields", List.of(new Document("field_name", "id").append("field_alias", "id").append("data_type", "string")))
                .append("params", List.of());
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("description", "api-" + name)
                .append("status", status)
                .append("apiVersion", "v1")
                .append("basePath", path)
                .append("path", path)
                .append("prefix", "api")
                .append("datasource", connId.toHexString())
                .append("connectionName", connName)
                .append("tableName", tableName)
                .append("readPreference", "primary")
                .append("fields", List.of(new Document("field_name", "id").append("field_alias", "id").append("data_type", "string")))
                .append("paths", List.of(pathDoc))
                .append("listtags", List.of())
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername())
                .append("createTime", now)
                .append("last_updated", now);
        seed.seedRawBson(COLL_MODULES, doc);
        return id;
    }

    public static void cleanupAuditByUsers(MongoTemplate mongoTemplate, List<String> userIds) {
        if (userIds == null || userIds.isEmpty()) {
            return;
        }
        Document filter = new Document("$or", List.of(
                new Document("user_id", new Document("$in", userIds)),
                new Document("customId", new Document("$in", userIds))));
        List<String> opIds = new ArrayList<>();
        for (Document doc : mongoTemplate.getCollection(COLL_USER_LOGS).find(filter)) {
            String opId = doc.getString("operationId");
            if (opId != null && !opId.isBlank()) {
                opIds.add(opId);
            }
        }
        if (!opIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_AUDIT_OPERATIONS)
                    .deleteMany(new Document("operationId", new Document("$in", opIds)));
        }
        mongoTemplate.getCollection(COLL_USER_LOGS).deleteMany(filter);
    }

    public static void deleteByUserId(MongoTemplate mongoTemplate, String collection, String userId) {
        mongoTemplate.getCollection(collection).deleteMany(new Document("user_id", userId));
    }

    public static void deleteByIdList(MongoTemplate mongoTemplate, String collection, List<Object> ids) {
        if (ids != null && !ids.isEmpty()) {
            mongoTemplate.getCollection(collection).deleteMany(new Document("_id", new Document("$in", ids)));
        }
    }

    public static Map<String, Object> mysqlPasswordProperties() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("host", Map.of("apiServerKey", "database_host"));
        props.put("port", Map.of("apiServerKey", "database_port"));
        props.put("username", Map.of("apiServerKey", "database_username"));
        props.put("password", Map.of("apiServerKey", "database_password"));
        return Map.of("connection", Map.of("properties", props));
    }
}
