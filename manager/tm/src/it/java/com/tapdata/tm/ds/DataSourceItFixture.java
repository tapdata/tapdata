package com.tapdata.tm.ds;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

final class DataSourceItFixture {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String COLL_METADATA_DEFINITION = "MetadataDefinition";
    static final String COLL_AGENT_GROUP = "AgentGroup";
    static final String COLL_JOBS = "Jobs";
    static final String COLL_DATA_FLOWS = "DataFlows";
    static final String COLL_MODULES = "Modules";
    static final String COLL_LIVE_DATA_PLATFORM = "LiveDataPlatform";

    private DataSourceItFixture() {
    }

    static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    static String urlEncode(String raw) {
        return URLEncoder.encode(raw, StandardCharsets.UTF_8);
    }

    static JsonNode parseJson(String body) {
        try {
            return MAPPER.readTree(body);
        } catch (Exception e) {
            throw new IllegalStateException("响应非合法 JSON: " + body, e);
        }
    }

    static String toJson(Object obj) {
        try {
            return MAPPER.writeValueAsString(obj);
        } catch (Exception e) {
            throw new IllegalStateException("序列化 JSON 失败", e);
        }
    }

    static String seedBrowserToken(TmTestData seed, UserDetail owner) {
        String token = "it-browser-" + UUID.randomUUID().toString().replace("-", "");
        Date now = new Date();
        Document doc = new Document("_id", token)
                .append("ttl", 3600L)
                .append("created", now)
                .append("userId", new ObjectId(owner.getUserId()))
                .append("last_updated", now)
                .append("authType", AuthType.USERNAME_LOGIN.getValue());
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, doc);
        return token;
    }

    static Map<String, String> browserHeaders(String browserToken) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer " + browserToken);
        headers.put("Accept-Language", "en-US");
        headers.put("User-Agent", "Mozilla/5.0 TapData-IT-Browser");
        return headers;
    }

    static Map<String, String> zhBrowserHeaders(String browserToken) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer " + browserToken);
        headers.put("Accept-Language", "zh-CN");
        headers.put("Cookie", "lang=zh_CN");
        headers.put("User-Agent", "Mozilla/5.0 TapData-IT-Browser");
        return headers;
    }

    static Map<String, String> agentHeaders(String accessCodeToken) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer " + accessCodeToken);
        headers.put("Accept-Language", "en-US");
        headers.put("User-Agent", "FlowEngine/1.0");
        return headers;
    }

    static UserDetail copyWithAuthType(UserDetail source, String authType) {
        UserDetail copy = new UserDetail(
                source.getUserId(),
                source.getCustomerId(),
                source.getUsername(),
                source.getPassword(),
                "DAAS",
                source.getAccessCode(),
                source.isEnabled(),
                source.isAccountNonExpired(),
                source.isCredentialsNonExpired(),
                source.isAccountNonLocked(),
                source.getAuthorities().stream()
                        .map(a -> new SimpleGrantedAuthority(a.getAuthority()))
                        .toList()
        );
        copy.setExternalUserId(source.getExternalUserId());
        copy.setEmail(source.getEmail());
        copy.setAuthType(authType);
        return copy;
    }

    static ObjectId seedPdkDefinition(
            TmTestData seed,
            String pdkId,
            String pdkHash,
            String type,
            String realName,
            Map<String, Object> connectionProperties,
            List<Document> capabilities,
            UserDetail owner) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("connection", Map.of("properties", connectionProperties != null ? connectionProperties : defaultMysqlProperties()));
        Date now = new Date();
        Document doc = new Document()
                .append("pdkId", pdkId)
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("type", type)
                .append("name", type)
                .append("realName", realName)
                .append("group", "tapdata")
                .append("version", "1.0-SNAPSHOT")
                .append("pdkAPIVersion", "1.0")
                .append("pdkAPIBuildNumber", 100)
                .append("buildNumber", 100)
                .append("scope", "public")
                .append("authentication", "GA")
                .append("qcType", "GA")
                .append("latest", true)
                .append("is_deleted", false)
                .append("tags", List.of("Database"))
                .append("capabilities", capabilities != null ? capabilities
                        : List.of(new Document("_id", "batch_read_function").append("id", "batch_read_function")))
                .append("expression", "{\"VARCHAR\":{\"to\":\"TapString\"},\"BIGINT\":{\"to\":\"TapNumber\"}}")
                .append("properties", toJson(props))
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        return (ObjectId) seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, doc);
    }

    static Map<String, Object> defaultMysqlProperties() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("host", Map.of("type", "string", "apiServerKey", "database_host"));
        fields.put("port", Map.of("type", "number", "apiServerKey", "database_port"));
        fields.put("database", Map.of("type", "string", "apiServerKey", "database_name"));
        fields.put("user", Map.of("type", "string", "apiServerKey", "database_username"));
        fields.put("password", Map.of("type", "string", "x-component", "Password", "apiServerKey", "database_password"));
        fields.put("sslPass", Map.of("type", "string", "x-component", "Password"));
        fields.put("sslKey", Map.of("type", "string", "x-component", "TextArea"));
        return fields;
    }

    static Map<String, Object> defaultMongoProperties() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("uri", Map.of("type", "string", "apiServerKey", "database_uri"));
        fields.put("sslPass", Map.of("type", "string", "x-component", "Password"));
        fields.put("sslKey", Map.of("type", "string", "x-component", "TextArea"));
        return fields;
    }

    static ObjectId seedAgentGroup(TmTestData seed, String groupId, String name, List<String> agentIds, UserDetail owner) {
        Date now = new Date();
        Document doc = new Document()
                .append("groupId", groupId)
                .append("name", name)
                .append("agentIds", agentIds)
                .append("is_delete", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        return (ObjectId) seed.seedRawBson(COLL_AGENT_GROUP, doc);
    }

    static ObjectId seedDatabaseMeta(
            TmTestData seed,
            ObjectId connId,
            String connName,
            String databaseType,
            String pdkHash,
            String schemaVersion,
            UserDetail owner) {
        ObjectId dbMetaId = new ObjectId();
        Date now = new Date();
        String qualifiedName = "database_" + connId.toHexString();
        Document source = new Document("id", connId)
                .append("_id", connId.toHexString())
                .append("name", connName)
                .append("database_type", databaseType)
                .append("pdkHash", pdkHash);
        if (schemaVersion != null) {
            source.append("schemaVersion", schemaVersion);
        }
        Document doc = new Document("_id", dbMetaId)
                .append("meta_type", "database")
                .append("sourceType", "SOURCE")
                .append("original_name", connName)
                .append("name", connName)
                .append("qualified_name", qualifiedName)
                .append("source", source)
                .append("is_deleted", false)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, doc);
        return dbMetaId;
    }

    static ObjectId seedTableMeta(
            TmTestData seed,
            ObjectId connId,
            ObjectId dbMetaId,
            String tableName,
            String schemaVersion,
            Long lastUpdate,
            boolean deleted,
            UserDetail owner) {
        ObjectId tableId = new ObjectId();
        Date now = new Date();
        Document source = new Document("id", connId)
                .append("_id", connId.toHexString());
        if (schemaVersion != null) {
            source.append("schemaVersion", schemaVersion);
        }
        Document doc = new Document("_id", tableId)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("databaseId", dbMetaId != null ? dbMetaId.toHexString() : null)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("qualified_name", "T_" + connId.toHexString() + "_" + tableName)
                .append("source", source)
                .append("fields", List.of(
                        new Document("field_name", "id")
                                .append("original_field_name", "id")
                                .append("data_type", "bigint")
                                .append("primaryKey", true)
                                .append("primary_key_position", 1)
                                .append("is_deleted", false),
                        new Document("field_name", "title")
                                .append("original_field_name", "title")
                                .append("data_type", "varchar(128)")
                                .append("description", "keep-me-desc")
                                .append("primaryKey", false)
                                .append("is_deleted", false)))
                .append("is_deleted", deleted)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        if (lastUpdate != null) {
            doc.append("lastUpdate", lastUpdate);
        }
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, doc);
        return tableId;
    }

    static void cleanupUserSideEffects(MongoTemplate mongoTemplate, MultiTenantAuthFixture.Identity... identities) {
        for (MultiTenantAuthFixture.Identity identity : identities) {
            if (identity == null) {
                continue;
            }
            Document tenantFilter = new Document("customId", identity.tenantId());
            mongoTemplate.getCollection(COLL_METADATA_DEFINITION).deleteMany(tenantFilter);
            mongoTemplate.getCollection(COLL_AGENT_GROUP).deleteMany(tenantFilter);
            mongoTemplate.getCollection(COLL_JOBS).deleteMany(tenantFilter);
            mongoTemplate.getCollection(COLL_DATA_FLOWS).deleteMany(tenantFilter);
            mongoTemplate.getCollection(COLL_MODULES).deleteMany(tenantFilter);
            mongoTemplate.getCollection(COLL_LIVE_DATA_PLATFORM).deleteMany(tenantFilter);
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).deleteMany(tenantFilter);
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).deleteMany(tenantFilter);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteMany(tenantFilter);
            mongoTemplate.getCollection(TmTestData.COLL_INSPECT).deleteMany(tenantFilter);
        }
    }
}
