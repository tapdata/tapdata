package com.tapdata.tm.typemappings;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.dag.vo.FieldChangeRule;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.metadatainstance.bean.MultiPleTransformReq;
import com.tapdata.tm.metadatainstance.dto.DataType2TapTypeDto;
import com.tapdata.tm.metadatainstance.dto.DataTypeCheckMultipleReq;
import com.tapdata.tm.typemappings.constant.DataTypeOperator;
import com.tapdata.tm.typemappings.constant.TypeMappingDirection;
import com.tapdata.tm.typemappings.dto.TypeMappingsDto;
import com.tapdata.tm.typemappings.entity.TypeMappingsEntity;
import com.tapdata.tm.typemappings.service.DataTypeSupportService;
import com.tapdata.tm.typemappings.service.TypeMappingsService;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.conversion.TableFieldTypesGenerator;
import io.tapdata.entity.conversion.TargetTypesGenerator;
import io.tapdata.entity.conversion.impl.TableFieldTypesGeneratorImpl;
import io.tapdata.entity.conversion.impl.TargetTypesGeneratorImpl;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.result.TapResult;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.head;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-07.4（tapdata/tapdata-baseit#40，PR 必跑，L1 真 Mongo 载体）：
 * TypeMappings REST 全量 CRUD、双向一致与高精类型保真、MutiDataType 倍率重算、DECIMAL(38,10)/(10,4) 跨异构保真、
 * memoryCache 缓存驱逐缺陷与 DataTypeSupport 真库过滤联动。
 */
@Tag("tm-l1")
@DisplayName("TM-07.4 类型映射 REST、缓存驱逐、倍率重算与定精度保真（L1 真 Mongo，PR 必跑）")
class TypeMappingsAndTransformMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_TYPE_MAPPINGS = "TypeMappings";
    private static final String COLL_DATA_TYPE_SUPPORT = "dataTypeSupport";
    private static Map<String, String> GA19_EXPRESSIONS;

    @Autowired
    private TypeMappingsService typeMappingsService;

    @Autowired
    private DataTypeSupportService dataTypeSupportService;

    @Autowired(required = false)
    @Qualifier("memoryCache")
    private CacheManager memoryCacheManager;

    private String runTag;
    private MultiTenantAuthFixture.Identity admin;
    private String dbType;

    @BeforeAll
    static void loadSpecs() throws Exception {
        try (InputStream is = TypeMappingsAndTransformMongoIT.class.getResourceAsStream("/typemappings/ga19-pdk-specs.json")) {
            assertNotNull(is);
            Map<String, Map<String, Object>> parsed = MAPPER.readValue(is, new TypeReference<>() {});
            GA19_EXPRESSIONS = new LinkedHashMap<>();
            for (Map.Entry<String, Map<String, Object>> e : parsed.entrySet()) {
                GA19_EXPRESSIONS.put(e.getKey(), MAPPER.writeValueAsString(e.getValue()));
            }
        }
    }

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        runTag = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        admin = auth.admin("tm074-" + runTag);
        dbType = "ItMysql074_" + runTag;
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "pdk-074-" + runTag)
                .append("pdkHash", "hash-074-" + runTag)
                .append("pdkType", "pdk")
                .append("type", dbType)
                .append("name", dbType)
                .append("group", "tapdata")
                .append("version", "1.0-SNAPSHOT")
                .append("scope", "public")
                .append("latest", true)
                .append("is_deleted", false)
                .append("expression", GA19_EXPRESSIONS.get("MySQL"))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        clearMemoryCaches();
    }

    @AfterEach
    void cleanupTypeMappingCollectionsAndCache() {
        mongoTemplate.getCollection(COLL_TYPE_MAPPINGS)
                .deleteMany(new Document("databaseType", new Document("$regex", runTag)));
        mongoTemplate.getCollection(COLL_DATA_TYPE_SUPPORT)
                .deleteMany(new Document("sourceDbType", new Document("$regex", runTag)));
        clearMemoryCaches();
    }

    private void clearMemoryCaches() {
        if (memoryCacheManager == null) {
            return;
        }
        for (String name : memoryCacheManager.getCacheNames()) {
            Cache cache = memoryCacheManager.getCache(name);
            if (cache != null) {
                cache.clear();
            }
        }
    }

    // ==================== TM-05-10 ====================

    @Test
    @DisplayName("TM-05-10 类型映射 REST 双向一致、DECIMAL(65,30)/BIGINT UNSIGNED/DATETIME(6)/JSON/BLOB 无损与 5 规则")
    void tm05_10_typeMappingsRestBidirectionalHighPrecisionAndFiveSupportRules() throws Exception {
        // 1. /api/TypeMappings/dataType 空 databaseType 报错
        MvcResult blankRes = mockMvc.perform(asUser(
                        get("/api/TypeMappings/dataType").param("databaseType", " "), admin.user()))
                .andExpect(status().isOk()).andReturn();
        JsonNode blankJson = MAPPER.readTree(blankRes.getResponse().getContentAsString());
        assertFalse("ok".equals(blankJson.path("code").asText()), "空 databaseType 必须报错: " + blankJson);

        // 2. /api/TypeMappings/pdk/dataType 读取 MySQL 表达式 + 缺失返回 null
        MvcResult pdkExprRes = mockMvc.perform(asUser(
                        get("/api/TypeMappings/pdk/dataType").param("databaseType", dbType), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertTrue(MAPPER.readTree(pdkExprRes.getResponse().getContentAsString()).path("data").asText().contains("TapString"));

        // 3. POST /api/MetadataInstances/dataType2TapType 覆盖 5 类高精/特殊类型无损转 TapType
        Set<String> specialTypes = new LinkedHashSet<>(List.of(
                "decimal(65,30)", "bigint unsigned", "datetime(6)", "json", "blob", "varchar(64)"));
        MvcResult toTapRes = mockMvc.perform(asUser(
                        post("/api/MetadataInstances/dataType2TapType")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(new DataType2TapTypeDto(dbType, specialTypes))),
                        admin.user()))
                .andExpect(status().isOk()).andReturn();
        JsonNode tapData = MAPPER.readTree(toTapRes.getResponse().getContentAsString()).path("data");
        assertAll("5 类关键高精/特殊类型经 REST 端到端无损转换",
                () -> assertEquals(65, tapData.path("decimal(65,30)").path("precision").asInt()),
                () -> assertEquals(30, tapData.path("decimal(65,30)").path("scale").asInt()),
                () -> assertEquals(20, tapData.path("bigint unsigned").path("precision").asInt()),
                () -> assertEquals("0", tapData.path("bigint unsigned").path("minValue").asText()),
                () -> assertEquals("18446744073709551615", tapData.path("bigint unsigned").path("maxValue").asText()),
                () -> assertEquals(6, tapData.path("datetime(6)").path("fraction").asInt()),
                () -> assertFalse(tapData.path("json").isMissingNode() || tapData.path("json").isNull()),
                () -> assertTrue(tapData.path("blob").path("bytes").isTextual(), "blob bytes 字段应转为字符串防失精"),
                () -> assertTrue(tapData.path("varchar(64)").path("bytes").isTextual(), "varchar bytes 字段应转为字符串防失精")
        );

        // 4. 往返目标生成验证：MySQL -> TapType -> MySQL 关键精度与无符号属性保持一致
        TableFieldTypesGenerator srcGen = new TableFieldTypesGeneratorImpl();
        TargetTypesGenerator tgtGen = new TargetTypesGeneratorImpl();
        DefaultExpressionMatchingMap mysqlMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("MySQL"));
        LinkedHashMap<String, TapField> fields = new LinkedHashMap<>();
        fields.put("dec65", new TapField("dec65", "decimal(65,30)"));
        fields.put("dt6", new TapField("dt6", "datetime(6)"));
        srcGen.autoFill(fields, mysqlMap);
        TapResult<LinkedHashMap<String, TapField>> back = tgtGen.convert(fields, mysqlMap,
                TapCodecsFilterManager.create(TapCodecsRegistry.create()));
        assertEquals("decimal(65,30)", back.getData().get("dec65").getDataType());
        assertEquals("datetime(6)", back.getData().get("dt6").getDataType());
    }

    // ==================== TM-05-11 ====================

    @Test
    @DisplayName("TM-05-11 节点级 MutiDataType 倍率即时重算(REST)与定精度 DECIMAL(38,10)/(10,4) 跨异构保真")
    void tm05_11_multiTransformRestAndFixedDecimalCrossHeterogeneousFidelity() throws Exception {
        // 1. REST POST /api/MetadataInstances/dataType/checkMultiple + /multi/transform
        DataTypeCheckMultipleReq checkReq = new DataTypeCheckMultipleReq();
        checkReq.setDatabaseType(dbType);
        checkReq.setDataType("varchar(50)");
        MvcResult checkRes = mockMvc.perform(asUser(
                        post("/api/MetadataInstances/dataType/checkMultiple")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(checkReq)), admin.user()))
                .andExpect(status().isOk()).andReturn();
        JsonNode checkData = MAPPER.readTree(checkRes.getResponse().getContentAsString()).path("data");
        assertTrue(checkData.path("result").asBoolean());
        assertEquals("varchar", checkData.path("originType").asText());

        FieldChangeRule multRule = new FieldChangeRule();
        multRule.setId("rule-x3-" + runTag);
        multRule.setScope(FieldChangeRule.Scope.Node);
        multRule.setType(FieldChangeRule.Type.MutiDataType);
        multRule.setMultiple(3.0);

        Field f = new Field();
        f.setFieldName("remark");
        f.setDataType("varchar(50)");
        f.setDataTypeTemp("varchar(50)");
        f.setTapType(TapSimplify.toJson(new TapString(150L, false)));

        MultiPleTransformReq transformReq = new MultiPleTransformReq();
        transformReq.setDatabaseType(dbType);
        transformReq.setNodeId("node-mult-" + runTag);
        transformReq.setQualifiedName("orders");
        transformReq.setRules(List.of(multRule));
        transformReq.setFields(List.of(f));

        MvcResult multRes = mockMvc.perform(asUser(
                        post("/api/MetadataInstances/multi/transform")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(transformReq)), admin.user()))
                .andExpect(status().isOk()).andReturn();
        JsonNode multField = MAPPER.readTree(multRes.getResponse().getContentAsString()).path("data").path("fields").get(0);
        assertEquals("varchar(150)", multField.path("data_type").asText(), "倍率 3.0 必须即时把 varchar(50) 重算为 varchar(150)");

        // 2. 定精度 DECIMAL(38,10) / DECIMAL(10,4) 跨异构（MySQL -> Paimon / StarRocks / SQLServer / PostgreSQL）不丢 precision/scale
        TableFieldTypesGenerator srcGen = new TableFieldTypesGeneratorImpl();
        TargetTypesGenerator tgtGen = new TargetTypesGeneratorImpl();
        TapCodecsFilterManager codecs = TapCodecsFilterManager.create(TapCodecsRegistry.create());
        DefaultExpressionMatchingMap mysqlMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get("MySQL"));

        for (String targetDb : List.of("Paimon", "StarRocks", "SQLServer", "PostgreSQL")) {
            LinkedHashMap<String, TapField> srcFields = new LinkedHashMap<>();
            srcFields.put("d38_10", new TapField("d38_10", "decimal(38,10)"));
            srcFields.put("d10_4", new TapField("d10_4", "decimal(10,4)"));
            srcGen.autoFill(srcFields, mysqlMap);

            DefaultExpressionMatchingMap tgtMap = DefaultExpressionMatchingMap.map(GA19_EXPRESSIONS.get(targetDb));
            TapResult<LinkedHashMap<String, TapField>> converted = tgtGen.convert(srcFields, tgtMap, codecs);
            String t38 = converted.getData().get("d38_10").getDataType().toLowerCase();
            String t10 = converted.getData().get("d10_4").getDataType().toLowerCase();
            assertAll("MySQL -> " + targetDb + " 定精度 DECIMAL 保真",
                    () -> assertTrue(t38.contains("(38,10)") || t38.contains("(38, 10)"), targetDb + " 实际=" + t38),
                    () -> assertTrue(t10.contains("(10,4)") || t10.contains("(10, 4)"), targetDb + " 实际=" + t10)
            );
        }
    }

    // ==================== TM-07.4-06 ====================

    @Test
    @DisplayName("TM-07.4-06 clearTypeMappingCache 与 DataTypeSupportService#clearCache 缺少 allEntries=true 导致陈旧缓存不驱逐")
    void tm07_4_06_clearCacheMissingAllEntriesLeavesStaleCache() {
        String cacheDb = "CacheDb_" + runTag;
        insertTypeMappingDoc(cacheDb, "VARCHAR", "STRING", "*", TypeMappingDirection.ALL.name());
        Map<String, List<TypeMappingsEntity>> firstMap = typeMappingsService.getTypeMapping(cacheDb, TypeMappingDirection.TO_DATATYPE);
        assertEquals(1, firstMap.size());

        // 向真 Mongo 新增第二条映射规则，调用无 allEntries=true 的 clearTypeMappingCache()
        insertTypeMappingDoc(cacheDb, "BIGINT", "NUMBER", "*", TypeMappingDirection.ALL.name());
        typeMappingsService.clearTypeMappingCache();
        Map<String, List<TypeMappingsEntity>> afterEvictMap = typeMappingsService.getTypeMapping(cacheDb, TypeMappingDirection.TO_DATATYPE);

        // 同样验证 DataTypeSupportService#clearCache
        String srcCacheDb = "SrcSup_" + runTag;
        String tgtCacheDb = "TgtSup_" + runTag;
        insertDataTypeSupportDoc(srcCacheDb, tgtCacheDb, DataTypeOperator.equal.name(), "GEOMETRY", false);
        assertFalse(dataTypeSupportService.supportDataType(srcCacheDb, tgtCacheDb, "GEOMETRY"));

        mongoTemplate.getCollection(COLL_DATA_TYPE_SUPPORT).updateMany(
                new Document("sourceDbType", srcCacheDb).append("targetDbType", tgtCacheDb),
                new Document("$set", new Document("support", true)));
        dataTypeSupportService.clearCache();
        boolean afterSupportEvict = dataTypeSupportService.supportDataType(srcCacheDb, tgtCacheDb, "GEOMETRY");

        assertEquals(2, afterEvictMap.size(),
                "clearTypeMappingCache 驱逐缓存后应返回最新 2 条映射");
        assertTrue(afterSupportEvict,
                "DataTypeSupportService#clearCache 驱逐缓存后应返回最新 true 结果");

        // 验证 null 与字符串 "null" 在 Spring 缓存代理下不共享缓存键（双向顺序）
        String isoSrc = "IsoSrc_" + runTag;
        String isoTgt = "IsoTgt_" + runTag;
        insertDataTypeSupportDoc(isoSrc, isoTgt, DataTypeOperator.regex.name(), "null", false);
        assertTrue(dataTypeSupportService.supportDataType(isoSrc, isoTgt, null));
        assertFalse(dataTypeSupportService.supportDataType(isoSrc, isoTgt, "null"));
        dataTypeSupportService.clearCache();
        assertFalse(dataTypeSupportService.supportDataType(isoSrc, isoTgt, "null"));
        assertTrue(dataTypeSupportService.supportDataType(isoSrc, isoTgt, null));
    }

    // ==================== TM-07.4-11 ====================

    @Test
    @DisplayName("TM-07.4-11 TypeMappingsController 真 Mongo 全量 CRUD、$set 自动包装与 upsertWithWhere/deleteAll 闭环")
    void tm07_4_11_typeMappingsControllerFullCrudSetWrapUpsertAndDeleteAll() throws Exception {
        String crudDb = "CrudDb_" + runTag;
        TypeMappingsDto createReq = new TypeMappingsDto();
        createReq.setDatabaseType(crudDb);
        createReq.setDbType("VARCHAR");
        createReq.setTapType("STRING");
        createReq.setDirection(TypeMappingDirection.ALL.name());
        createReq.setVersion("*");

        // 1. POST 创建
        MvcResult postRes = mockMvc.perform(asUser(
                        post("/api/TypeMappings")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(createReq)), admin.user()))
                .andExpect(status().isOk()).andReturn();
        String id = MAPPER.readTree(postRes.getResponse().getContentAsString()).path("data").path("id").asText();
        assertTrue(ObjectId.isValid(id));

        // 2. GET {id}、HEAD {id}、GET {id}/exists、GET count、GET findOne、GET list
        MvcResult byId = mockMvc.perform(asUser(get("/api/TypeMappings/" + id), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertEquals("VARCHAR", MAPPER.readTree(byId.getResponse().getContentAsString()).path("data").path("dbType").asText());

        mockMvc.perform(asUser(head("/api/TypeMappings/" + id), admin.user())).andExpect(status().isOk());

        MvcResult existsRes = mockMvc.perform(asUser(get("/api/TypeMappings/" + id + "/exists"), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertTrue(MAPPER.readTree(existsRes.getResponse().getContentAsString()).path("data").path("exists").asBoolean());

        String whereJson = "{\"databaseType\":\"" + crudDb + "\"}";
        MvcResult countRes = mockMvc.perform(asUser(get("/api/TypeMappings/count").param("where", whereJson), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertEquals(1L, MAPPER.readTree(countRes.getResponse().getContentAsString()).path("data").path("count").asLong());

        String filterJson = "{\"where\":{\"databaseType\":\"" + crudDb + "\"}}";
        MvcResult findOneRes = mockMvc.perform(asUser(get("/api/TypeMappings/findOne").param("filter", filterJson), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertEquals(id, MAPPER.readTree(findOneRes.getResponse().getContentAsString()).path("data").path("id").asText());

        MvcResult listRes = mockMvc.perform(asUser(get("/api/TypeMappings").param("filter", filterJson), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertEquals(1L, MAPPER.readTree(listRes.getResponse().getContentAsString()).path("data").path("total").asLong());

        // 3. PATCH {id} & PUT {id} & POST update（无 $set 自动包装 $set）
        TypeMappingsDto patchReq = new TypeMappingsDto();
        patchReq.setDatabaseType(crudDb);
        patchReq.setDbType("NVARCHAR");
        patchReq.setTapType("STRING");
        patchReq.setDirection(TypeMappingDirection.TO_DATATYPE.name());
        mockMvc.perform(asUser(patch("/api/TypeMappings/" + id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(patchReq)), admin.user()))
                .andExpect(status().isOk());

        MvcResult updRes = mockMvc.perform(asUser(post("/api/TypeMappings/update")
                        .param("where", "{\"_id\":\"" + id + "\"}")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"version\":\"8.0\"}"), admin.user()))
                .andExpect(status().isOk()).andReturn();
        assertEquals(1L, MAPPER.readTree(updRes.getResponse().getContentAsString()).path("data").path("count").asLong());
        Document docAfterUpd = mongoTemplate.getCollection(COLL_TYPE_MAPPINGS)
                .find(new Document("_id", new ObjectId(id))).first();
        assertEquals("8.0", docAfterUpd.getString("version"), "无 $set 键时 /update 必须自动包裹 $set 持久化");

        // 4. POST upsertWithWhere 插入第二条
        TypeMappingsDto upsertReq = new TypeMappingsDto();
        upsertReq.setDatabaseType(crudDb);
        upsertReq.setDbType("DECIMAL");
        upsertReq.setTapType("NUMBER");
        upsertReq.setDirection(TypeMappingDirection.ALL.name());
        mockMvc.perform(asUser(post("/api/TypeMappings/upsertWithWhere")
                        .param("where", "{\"databaseType\":\"" + crudDb + "\",\"dbType\":\"DECIMAL\"}")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(upsertReq)), admin.user()))
                .andExpect(status().isOk());
        assertEquals(2L, mongoTemplate.getCollection(COLL_TYPE_MAPPINGS)
                .countDocuments(new Document("databaseType", crudDb)));

        // 5. DELETE {id} 删单条，POST deleteAll 清剩余
        mockMvc.perform(asUser(delete("/api/TypeMappings/" + id), admin.user())).andExpect(status().isOk());
        assertEquals(1L, mongoTemplate.getCollection(COLL_TYPE_MAPPINGS)
                .countDocuments(new Document("databaseType", crudDb)));

        mockMvc.perform(asUser(post("/api/TypeMappings/deleteAll").param("where", whereJson), admin.user()))
                .andExpect(status().isOk());
        assertEquals(0L, mongoTemplate.getCollection(COLL_TYPE_MAPPINGS)
                .countDocuments(new Document("databaseType", crudDb)));
    }

    // ==================== TM-07.4-12 ====================

    @Test
    @DisplayName("TM-07.4-12 getTypeMapping 与 supportDataType 真 Mongo 集合过滤、方向隔离与缓存 key 隔离")
    void tm07_4_12_getTypeMappingAndSupportDataTypeMongoFilteringAndCacheKeyIsolation() {
        String multiDb = "MultiVerDb_" + runTag;
        insertTypeMappingDoc(multiDb, "VARCHAR", "STRING", "", TypeMappingDirection.ALL.name());
        insertTypeMappingDoc(multiDb, "TEXT", "STRING", "8.0", TypeMappingDirection.TO_DATATYPE.name());
        insertTypeMappingDoc(multiDb, "ENUM", "STRING", "5.7", TypeMappingDirection.TO_TAPTYPE.name());

        Map<String, List<TypeMappingsEntity>> toDataType = typeMappingsService.getTypeMapping(multiDb, TypeMappingDirection.TO_DATATYPE);
        Map<String, List<TypeMappingsEntity>> toTapType = typeMappingsService.getTypeMapping(multiDb, TypeMappingDirection.TO_TAPTYPE);

        assertAll("真 Mongo $in(direction, ALL) 过滤与方向键缓存隔离",
                () -> assertEquals(Set.of("STRING-*", "STRING-8.0"), toDataType.keySet()),
                () -> assertEquals(Set.of("VARCHAR-*", "ENUM-5.7"), toTapType.keySet())
        );

        // 真 Mongo DataTypeSupport 多对 (sourceDbType, targetDbType) 规则隔离与缓存命中
        String srcA = "SrcA_" + runTag;
        String srcB = "SrcB_" + runTag;
        String tgtX = "TgtX_" + runTag;
        insertDataTypeSupportDoc(srcA, tgtX, DataTypeOperator.ignoreCaseIn.name(), List.of("GEOMETRY", "JSONB"), false);
        insertDataTypeSupportDoc(srcB, tgtX, DataTypeOperator.ignoreCaseIn.name(), List.of("GEOMETRY"), true);

        assertAll("不同 (sourceDbType, targetDbType) 规则与缓存严格隔离",
                () -> assertFalse(dataTypeSupportService.supportDataType(srcA, tgtX, "geometry")),
                () -> assertFalse(dataTypeSupportService.supportDataType(srcA, tgtX, "JSONB")),
                () -> assertTrue(dataTypeSupportService.supportDataType(srcA, tgtX, "VARCHAR")),
                () -> assertTrue(dataTypeSupportService.supportDataType(srcB, tgtX, "geometry"))
        );
    }

    // ==================== Helpers ====================

    private void insertTypeMappingDoc(String databaseType, String dbType, String tapType, String version, String direction) {
        mongoTemplate.getCollection(COLL_TYPE_MAPPINGS).insertOne(new Document("_id", new ObjectId())
                .append("databaseType", databaseType)
                .append("dbType", dbType)
                .append("tapType", tapType)
                .append("version", version)
                .append("direction", direction));
    }

    private void insertDataTypeSupportDoc(String srcDb, String tgtDb, String operator, Object expression, boolean support) {
        mongoTemplate.getCollection(COLL_DATA_TYPE_SUPPORT).insertOne(new Document("_id", new ObjectId())
                .append("sourceDbType", srcDb)
                .append("targetDbType", tgtDb)
                .append("operator", operator)
                .append("expression", expression)
                .append("support", support));
    }
}
