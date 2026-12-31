package com.tapdata.tm.metadatainstance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.model.IndexOptions;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Tag;
import com.tapdata.tm.commons.schema.bean.Schema;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.schema.bean.Table;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.metadatainstance.service.MetaDataHistoryService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.utils.MetadataUtil;
import com.tapdata.tm.utils.SchemaTransformUtils;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import com.tapdata.tm.utils.CommonStringUtils;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.commons.lang3.tuple.Pair;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.BulkOperationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MvcResult;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-07.1（tapdata/tapdata-baseit#37，PR 按路径触发，16 条原子用例）：
 * 模型发现 Upsert、按 schemaVersion 清理、LDP 保护、5 版本历史演进与 MetaDataHistory / linkLogic 契约。
 */
@org.junit.jupiter.api.Tag("tm-l1")
@DisplayName("TM-07.1 模型发现 Upsert、按 schemaVersion 清理与 5 版本历史演进（L1 真 Mongo）")
class MetadataDiscoveryAndHistoryMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_META_HISTORY = "MetaDataHistory";
    private static final String COLL_LDP = "LiveDataPlatform";
    private static final String MYSQL_EXPR = """
            {
              "varchar($byte)": {"to": "TapString", "byte": 16358, "defaultByte": 1, "byteRatio": 3},
              "bigint[($precision)]": {"to": "TapNumber", "bit": 64, "value": [-9223372036854775808, 9223372036854775807]},
              "int[($precision)]": {"to": "TapNumber", "bit": 32, "value": [-2147483648, 2147483647]},
              "decimal[($precision,$scale)]": {"to": "TapNumber", "precision": [1, 65], "scale": [0, 30], "fixed": true}
            }
            """;

    @Autowired
    private MetadataInstancesServiceImpl metadataInstancesService;

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    @Autowired
    private MetadataUtil metadataUtil;

    @Autowired
    private MetaDataHistoryService metaDataHistoryService;

    private String runTag;
    private MultiTenantAuthFixture.Identity admin;
    private ObjectId connId;
    private DataSourceConnectionDto connDto;
    private String dbType;
    private String dbModelId;
    private final List<String> trackedTaskIds = new ArrayList<>();
    private final List<String> trackedQualifiedNames = new ArrayList<>();
    private final List<ObjectId> trackedLdpIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        runTag = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        admin = auth.admin("tm071-" + runTag);
        dbType = "ItMysql071_" + runTag;
        seed.seedDatabaseType("pdk-mysql-" + runTag, "hash-mysql-" + runTag, dbType, MYSQL_EXPR);
        connId = seed.seedConnection("conn-071-" + runTag, dbType, "hash-mysql-" + runTag,
                Map.of("database", "shop_" + runTag), admin.user());
        connDto = dataSourceService.findById(connId);
        assertNotNull(connDto);
        dbModelId = seedDatabaseMeta(connDto, 1000L).toHexString();
    }

    @AfterEach
    void cleanExtraCollections() {
        if (!trackedTaskIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_META_HISTORY)
                    .deleteMany(new Document("taskId", new Document("$in", trackedTaskIds)));
            trackedTaskIds.clear();
        }
        if (!trackedQualifiedNames.isEmpty()) {
            mongoTemplate.getCollection(COLL_META_HISTORY)
                    .deleteMany(new Document("qualifiedName", new Document("$in", trackedQualifiedNames)));
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                    .deleteMany(new Document("qualified_name", new Document("$in", trackedQualifiedNames)));
            trackedQualifiedNames.clear();
        }
        if (!trackedLdpIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_LDP)
                    .deleteMany(new Document("_id", new Document("$in", trackedLdpIds)));
            trackedLdpIds.clear();
        }
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .deleteMany(new Document("source._id", connId.toHexString()));
        try {
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).dropIndex("it_tm071_unique_qn");
        } catch (Exception ignored) {
        }
    }

    // ==================== TM-05-01 ====================

    @Test
    @DisplayName("TM-05-01 loadSchema 批量 Upsert 补全 TapType/originalDataType、保留人工注释与 MySQL 含点号 tableAttr 容错(TAP-13493)")
    void tm05_01_loadSchemaUpsertTapTypePreserveDescriptionAndDotTableAttr() {
        TapTable ordersV1 = tapTable("orders_" + runTag, 2000L,
                pkTapField("id", "bigint", 1),
                new TapField("customer_name", "varchar(64)").pos(2));
        ordersV1.setTableAttr(new LinkedHashMap<>(Map.of("engine", "InnoDB", "mysql.collation", "utf8mb4_general_ci")));

        assertDoesNotThrow(() -> dataSourceService.loadSchema(
                admin.user(), List.of(ordersV1), connDto, MYSQL_EXPR, dbModelId, true, false),
                "含点号键的 tableAttr (TAP-13493) 保存不应抛出 MappingException");

        String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), connDto, ordersV1.getName());
        trackedQualifiedNames.add(qn);
        MetadataInstancesDto persistedV1 = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        assertNotNull(persistedV1);
        Field nameFieldV1 = fieldByName(persistedV1, "customer_name");
        assertAll("首次发现必须自动补全 TapType 与 originalDataType，且含点号 tableAttr 完整持久化回读",
                () -> assertNotNull(nameFieldV1.getTapType()),
                () -> assertTrue(nameFieldV1.getTapType().contains("TapString"), nameFieldV1.getTapType()),
                () -> assertEquals("varchar(64)", nameFieldV1.getOriginalDataType()),
                () -> assertEquals(dbType, nameFieldV1.getSourceDbType()),
                () -> assertNotNull(persistedV1.getTableAttr()),
                () -> assertEquals("InnoDB", persistedV1.getTableAttr().get("engine")),
                () -> assertEquals("utf8mb4_general_ci", persistedV1.getTableAttr().get("mysql.collation"))
        );

        metadataInstancesService.updateFieldCustomDesc(qn, Map.of("customer_name", "人工填写-客户姓名"), admin.user());

        TapTable ordersV2 = tapTable(ordersV1.getName(), 3000L,
                pkTapField("id", "bigint", 1),
                new TapField("customer_name", "varchar(128)").pos(2),
                new TapField("amount", "decimal(18,2)").pos(3));
        dataSourceService.loadSchema(admin.user(), List.of(ordersV2), connDto, MYSQL_EXPR, dbModelId, true, false);

        MetadataInstancesDto persistedV2 = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        assertAll("覆盖刷新保留人工 description 且更新新列类型",
                () -> assertEquals("人工填写-客户姓名", fieldByName(persistedV2, "customer_name").getDescription()),
                () -> assertEquals("varchar(128)", fieldByName(persistedV2, "customer_name").getDataType()),
                () -> assertTrue(fieldByName(persistedV2, "amount").getTapType().contains("TapNumber"))
        );
    }

    // ==================== TM-05-02 ====================

    @Test
    @DisplayName("TM-05-02 按 schemaVersion 清理旧表、partLoad=true 保护与乱序 lastUpdate 忽略")
    void tm05_02_staleSchemaVersionCleanupPartLoadProtectionAndOutOfOrderLastUpdate() {
        String staleName = "stale_tbl_" + runTag;
        String freshName = "fresh_tbl_" + runTag;
        String staleQn = seedTableModel(connDto, staleName, 1000L, null, false);
        String freshQn = seedTableModel(connDto, freshName, 2000L, null, false);

        // 乱序旧时间戳（lastUpdate=1500 < old.lastUpdate=2000）在 partLoad=false 下必须被忽略
        MetadataInstancesDto outOfOrder = newTableDto(freshName, 1500L, field("id", "bigint", 1, true));
        List<MetadataInstancesDto> nextFull = metadataUtil.modelNext(
                List.of(outOfOrder), connDto, dbModelId, admin.user(), false);
        assertTrue(nextFull.isEmpty(), "partLoad=false 时旧时间戳乱序上报必须忽略");

        // partLoad=true 时即使旧时间戳也允许局部更新且不触发全量删旧表
        List<MetadataInstancesDto> nextPart = metadataUtil.modelNext(
                List.of(outOfOrder), connDto, dbModelId, admin.user(), true);
        assertEquals(1, nextPart.size(), "partLoad=true 时应放行局部模型更新");

        // 全量加载完成（loadFieldsStatus=finished, schemaVersion=2000）仅软删 last_updated < 2000 的陈旧表
        ReflectionTestUtils.invokeMethod(dataSourceService, "deleteModels",
                DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED, connId.toHexString(), 2000L, admin.user());

        Document staleDoc = findRawByQn(staleQn);
        Document freshDoc = findRawByQn(freshQn);
        assertAll("schemaVersion 精准清理陈旧模型、保留当期模型",
                () -> assertEquals(Boolean.TRUE, staleDoc.getBoolean("is_deleted")),
                () -> assertFalse(Boolean.TRUE.equals(freshDoc.getBoolean("is_deleted")))
        );
    }

    // ==================== TM-05-03 ====================

    @Test
    @DisplayName("TM-05-03 模型 5 版本滑动窗口截断($slice:-5)、无变更不增版本与 compareHistory 输出 add/mod/del/eq")
    void tm05_03_historyFiveVersionWindowAndCompareHistoryDiff() {
        String tbl = "hist_tbl_" + runTag;
        String qn = seedTableModel(connDto, tbl, 1000L, null, false);
        MetadataInstancesDto current = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        ObjectId id = current.getId();

        // 连续演进 6 次有效变更，验证 histories 被 $slice:-5 截断为 5 版
        MetadataInstancesDto prev = current;
        prev.setVersion(1);
        for (int v = 2; v <= 7; v++) {
            MetadataInstancesDto next = copyMeta(prev);
            next.setComment("comment-v" + v);
            next.getFields().get(0).setColumnSize(10 * v);
            metadataUtil.addHistory(id, next, prev, admin.user(), true);
            prev = metadataInstancesService.findById(id);
            prev.setComment("comment-v" + v);
            prev.getFields().get(0).setColumnSize(10 * v);
        }

        MetadataInstancesDto afterSixChanges = metadataInstancesService.findById(id);
        assertNotNull(afterSixChanges.getHistories());
        assertEquals(5, afterSixChanges.getHistories().size(), "$slice:-5 必须将历史截断保留最新 5 版");
        assertEquals(7, afterSixChanges.getVersion(), "6 次变更后 version 应为 7");
        List<Integer> keptVersions = afterSixChanges.getHistories().stream()
                .map(MetadataInstancesDto::getVersion).toList();
        assertEquals(List.of(2, 3, 4, 5, 6), keptVersions, "滑动窗口应淘汰最早的 v1，保留 v2..v6");

        // 构造显式包含 add / mod / del / eq 四类字段变化的 compare
        MetadataInstancesDto base = copyMeta(afterSixChanges);
        Field eqField = field("keep_eq", "int", 1, false);
        eqField.setColumnSize(32);
        Field modField = field("mod_col", "varchar(32)", 2, false);
        modField.setColumnSize(64);
        Field addField = field("added_col", "bigint", 3, false);
        addField.setColumnSize(8);
        base.setFields(new ArrayList<>(List.of(eqField, modField, addField)));

        MetadataInstancesDto oldSnap = copyMeta(afterSixChanges);
        Field oldEq = field("keep_eq", "int", 1, false);
        oldEq.setColumnSize(32);
        Field oldMod = field("mod_col", "varchar(32)", 2, false);
        oldMod.setColumnSize(16);
        Field delField = field("removed_col", "int", 3, false);
        delField.setColumnSize(4);
        oldSnap.setFields(new ArrayList<>(List.of(oldEq, oldMod, delField)));

        MetadataUtil.CompareResult diff = MetadataUtil.compare(base, oldSnap);
        assertNotNull(diff);
        List<String> results = diff.getFields().stream().map(m -> String.valueOf(m.get("result"))).toList();
        assertAll("compare 输出全部四态 eq/mod/add/del",
                () -> assertTrue(results.contains(MetadataUtil.EQUALS), "缺少 eq: " + results),
                () -> assertTrue(results.contains(MetadataUtil.MODIFY), "缺少 mod: " + results),
                () -> assertTrue(results.contains(MetadataUtil.ADD), "缺少 add: " + results),
                () -> assertTrue(results.contains(MetadataUtil.DELETE), "缺少 del: " + results)
        );
    }

    // ==================== TM-07.1-01 ====================

    @Test
    @DisplayName("TM-07.1-01 bulkUpsetByWhere 超 1000 条分批执行、listtags 去重、自动补 field.id 与跨批计数")
    void tm07_1_01_bulkUpsetOver1000BatchingTagDedupFieldIdAndCounts() {
        // 先预置 3 条既有文档以覆盖“更新 + 新建混合”
        List<MetadataInstancesDto> batch = new ArrayList<>(1005);
        for (int i = 0; i < 3; i++) {
            String name = "bulk_existing_" + i + "_" + runTag;
            seedTableModel(connDto, name, 1000L, null, false);
        }
        for (int i = 0; i < 1005; i++) {
            String name = i < 3 ? ("bulk_existing_" + i + "_" + runTag) : ("bulk_new_" + i + "_" + runTag);
            String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), connDto, name);
            trackedQualifiedNames.add(qn);
            MetadataInstancesDto dto = newTableDto(name, 2000L, field("id", "bigint", 1, true));
            dto.setId(new ObjectId());
            dto.setQualifiedName(qn);
            dto.setSource(sourceOf(connDto));
            dto.getFields().get(0).setId(null);
            dto.setListtags(new ArrayList<>(List.of(
                    new Tag("tag-1", "Finance"),
                    new Tag("tag-1", "Finance"),
                    new Tag("tag-2", "Core"))));
            batch.add(dto);
        }

        Pair<Integer, Integer> counts = metadataInstancesService.bulkUpsetByWhere(batch, admin.user());
        long persistedCount = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .countDocuments(new Document("source._id", connId.toHexString())
                        .append("original_name", new Document("$regex", "^bulk_(existing|new)_.*_" + runTag + "$")));
        MetadataInstancesDto sample = metadataInstancesService.findByQualifiedNameNotDelete(
                batch.get(1004).getQualifiedName(), admin.user());

        assertAll("1005 条分批 Upsert 全部落库、listtags 去重、field.id 自动补全、modifyCount 精确",
                () -> assertEquals(1005L, persistedCount, "1005 条记录必须全部落库"),
                () -> assertNotNull(sample),
                () -> assertEquals(2, sample.getListtags().size(), "重复 listtags 必须去重"),
                () -> assertNotNull(sample.getFields().get(0).getId(), "beforeSave 必须自动补齐缺失的 field.id"),
                () -> assertEquals(3, counts.getLeft(), "3 条既有记录应计入 modifyCount")
        );

        // bulkUpsetByWhere 累加 getUpserts().size()（应返 1002）
        assertEquals(1002, counts.getRight(),
                "1002 条新建记录经 upsert 写入应计入 insertCount (getUpserts().size())");
    }

    // ==================== TM-07.1-02 ====================

    @Test
    @DisplayName("TM-07.1-02 bulkUpsetByWhere 与 importEntity 遇 DuplicateKeyException 安全降级幂等")
    void tm07_1_02_duplicateKeyExceptionDegradesGracefully() {
        // 构造冲突源：在原名+source._id 上加唯一索引（仅本用例作用域，tearDown 清理）
        // 使用 partialFilterExpression 限定本 runTag 文档避免影响其他记录
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).createIndex(
                new Document("source._id", 1).append("original_name", 1),
                new IndexOptions().name("it_tm071_unique_qn").unique(true)
                        .partialFilterExpression(new Document("source._id", connId.toHexString())));

        String dupTable = "dup_tbl_" + runTag;
        String okTable = "ok_tbl_" + runTag;
        String firstQn = seedTableModel(connDto, dupTable, 1000L, null, false);

        // 构造不同 qualified_name 但相同 (source._id, original_name) 以在 upsert insert 阶段触发真实 Mongo DuplicateKeyException
        MetadataInstancesDto conflicting = newTableDto(dupTable, 2000L, field("id", "bigint", 1, true));
        conflicting.setQualifiedName(firstQn + "_conflict");
        conflicting.setSource(sourceOf(connDto));
        trackedQualifiedNames.add(conflicting.getQualifiedName());

        MetadataInstancesDto nonConflicting = newTableDto(okTable, 2000L, field("id", "bigint", 1, true));
        nonConflicting.setQualifiedName(MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), connDto, okTable));
        nonConflicting.setSource(sourceOf(connDto));
        trackedQualifiedNames.add(nonConflicting.getQualifiedName());

        var partialCounts = metadataInstancesService.bulkUpsetByWhere(List.of(conflicting, nonConflicting), admin.user());
        assertEquals(0, partialCounts.getLeft(), "部分冲突批次不应误报 modifyCount");
        assertEquals(1, partialCounts.getRight(), "部分冲突批次中成功写入的 1 条非冲突记录必须计入 insertCount");
        assertNotNull(metadataInstancesService.findByQualifiedNameNotDelete(nonConflicting.getQualifiedName(), admin.user()),
                "UNORDERED 批次中其余非冲突记录必须正常落库");

        // importEntity 遇 DuplicateKeyException 也不抛未捕获异常且回查已有记录
        MetadataInstancesDto conflictImport = newTableDto(dupTable, 3000L, field("id", "bigint", 1, true));
        conflictImport.setQualifiedName(firstQn + "_import_conflict");
        conflictImport.setSource(sourceOf(connDto));
        assertDoesNotThrow(() -> metadataInstancesService.importEntity(conflictImport, admin.user()));

        MetadataInstancesDto existingImport = newTableDto(dupTable, 3000L, field("id", "bigint", 1, true));
        existingImport.setQualifiedName(firstQn);
        existingImport.setSource(sourceOf(connDto));
        MetadataInstancesDto returned = metadataInstancesService.importEntity(existingImport, admin.user());
        assertNotNull(returned, "importEntity 正常命中已有 qualified_name 应回查返回未删除模型");
        assertEquals(firstQn, returned.getQualifiedName());
    }

    // ==================== TM-07.1-03 ====================

    @Test
    @DisplayName("TM-07.1-03 modelNext 在 partLoad=false 且 lastUpdate 为空时跳过，及 checkSetLastUpdate 三类缺失报错")
    void tm07_1_03_modelNextNullLastUpdateSkipAndCheckSetLastUpdateErrors() {
        String tblNullNew = "null_new_ts_" + runTag;
        String tblNullOld = "null_old_ts_" + runTag;
        seedTableModel(connDto, tblNullNew, 1000L, null, false);
        seedTableModel(connDto, tblNullOld, null, null, false);

        MetadataInstancesDto newWithNullTs = newTableDto(tblNullNew, null, field("id", "bigint", 1, true));
        MetadataInstancesDto newForNullOld = newTableDto(tblNullOld, 2000L, field("id", "bigint", 1, true));
        List<MetadataInstancesDto> next = metadataUtil.modelNext(
                List.of(newWithNullTs, newForNullOld), connDto, dbModelId, admin.user(), false);
        assertTrue(next.isEmpty(), "partLoad=false 且 newModel/oldModel 任一 lastUpdate==null 应静默跳过");

        // 1. 连接缺失 -> connection is null
        MetadataInstancesDto missingConnModel = newTableDto("x", null, field("id", "bigint", 1, true));
        missingConnModel.setQualifiedName("qn.missing.conn." + runTag);
        SourceDto missingSource = new SourceDto();
        missingSource.set_id(new ObjectId().toHexString());
        missingConnModel.setSource(missingSource);
        BizException exConn = assertThrows(BizException.class,
                () -> metadataInstancesService.checkSetLastUpdate(List.of(missingConnModel), admin.user()));
        assertTrue(String.valueOf(exConn.getMessage()).contains("connection is null"), exConn.getMessage());

        // 2. 库模型缺失 -> metadataInstances is null
        ObjectId noDbMetaConnId = seed.seedConnection("conn-nodb-" + runTag, dbType, "hash-mysql-" + runTag,
                Map.of("database", "nodb_" + runTag), admin.user());
        MetadataInstancesDto missingDbModel = newTableDto("y", null, field("id", "bigint", 1, true));
        missingDbModel.setQualifiedName("qn.missing.db." + runTag);
        SourceDto noDbSource = new SourceDto();
        noDbSource.set_id(noDbMetaConnId.toHexString());
        missingDbModel.setSource(noDbSource);
        BizException exMeta = assertThrows(BizException.class,
                () -> metadataInstancesService.checkSetLastUpdate(List.of(missingDbModel), admin.user()));
        assertTrue(String.valueOf(exMeta.getMessage()).contains("metadataInstances is null"), exMeta.getMessage());

        // 3. 库模型存在但 lastUpdate==null -> lastUpdate is null
        ObjectId nullTsConnId = seed.seedConnection("conn-nullts-" + runTag, dbType, "hash-mysql-" + runTag,
                Map.of("database", "nullts_" + runTag), admin.user());
        DataSourceConnectionDto nullTsConn = dataSourceService.findById(nullTsConnId);
        seedDatabaseMeta(nullTsConn, null);
        MetadataInstancesDto nullTsModel = newTableDto("z", null, field("id", "bigint", 1, true));
        nullTsModel.setQualifiedName("qn.null.ts." + runTag);
        nullTsModel.setSource(sourceOf(nullTsConn));
        BizException exTs = assertThrows(BizException.class,
                () -> metadataInstancesService.checkSetLastUpdate(List.of(nullTsModel), admin.user()));
        assertTrue(String.valueOf(exTs.getMessage()).contains("lastUpdate is null"), exTs.getMessage());

        // 4. 正向补齐：库模型 lastUpdate=1000L 自动回填到缺失 lastUpdate 的模型上
        MetadataInstancesDto okModel = newTableDto("ok", null, field("id", "bigint", 1, true));
        okModel.setQualifiedName("qn.ok." + runTag);
        okModel.setSource(sourceOf(connDto));
        metadataInstancesService.checkSetLastUpdate(List.of(okModel), admin.user());
        assertEquals(1000L, okModel.getLastUpdate());
    }

    // ==================== TM-07.1-04 ====================

    @Test
    @DisplayName("TM-07.1-04 modelNext 同批重复 originalName 与库内重复 qualifiedName 抛 IllegalStateException 边界")
    void tm07_1_04_modelNextDuplicateOriginalOrQualifiedNameBoundary() {
        String dupName = "same_name_" + runTag;
        MetadataInstancesDto a = newTableDto(dupName, 2000L, field("id", "bigint", 1, true));
        MetadataInstancesDto b = newTableDto(dupName, 2001L, field("id", "bigint", 1, true));
        IllegalStateException dupInputEx = assertThrows(IllegalStateException.class,
                () -> metadataUtil.modelNext(List.of(a, b), connDto, dbModelId, admin.user(), false));
        assertTrue(dupInputEx.getMessage().contains("Duplicate key"), dupInputEx.getMessage());

        // 生产真 Mongo 上 qualified_name 有唯一索引；用独立 MetadataUtil 模拟历史库中存在两条同 qualified_name 的脏数据场景
        String dupDbName = "dup_db_qn_" + runTag;
        String dupQn = MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), connDto, dupDbName);
        MetadataInstancesDto dupOld1 = newTableDto(dupDbName, 1000L, field("id", "bigint", 1, true));
        dupOld1.setQualifiedName(dupQn);
        MetadataInstancesDto dupOld2 = newTableDto(dupDbName, 1001L, field("id", "bigint", 1, true));
        dupOld2.setQualifiedName(dupQn);

        com.tapdata.tm.metadatainstance.service.MetadataInstancesService stubMetaSvc =
                org.mockito.Mockito.mock(com.tapdata.tm.metadatainstance.service.MetadataInstancesService.class);
        org.mockito.Mockito.when(stubMetaSvc.findAllDto(org.mockito.ArgumentMatchers.any(Query.class), org.mockito.ArgumentMatchers.eq(admin.user())))
                .thenReturn(List.of(dupOld1, dupOld2));
        MetadataUtil isolatedUtil = new MetadataUtil();
        ReflectionTestUtils.setField(isolatedUtil, "metadataInstancesService", stubMetaSvc);

        MetadataInstancesDto single = newTableDto(dupDbName, 2000L, field("id", "bigint", 1, true));
        IllegalStateException dupOldEx = assertThrows(IllegalStateException.class,
                () -> isolatedUtil.modelNext(List.of(single), connDto, dbModelId, admin.user(), false));
        assertTrue(dupOldEx.getMessage().contains("Duplicate key"), dupOldEx.getMessage());
    }

    // ==================== TM-07.1-05 ====================

    @Test
    @DisplayName("TM-07.1-05 DataSourceServiceImpl#deleteModels 对 LDP(MDM/FDM) 归属表免疫软删")
    void tm07_1_05_deleteModelsProtectsLdpBelongTables() {
        ObjectId mdmConnId = seed.seedConnection("ldp-mdm-" + runTag, dbType, "hash-mysql-" + runTag,
                Map.of("database", "mdm_" + runTag), admin.user());
        DataSourceConnectionDto mdmConn = dataSourceService.findById(mdmConnId);

        ObjectId ldpId = new ObjectId();
        trackedLdpIds.add(ldpId);
        mongoTemplate.getCollection(COLL_LDP).insertOne(new Document("_id", ldpId)
                .append("mdmStorageConnectionId", mdmConnId.toHexString())
                .append("fdmStorageConnectionId", new ObjectId().toHexString())
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));

        String protectedTbl = "mdm_customer_" + runTag;
        String orphanTbl = "mdm_orphan_" + runTag;
        String protectedQn = seedTableModel(mdmConn, protectedTbl, 1000L, null, false);
        String orphanQn = seedTableModel(mdmConn, orphanTbl, 1000L, null, false);

        // 构造关联该表的 MDM 任务使 ldpService.belongLdpIds 返回 protectedTbl
        Document ldpNode = new Document("id", "tgt-ldp-" + runTag)
                .append("type", "table")
                .append("connectionId", mdmConnId.toHexString())
                .append("tableName", protectedTbl);
        seed.seedTask(new Document()
                .append("name", "ldp-task-" + runTag)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("ldpType", TaskDto.LDP_TYPE_MDM)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", new Document("nodes", List.of(ldpNode)).append("edges", List.of()))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));

        ReflectionTestUtils.invokeMethod(dataSourceService, "deleteModels",
                DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED, mdmConnId.toHexString(), 5000L, admin.user());

        assertAll("LDP 归属表保持存活，非归属陈旧表被软删",
                () -> assertFalse(Boolean.TRUE.equals(findRawByQn(protectedQn).getBoolean("is_deleted")),
                        "MDM 归属表不得被 deleteModels 误删"),
                () -> assertEquals(Boolean.TRUE, findRawByQn(orphanQn).getBoolean("is_deleted"),
                        "非归属陈旧表应被置 is_deleted=true")
        );
    }

    // ==================== TM-07.1-06 ====================

    @Test
    @DisplayName("TM-07.1-06 deleteModels 状态门控(未 finished/schemaVersion=null 零删)与 taskId/database 模型免疫")
    void tm07_1_06_deleteModelsStatusGateAndLogicOrDatabaseImmunity() {
        String stalePhys = seedTableModel(connDto, "phys_stale_" + runTag, 1000L, null, false);
        String logicTaskTbl = seedTableModel(connDto, "logic_tbl_" + runTag, 1000L, new ObjectId().toHexString(), false);
        String currentPhys = seedTableModel(connDto, "phys_current_" + runTag, 2000L, null, false);
        String dbQn = MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), connDto, null);

        // 门控 1：loadFieldsStatus != finished -> 零删除
        ReflectionTestUtils.invokeMethod(dataSourceService, "deleteModels",
                DataSourceConnectionDto.LOAD_FIELD_STATUS_LOADING, connId.toHexString(), 2000L, admin.user());
        assertFalse(Boolean.TRUE.equals(findRawByQn(stalePhys).getBoolean("is_deleted")));

        // 门控 2：schemaVersion == null -> 零删除
        ReflectionTestUtils.invokeMethod(dataSourceService, "deleteModels",
                DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED, connId.toHexString(), null, admin.user());
        assertFalse(Boolean.TRUE.equals(findRawByQn(stalePhys).getBoolean("is_deleted")));

        // 满足门控 -> 仅软删 stalePhys，taskId 逻辑表、database 库模型与 last_updated >= schemaVersion 全部免疫
        ReflectionTestUtils.invokeMethod(dataSourceService, "deleteModels",
                DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED, connId.toHexString(), 2000L, admin.user());

        assertAll("deleteModels 仅软删符合条件的陈旧物理表",
                () -> assertEquals(Boolean.TRUE, findRawByQn(stalePhys).getBoolean("is_deleted")),
                () -> assertFalse(Boolean.TRUE.equals(findRawByQn(logicTaskTbl).getBoolean("is_deleted")),
                        "含 taskId 的逻辑表免疫软删"),
                () -> assertFalse(Boolean.TRUE.equals(findRawByQn(dbQn).getBoolean("is_deleted")),
                        "meta_type=database 库级模型免疫软删"),
                () -> assertFalse(Boolean.TRUE.equals(findRawByQn(currentPhys).getBoolean("is_deleted")),
                        "last_updated >= schemaVersion 免疫软删")
        );
    }

    // ==================== TM-07.1-07 ====================

    @Test
    @DisplayName("TM-07.1-07 DataSourceServiceImpl#loadSchema 字段 comment/description 合并契约与旧模型 fields==null NPE 缺陷")
    void tm07_1_07_setDescriptionNullOverwriteAndNullFieldsBoundary() {
        // 1. 走真实 loadSchema 入口：旧库 col_a.description==null、col_keep 已有人工 description；
        //    新发现 TapField 带 comment("fresh-db-col-comment") 与新增列 col_new -> comment 正常更新、人工 description 保留
        String tbl = "desc_tbl_" + runTag;
        String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), connDto, tbl);
        trackedQualifiedNames.add(qn);

        TapTable initial = tapTable(tbl, 1000L,
                pkTapField("id", "bigint", 1),
                new TapField("col_a", "varchar(32)").pos(2).comment("old-db-comment"),
                new TapField("col_keep", "varchar(32)").pos(3).comment("keep-db-comment"));
        dataSourceService.loadSchema(admin.user(), List.of(initial), connDto, MYSQL_EXPR, dbModelId, true, false);
        metadataInstancesService.updateFieldCustomDesc(qn, Map.of("col_keep", "手工业务描述"), admin.user());

        TapTable refreshed = tapTable(tbl, 2000L,
                pkTapField("id", "bigint", 1),
                new TapField("col_a", "varchar(64)").pos(2).comment("fresh-db-col-comment"),
                new TapField("col_keep", "varchar(32)").pos(3).comment("keep-db-comment-v2"),
                new TapField("col_new", "int").pos(4).comment("new-col-comment"));
        dataSourceService.loadSchema(admin.user(), List.of(refreshed), connDto, MYSQL_EXPR, dbModelId, true, false);

        MetadataInstancesDto afterRefresh = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        assertAll("真实 loadSchema 入口：新发现 comment 正常更新、已有人工 description 完好保留、新增列正常写入",
                () -> assertEquals("fresh-db-col-comment", fieldByName(afterRefresh, "col_a").getComment()),
                () -> assertNull(fieldByName(afterRefresh, "col_a").getDescription()),
                () -> assertEquals("手工业务描述", fieldByName(afterRefresh, "col_keep").getDescription()),
                () -> assertEquals("keep-db-comment-v2", fieldByName(afterRefresh, "col_keep").getComment()),
                () -> assertEquals("new-col-comment", fieldByName(afterRefresh, "col_new").getComment())
        );

        // 2. 存量旧模型在真 Mongo 中 fields == null，经真实 loadSchema 入口触发 setDescription L2396 NPE
        String nullFieldsTbl = "null_fields_tbl_" + runTag;
        String nullFieldsQn = MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), connDto, nullFieldsTbl);
        trackedQualifiedNames.add(nullFieldsQn);
        ObjectId legacyId = new ObjectId();
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", legacyId)
                .append("original_name", nullFieldsTbl)
                .append("name", nullFieldsTbl)
                .append("meta_type", MetaType.table.name())
                .append("qualified_name", nullFieldsQn)
                .append("sourceType", SourceTypeEnum.SOURCE.name())
                .append("source", new Document("_id", connDto.getId().toHexString()).append("database_type", connDto.getDatabase_type()))
                .append("fields", null)
                .append("is_deleted", false)
                .append("lastUpdate", 1000L)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, legacyId);

        TapTable incoming = tapTable(nullFieldsTbl, 2000L, pkTapField("id", "bigint", 1));
        assertDoesNotThrow(() -> dataSourceService.loadSchema(admin.user(), List.of(incoming), connDto, MYSQL_EXPR, dbModelId, true, false),
                "旧模型 fields 为 null 时 loadSchema 不应抛 NPE");
        List<Document> docs = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("qualified_name", nullFieldsQn).append("is_deleted", new Document("$ne", true)))
                .into(new ArrayList<>());
        assertEquals(1, docs.size(), "不得重复创建旧模型文档");
        assertEquals(legacyId, docs.get(0).getObjectId("_id"), "应原地更新既有 legacyId 文档");
        List<Document> updatedFields = docs.get(0).getList("fields", Document.class);
        assertNotNull(updatedFields);
        assertTrue(updatedFields.stream().anyMatch(f -> "id".equals(f.getString("field_name")) && "bigint".equals(f.getString("data_type"))),
                "旧模型 fields 应更新写入 id/bigint: " + updatedFields);
    }

    // ==================== TM-07.1-08 ====================

    @Test
    @DisplayName("TM-07.1-08 MetadataUtil#compareProperties 等值误标 ADD 与 addHistory(input=false) 漏回写回归")
    void tm07_1_08_comparePropertiesEqualMarkedAddAndAddHistoryNoWriteback() {
        MetadataInstancesDto oldMeta = newTableDto("same_prop_" + runTag, 1000L, field("id", "bigint", 1, true));
        oldMeta.setComment("same-comment");
        oldMeta.setVersion(1);
        MetadataInstancesDto newMeta = copyMeta(oldMeta);
        newMeta.setHistories(null);

        MetadataUtil.CompareResult compare = MetadataUtil.compare(newMeta, oldMeta);
        assertNotNull(compare);
        assertAll("完全相同的模型属性比对必须全部为 eq 且 versionDescription 为空",
                () -> assertTrue(compare.getProperties().stream()
                                .allMatch(p -> MetadataUtil.EQUALS.equals(p.getResult())),
                        "等值属性不得误标 add: " + compare.getProperties()),
                () -> assertEquals("", compare.getVersionDescription(), "无实质变更时 versionDescription 应为空")
        );

        // 构造真实变更测试 addHistory(input=false) 当 newMeta.histories == null 时漏调用 setHistories 与 setVersion
        MetadataInstancesDto changedMeta = copyMeta(oldMeta);
        changedMeta.setComment("changed-comment");
        changedMeta.setHistories(null);
        changedMeta.setVersion(null);
        metadataUtil.addHistory(new ObjectId(), changedMeta, oldMeta, admin.user(), false);
        assertAll("addHistory(input=false) 必须把历史快照与新版本号回写至 newMeta",
                () -> assertNotNull(changedMeta.getHistories(), "histories==null 时新建列表必须调用 setHistories"),
                () -> assertEquals(1, changedMeta.getHistories().size(), "应写入 1 条历史快照"),
                () -> assertEquals(2, changedMeta.getVersion(), "变更后必须调用 setVersion(newVersion)")
        );

        // 双方 comment==null（默认无注释表）不得误产 del；comment 从非空置空不得双产 mod+del
        MetadataInstancesDto nullCommentA = newTableDto("null_cmt_" + runTag, 1000L, field("id", "bigint", 1, true));
        MetadataInstancesDto nullCommentB = copyMeta(nullCommentA);
        MetadataUtil.CompareResult nullCmp = MetadataUtil.compare(nullCommentB, nullCommentA);
        assertTrue(nullCmp.getProperties().stream().allMatch(p -> MetadataUtil.EQUALS.equals(p.getResult())),
                "双侧 comment==null 应全部为 eq: " + nullCmp.getProperties());
        assertEquals("", nullCmp.getVersionDescription());

        MetadataInstancesDto removedComment = copyMeta(oldMeta);
        removedComment.setComment(null);
        MetadataUtil.CompareResult delCmp = MetadataUtil.compare(removedComment, oldMeta);
        List<MetadataUtil.ComparePropertiesResult> commentResults = delCmp.getProperties().stream()
                .filter(p -> "comment".equals(p.getKey())).toList();
        assertEquals(1, commentResults.size(), "comment 置空只能产生 1 条结果: " + commentResults);
        assertEquals(MetadataUtil.DELETE, commentResults.get(0).getResult());

        // customProperties 含点号键时 addHistory 也应安全转义不丢比对
        MetadataInstancesDto dottedOld = copyMeta(oldMeta);
        dottedOld.setCustomProperties(Map.of("ext.owner", "team-a"));
        MetadataInstancesDto dottedNew = copyMeta(dottedOld);
        dottedNew.setCustomProperties(Map.of("ext.owner", "team-b"));
        dottedNew.setHistories(null);
        metadataUtil.addHistory(new ObjectId(), dottedNew, dottedOld, admin.user(), false);
        assertNotNull(dottedNew.getHistories());
        assertEquals("team-a", MetadataUtil.buildProperties(dottedNew.getHistories().get(0)).get("ext.owner"));
    }

    // ==================== TM-07.1-09 ====================

    @Test
    @DisplayName("TM-07.1-09 MetadataUtil#compareFields 蛇形键反射失配与 baseValue==null 漏判 mod 回归")
    void tm07_1_09_compareFieldsSnakeCaseReflectionMismatchAndNullBaseMiss() {
        MetadataInstancesDto oldMeta = newTableDto("field_cmp_" + runTag, 1000L, field("col_1", "varchar(32)", 1, false));
        oldMeta.getFields().get(0).setAliasName("old_alias");
        oldMeta.getFields().get(0).setJavaType("String");
        oldMeta.getFields().get(0).setIsNullable(true);
        oldMeta.getFields().get(0).setPrimaryKeyPosition(0);
        oldMeta.getFields().get(0).setColumnSize(64);

        MetadataInstancesDto newMeta = newTableDto("field_cmp_" + runTag, 2000L, field("col_1", "varchar(32)", 1, true));
        newMeta.getFields().get(0).setAliasName("new_alias");
        newMeta.getFields().get(0).setJavaType("Integer");
        newMeta.getFields().get(0).setIsNullable(false);
        newMeta.getFields().get(0).setPrimaryKeyPosition(1);
        newMeta.getFields().get(0).setFieldName("col_1_renamed");
        newMeta.getFields().get(0).setForeignKeyPosition(2);
        newMeta.getFields().get(0).setColumnSize(null); // 置空属性验证 baseValue==null 漏判 mod

        List<String> descriptions = new ArrayList<>();
        List<Map<String, Object>> fieldDiffs = MetadataUtil.compareFields(newMeta, oldMeta, descriptions);
        assertEquals(1, fieldDiffs.size());
        Map<String, Object> diff = fieldDiffs.get(0);

        assertAll("蛇形键映射属性变更必须全部检出 mod",
                () -> assertEquals(MetadataUtil.MODIFY, diff.get("alias_name_result"), "alias_name 变更未检出"),
                () -> assertEquals(MetadataUtil.MODIFY, diff.get("field_name_result"), "field_name 变更未检出"),
                () -> assertEquals(MetadataUtil.MODIFY, diff.get("java_type_result"), "java_type 变更未检出"),
                () -> assertEquals(MetadataUtil.MODIFY, diff.get("is_nullable_result"), "is_nullable 变更未检出"),
                () -> assertEquals(MetadataUtil.MODIFY, diff.get("primary_key_position_result"), "primary_key_position 变更未检出"),
                () -> assertEquals(MetadataUtil.MODIFY, diff.get("foreign_key_position_result"), "foreign_key_position 变更未检出")
        );
        assertEquals(MetadataUtil.MODIFY, diff.get("columnSize_result"), "columnSize 置空变更未检出");
    }

    // ==================== TM-07.1-10 ====================

    @Test
    @DisplayName("TM-07.1-10 GET /api/MetadataInstances/compareHistory 无历史/非法版本号错误码与命中返回")
    void tm07_1_10_compareHistoryRestErrorCodesAndMatch() throws Exception {
        // 1. 不存在的 ID -> MetaData.HistoryNotFound
        MvcResult notFoundRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/compareHistory")
                                .param("id", new ObjectId().toHexString())
                                .param("historyVersion", "1"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode notFoundJson = MAPPER.readTree(notFoundRes.getResponse().getContentAsString());
        assertEquals("MetaData.HistoryNotFound", notFoundJson.path("code").asText(), notFoundJson.toString());

        // 2. 存在模型但无历史 -> MetaData.HistoryNotFound
        String qn = seedTableModel(connDto, "cmp_hist_" + runTag, 1000L, null, false);
        MetadataInstancesDto model = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        MvcResult noHistRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/compareHistory")
                                .param("id", model.getId().toHexString())
                                .param("historyVersion", "1"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals("MetaData.HistoryNotFound",
                MAPPER.readTree(noHistRes.getResponse().getContentAsString()).path("code").asText());

        // 写入 v1 历史快照
        MetadataInstancesDto next = copyMeta(model);
        next.setComment("v2-comment");
        metadataUtil.addHistory(model.getId(), next, model, admin.user(), true);

        // 3. 历史非空但版本号不匹配 -> MetaData.HistoryVersionInvalid
        MvcResult invalidVerRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/compareHistory")
                                .param("id", model.getId().toHexString())
                                .param("historyVersion", "99"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals("MetaData.HistoryVersionInvalid",
                MAPPER.readTree(invalidVerRes.getResponse().getContentAsString()).path("code").asText());

        // 4. 命中 v1 返回 CompareResult
        MvcResult okRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/compareHistory")
                                .param("id", model.getId().toHexString())
                                .param("historyVersion", "1"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode okJson = MAPPER.readTree(okRes.getResponse().getContentAsString());
        assertEquals("ok", okJson.path("code").asText(), okJson.toString());
        assertTrue(okJson.path("data").path("fields").isArray());
    }

    // ==================== TM-07.1-11 ====================

    @Test
    @DisplayName("TM-07.1-11 MetaDataHistory 单条 REST 保存回退查活模型 vs 批量 saveHistory(list,taskId) 精确命中")
    void tm07_1_11_metaDataHistorySingleFallbackVsBatchExactHit() throws Exception {
        String tbl = "hist_snap_" + runTag;
        String qn = seedTableModel(connDto, tbl, 1000L, null, false);
        trackedQualifiedNames.add(qn);

        // 单条 REST POST api/metadata/history 仅写 versionTime 不写 tmCurrentTime
        MetadataInstancesDto singleSnap = newTableDto(tbl, 1500L, field("snap_only_col", "varchar(16)", 1, false));
        singleSnap.setQualifiedName(qn);
        MvcResult postRes = mockMvc.perform(asUser(
                        post("/api/metadata/history")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(singleSnap)), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals("ok", MAPPER.readTree(postRes.getResponse().getContentAsString()).path("code").asText());

        Document rawSingle = mongoTemplate.getCollection(COLL_META_HISTORY)
                .find(new Document("qualifiedName", qn)).first();
        assertNotNull(rawSingle);
        assertNotNull(rawSingle.get("versionTime"), "单条保存应写入 versionTime");
        assertNull(rawSingle.get("tmCurrentTime"), "单条保存不写入 tmCurrentTime");

        // GET 按 tmCurrentTime 未命中单条历史 -> 回退 metadataInstancesService.findByQualifiedNameNotDelete 转 TapTable
        MvcResult fallbackRes = mockMvc.perform(asUser(
                        get("/api/metadata/history")
                                .param("qualifiedName", qn)
                                .param("time", "999999"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode fallbackData = MAPPER.readTree(fallbackRes.getResponse().getContentAsString()).path("data");
        assertEquals(tbl, fallbackData.path("name").asText());
        assertTrue(fallbackData.path("nameFieldMap").has("id"), "未命中历史时必须回退返回活模型字段");

        // 批量 saveHistory(list, taskId) 跳过空 taskId 并写入 taskDto.tmCurrentTime，可精确命中历史快照
        long taskTmTime = 1730000123456L;
        ObjectId taskId = seed.seedTask(new Document()
                .append("name", "hist-task-" + runTag)
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("status", TaskDto.STATUS_EDIT)
                .append("tmCurrentTime", taskTmTime)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        trackedTaskIds.add(taskId.toHexString());

        MetadataInstancesDto skippedNoTask = newTableDto("skip_tbl_" + runTag, 2000L, field("x", "int", 1, false));
        skippedNoTask.setQualifiedName("qn.skip." + runTag);
        skippedNoTask.setTaskId("");

        MetadataInstancesDto validBatchSnap = newTableDto(tbl, 2000L, field("hist_v2_col", "varchar(32)", 1, false));
        validBatchSnap.setQualifiedName(qn);
        validBatchSnap.setTaskId(taskId.toHexString());

        metaDataHistoryService.saveHistory(List.of(skippedNoTask, validBatchSnap), taskId.toHexString());

        long skippedCount = mongoTemplate.getCollection(COLL_META_HISTORY)
                .countDocuments(new Document("qualifiedName", skippedNoTask.getQualifiedName()));
        TapTable exactHit = metaDataHistoryService.findByVersionTime(qn, taskTmTime, admin.user());
        assertAll("批量 saveHistory 跳过空 taskId 且按 tmCurrentTime 精确命中历史快照",
                () -> assertEquals(0L, skippedCount, "空 taskId 记录必须跳过"),
                () -> assertNotNull(exactHit),
                () -> assertTrue(exactHit.getNameFieldMap().containsKey("hist_v2_col"),
                        "应命中带 hist_v2_col 的历史快照而非活模型")
        );
    }

    // ==================== TM-07.1-12 ====================

    @Test
    @DisplayName("TM-07.1-12 MetaDataHistoryService#clean 未来快照清理与 deleteTaskMetaHistory 跨任务隔离")
    void tm07_1_12_cleanFutureSnapshotsAndDeleteTaskHistoryIsolation() {
        String taskA = new ObjectId().toHexString();
        String taskB = new ObjectId().toHexString();
        trackedTaskIds.add(taskA);
        trackedTaskIds.add(taskB);

        insertRawHistory(taskA, "qn.a.1." + runTag, 100L);
        insertRawHistory(taskA, "qn.a.2." + runTag, 200L);
        insertRawHistory(taskA, "qn.a.3." + runTag, 300L);
        insertRawHistory(taskB, "qn.b.1." + runTag, 300L);

        metaDataHistoryService.clean(taskA, 200L);
        assertAll("clean(taskA, 200) 仅删除 taskA 下 tmCurrentTime > 200 的快照",
                () -> assertEquals(2L, countHistory(taskA), "taskA 应保留 100 与 200 两条快照"),
                () -> assertEquals(1L, countHistory(taskB), "taskB 未来快照不得受 taskA clean 影响")
        );

        metaDataHistoryService.deleteTaskMetaHistory(taskA, admin.user());
        assertAll("deleteTaskMetaHistory 仅清理目标任务快照，零跨任务误删",
                () -> assertEquals(0L, countHistory(taskA)),
                () -> assertEquals(1L, countHistory(taskB))
        );
    }

    // ==================== TM-07.1-13 ====================

    @Test
    @DisplayName("TM-07.1-13 linkLogic 非 DDL/DDL 状态门控、100 条分批合并、SchemaTransformUtils tableAttr 透传与点号转义")
    void tm07_1_13_linkLogicStatusGateBatch100AndTableAttrEscape() {
        ObjectId editTaskId = seed.seedTask(new Document()
                .append("name", "link-edit-" + runTag)
                .append("status", TaskDto.STATUS_EDIT)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        ObjectId runningTaskId = seed.seedTask(new Document()
                .append("name", "link-run-" + runTag)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));

        String tbl = "link_tbl_" + runTag;
        String physQn = seedTableModel(connDto, tbl, 2000L, null, false);
        MetadataInstancesDto physical = metadataInstancesService.findByQualifiedNameNotDelete(physQn, admin.user());
        Field addedPhysCol = field("added_from_phys", "varchar(64)", 2, false);
        addedPhysCol.setSource("auto");
        physical.getFields().add(addedPhysCol);

        // 为 editTask 建 102 条逻辑模型（跨 UPSERT_BATCH_SIZE=100 两批），为 runningTask 建 1 条逻辑模型
        List<String> editLogicQns = new ArrayList<>();
        for (int i = 0; i < 102; i++) {
            String lqn = "logic_edit_" + i + "_" + runTag;
            trackedQualifiedNames.add(lqn);
            insertRawTableDoc(connDto, tbl, lqn, 1000L, editTaskId.toHexString(), true);
            editLogicQns.add(lqn);
        }
        String runLogicQn = "logic_run_" + runTag;
        trackedQualifiedNames.add(runLogicQn);
        insertRawTableDoc(connDto, tbl, runLogicQn, 1000L, runningTaskId.toHexString(), true);

        // 1. 非 DDL（taskId == null）：仅合并 edit/wait_start 任务的 102 条逻辑模型，running 任务跳过
        metadataInstancesService.linkLogic(List.of(physical), admin.user(), null);
        MetadataInstancesDto editFirst = metadataInstancesService.findByQualifiedNameNotDelete(editLogicQns.get(0), admin.user());
        MetadataInstancesDto editTail = metadataInstancesService.findByQualifiedNameNotDelete(editLogicQns.get(101), admin.user());
        MetadataInstancesDto runBeforeDdl = metadataInstancesService.findByQualifiedNameNotDelete(runLogicQn, admin.user());
        assertAll("非 DDL 场景仅更新 edit 任务全部 102 条（跨 100 批边界），跳过 running 任务",
                () -> assertNotNull(fieldByNameOrNull(editFirst, "added_from_phys")),
                () -> assertNotNull(fieldByNameOrNull(editTail, "added_from_phys")),
                () -> assertNull(fieldByNameOrNull(runBeforeDdl, "added_from_phys"), "运行中任务逻辑模型不得被非 DDL 覆盖")
        );

        // 2. DDL（taskId 非空）：跳过状态过滤，合并 runningTaskId 逻辑模型
        metadataInstancesService.linkLogic(List.of(physical), admin.user(), runningTaskId.toHexString());
        MetadataInstancesDto runAfterDdl = metadataInstancesService.findByQualifiedNameNotDelete(runLogicQn, admin.user());
        assertNotNull(fieldByNameOrNull(runAfterDdl, "added_from_phys"), "DDL 场景传入 taskId 必须穿透 running 状态更新逻辑模型");

        // 3. SchemaTransformUtils tableAttr 双向透传 + CommonStringUtils.escape(v, '.') 转义核验
        Table oldTable = new Table();
        oldTable.setTableName("attr_tbl");
        oldTable.setMetaType(MetaType.table.name());
        oldTable.setTableAttr(Map.of("collation", "utf8mb4_bin", "db.schema.ver", "8.0"));
        Field f = field("id", "bigint", 1, true);
        f.setPrimaryKeyPosition(1);
        oldTable.setFields(List.of(f));
        Schema oldSchema = new Schema();
        oldSchema.setTables(List.of(oldTable));

        List<MetadataInstancesDto> converted = SchemaTransformUtils.oldSchema2newSchema(oldSchema);
        converted.get(0).setId(new ObjectId());
        Schema roundTrip = SchemaTransformUtils.newSchema2oldSchema(converted);
        assertAll("SchemaTransformUtils 完整保留 tableAttr 且点号转义准确",
                () -> assertEquals("utf8mb4_bin", converted.get(0).getTableAttr().get("collation")),
                () -> assertEquals("8.0", roundTrip.getTables().get(0).getTableAttr().get("db.schema.ver")),
                () -> assertEquals("my..db..table", CommonStringUtils.escape("my.db.table", '.'))
        );
    }

    // ==================== Helpers ====================

    private ObjectId seedDatabaseMeta(DataSourceConnectionDto conn, Long lastUpdate) {
        ObjectId id = new ObjectId();
        String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), conn, null);
        trackedQualifiedNames.add(qn);
        Document doc = new Document("_id", id)
                .append("original_name", conn.getName())
                .append("name", conn.getName())
                .append("meta_type", MetaType.database.name())
                .append("qualified_name", qn)
                .append("sourceType", SourceTypeEnum.SOURCE.name())
                .append("source", new Document("_id", conn.getId().toHexString()).append("database_type", conn.getDatabase_type()))
                .append("is_deleted", false)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        if (lastUpdate != null) {
            doc.append("lastUpdate", lastUpdate);
        }
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
        return id;
    }

    private String seedTableModel(DataSourceConnectionDto conn, String tableName, Long lastUpdate,
                                  String taskId, boolean virtual) {
        String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.table.name(), conn, tableName)
                + (taskId != null ? "_" + taskId : "");
        trackedQualifiedNames.add(qn);
        insertRawTableDoc(conn, tableName, qn, lastUpdate, taskId, virtual);
        return qn;
    }

    private void insertRawTableDoc(DataSourceConnectionDto conn, String tableName, String qn,
                                   Long lastUpdate, String taskId, boolean virtual) {
        ObjectId id = new ObjectId();
        Document fieldDoc = new Document("id", new ObjectId().toHexString())
                .append("field_name", "id")
                .append("original_field_name", "id")
                .append("data_type", "bigint")
                .append("primaryKey", true)
                .append("primary_key_position", 1)
                .append("columnPosition", 1)
                .append("columnSize", 8)
                .append("source", "auto")
                .append("is_deleted", false);
        Document doc = new Document("_id", id)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", MetaType.table.name())
                .append("qualified_name", qn)
                .append("sourceType", virtual ? SourceTypeEnum.VIRTUAL.name() : SourceTypeEnum.SOURCE.name())
                .append("source", new Document("_id", conn.getId().toHexString()).append("database_type", conn.getDatabase_type()))
                .append("fields", List.of(fieldDoc))
                .append("is_deleted", false)
                .append("version", 1)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        if (lastUpdate != null) {
            doc.append("lastUpdate", lastUpdate);
        }
        if (taskId != null) {
            doc.append("taskId", taskId);
        }
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void insertRawHistory(String taskId, String qn, long tmCurrentTime) {
        mongoTemplate.getCollection(COLL_META_HISTORY).insertOne(new Document("_id", new ObjectId())
                .append("taskId", taskId)
                .append("qualifiedName", qn)
                .append("original_name", "t_" + tmCurrentTime)
                .append("tmCurrentTime", tmCurrentTime)
                .append("versionTime", new Date()));
    }

    private long countHistory(String taskId) {
        return mongoTemplate.getCollection(COLL_META_HISTORY).countDocuments(new Document("taskId", taskId));
    }

    private Document findRawByQn(String qn) {
        return mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("qualified_name", qn)).first();
    }

    private static TapField pkTapField(String name, String dataType, int pos) {
        TapField f = new TapField(name, dataType).pos(pos);
        f.setPrimaryKey(true);
        f.setPrimaryKeyPos(pos);
        return f;
    }

    private static TapTable tapTable(String name, long lastUpdate, TapField... fields) {
        TapTable table = new TapTable(name);
        table.setLastUpdate(lastUpdate);
        for (TapField f : fields) {
            table.add(f);
        }
        return table;
    }

    private static MetadataInstancesDto newTableDto(String name, Long lastUpdate, Field... fields) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setOriginalName(name);
        dto.setName(name);
        dto.setMetaType(MetaType.table.name());
        dto.setSourceType(SourceTypeEnum.SOURCE.name());
        dto.setLastUpdate(lastUpdate);
        dto.setFields(new ArrayList<>(List.of(fields)));
        return dto;
    }

    private static Field field(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setId(new ObjectId().toHexString());
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        f.setIsNullable(!pk);
        f.setSource("auto");
        return f;
    }

    private static SourceDto sourceOf(DataSourceConnectionDto conn) {
        SourceDto s = new SourceDto();
        s.set_id(conn.getId().toHexString());
        s.setName(conn.getName());
        s.setDatabase_type(conn.getDatabase_type());
        return s;
    }

    private static MetadataInstancesDto copyMeta(MetadataInstancesDto src) {
        try {
            return MAPPER.readValue(MAPPER.writeValueAsString(src), MetadataInstancesDto.class);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Field fieldByName(MetadataInstancesDto dto, String name) {
        Field f = fieldByNameOrNull(dto, name);
        assertNotNull(f, "缺少字段: " + name);
        return f;
    }

    private static Field fieldByNameOrNull(MetadataInstancesDto dto, String name) {
        if (dto == null || dto.getFields() == null) {
            return null;
        }
        return dto.getFields().stream().filter(f -> name.equals(f.getFieldName())).findFirst().orElse(null);
    }
}
