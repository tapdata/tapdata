package com.tapdata.tm.metadatainstance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.FieldPostion;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DifferenceField;
import com.tapdata.tm.commons.schema.DifferenceTypeEnum;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesCompareDto;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.SchemaUtils;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.metadataInstancesCompare.param.MetadataInstancesApplyParam;
import com.tapdata.tm.metadatainstance.dto.MigrateResetTableDto;
import com.tapdata.tm.metadatainstance.dto.MigrateTableInfoDto;
import com.tapdata.tm.metadatainstance.service.MetaMigrateService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesCompareServiceImpl;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.metadatainstance.vo.MetadataInstancesCompareResult;
import io.tapdata.entity.schema.type.TapBinary;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-07.3（tapdata/tapdata-baseit#39，PR 必跑，18 条原子用例）：
 * 目标模型比对 6 类差异、Apply/撤销规则、失效清理、缓存重算矩阵、targetSchemaDetection 与迁移表默认值/物理列序契约。
 */
@Tag("tm-l1")
@DisplayName("TM-07.3 目标模型比对 6 类差异、Apply/撤销规则与物理列序契约（L1 真 Mongo，PR 必跑）")
class MetadataTargetCompareAndMigrateMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_COMPARE = "MetadataInstancesCompare";

    @Autowired
    private MetadataInstancesCompareServiceImpl compareService;

    @Autowired
    private MetadataInstancesServiceImpl metadataInstancesService;

    @Autowired
    private DataSourceServiceImpl dataSourceService;

    @Autowired
    private MetaMigrateService metaMigrateService;

    private String runTag;
    private MultiTenantAuthFixture.Identity admin;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private DataSourceConnectionDto tgtConnDto;
    private final List<String> trackedNodeIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        runTag = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        admin = auth.admin("tm073-" + runTag);
        String dbType = "ItMysql073_" + runTag;
        seed.seedDatabaseType("pdk-073-" + runTag, "hash-073-" + runTag, dbType, "{}");
        srcConnId = seed.seedConnection("src-073-" + runTag, dbType, "hash-073-" + runTag, Map.of("database", "src_" + runTag), admin.user());
        tgtConnId = seed.seedConnection("tgt-073-" + runTag, dbType, "hash-073-" + runTag, Map.of("database", "tgt_" + runTag), admin.user());
        tgtConnDto = dataSourceService.findById(tgtConnId);
        seedDatabaseMeta(tgtConnDto, 10_000L);
    }

    @AfterEach
    void cleanupCompareCollection() {
        if (!trackedNodeIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_COMPARE)
                    .deleteMany(new Document("nodeId", new Document("$in", trackedNodeIds)));
            trackedNodeIds.clear();
        }
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .deleteMany(new Document("source._id", new Document("$in", List.of(srcConnId.toHexString(), tgtConnId.toHexString()))));
    }

    // ==================== TM-05-04 ====================

    @Test
    @DisplayName("TM-05-04 目标模型比对全 6 类差异精准分类与多表一次全比对完整报告")
    void tm05_04_allSixDifferenceTypesAndMultiTableFullCompare() {
        String tgtNodeId = trackNode("tgt-all6-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("tbl_a", "tbl_b"), false, false, List.of(), null);

        // 表 A：包含全部 6 类差异（Missing / Additional / Different / Precision / CannotWrite / PrimaryKeyInconsistency）
        Field missingSrc = strField("col_missing", "varchar(32)", 1, false);
        Field diffSrc = numField("col_diff", "bigint", 2, false);
        Field precSrc = strField("col_prec", "varchar(32)", 3, false);
        Field cwSrc = cannotWriteField("col_rowversion", "timestamp", 4);
        Field pkSrc = numField("col_pk_mismatch", "int", 5, true);

        Field addTgt = strField("col_additional", "varchar(64)", 1, false);
        Field diffTgt = strField("col_diff", "varchar(64)", 2, false);
        Field precTgt = strField("col_prec", "varchar(128)", 3, false);
        Field cwTgt = cannotWriteField("col_rowversion", "rowversion", 4);
        Field pkTgt = numField("col_pk_mismatch", "int", 5, false);

        seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_a",
                List.of(missingSrc, diffSrc, precSrc, cwSrc, pkSrc));
        seedTargetPhysicalModel("tbl_a",
                List.of(addTgt, diffTgt, precTgt, cwTgt, pkTgt));

        // 表 B：包含 1 项 Missing，验证多表一次全比对无漏报
        seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_b",
                List.of(numField("id", "bigint", 1, true), strField("b_only", "varchar(20)", 2, false)));
        seedTargetPhysicalModel("tbl_b",
                List.of(numField("id", "bigint", 1, true)));

        MetadataInstancesCompareResult result = compareService.compareAndGetMetadataInstancesCompareResult(
                tgtNodeId, taskId.toHexString(), admin.user(), false);
        assertNotNull(result);

        MetadataInstancesCompareResult detail = compareService.getMetadataInstancesCompareResult(
                tgtNodeId, taskId.toHexString(), null, 1, 20, null);
        assertEquals(2L, detail.getCompareDtos().getTotal(), "多表一次全比对必须报告全部 2 张冲突表");

        Map<String, MetadataInstancesCompareDto> byTable = detail.getCompareDtos().getItems().stream()
                .collect(Collectors.toMap(MetadataInstancesCompareDto::getTableName, d -> d));
        Map<String, DifferenceTypeEnum> tblADiffMap = byTable.get("tbl_a").getDifferenceFieldList().stream()
                .collect(Collectors.toMap(DifferenceField::getColumnName, DifferenceField::getType));

        assertAll("全 6 类差异精准分类且表 B 同步报出",
                () -> assertEquals(DifferenceTypeEnum.Missing, tblADiffMap.get("col_missing")),
                () -> assertEquals(DifferenceTypeEnum.Additional, tblADiffMap.get("col_additional")),
                () -> assertEquals(DifferenceTypeEnum.Different, tblADiffMap.get("col_diff")),
                () -> assertEquals(DifferenceTypeEnum.Precision, tblADiffMap.get("col_prec")),
                () -> assertEquals(DifferenceTypeEnum.CannotWrite, tblADiffMap.get("col_rowversion")),
                () -> assertEquals(DifferenceTypeEnum.PrimaryKeyInconsistency, tblADiffMap.get("col_pk_mismatch")),
                () -> assertEquals(1, byTable.get("tbl_b").getDifferenceFieldList().size()),
                () -> assertEquals(DifferenceTypeEnum.Missing, byTable.get("tbl_b").getDifferenceFieldList().get(0).getType())
        );
    }

    // ==================== TM-05-05 ====================

    @Test
    @DisplayName("TM-05-05 主键不一致检测（字段名不同 + 复合主键 vs 单主键）与 types=[PrimaryKeyInconsistency] 过滤")
    void tm05_05_primaryKeyInconsistencyNameCompositeAndTypeFilter() throws Exception {
        String tgtNodeId = trackNode("tgt-pk-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("tbl_pk_name", "tbl_pk_comp", "tbl_no_pk_diff"),
                false, false, List.of(), null);

        // 表 1：主键名不同（源 pk_a, 目标 pk_b）
        seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_pk_name",
                List.of(numField("pk_a", "bigint", 1, true), strField("val", "varchar(32)", 2, false)));
        seedTargetPhysicalModel("tbl_pk_name",
                List.of(numField("pk_b", "bigint", 1, true), strField("val", "varchar(32)", 2, false)));

        // 表 2：复合主键 (k1, k2) vs 单主键 (k1)
        seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_pk_comp",
                List.of(numField("k1", "bigint", 1, true), numField("k2", "bigint", 2, true)));
        seedTargetPhysicalModel("tbl_pk_comp",
                List.of(numField("k1", "bigint", 1, true), numField("k2", "bigint", 2, false)));

        // 表 3：普通非主键精度差异，不应被 types=[PrimaryKeyInconsistency] 返回
        seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_no_pk_diff",
                List.of(numField("id", "bigint", 1, true), strField("note", "varchar(16)", 2, false)));
        seedTargetPhysicalModel("tbl_no_pk_diff",
                List.of(numField("id", "bigint", 1, true), strField("note", "varchar(64)", 2, false)));

        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, taskId.toHexString(), admin.user(), false);

        MvcResult res = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/getMetadataInstancesCompareResult")
                                .param("nodeId", tgtNodeId)
                                .param("taskId", taskId.toHexString())
                                .param("types", DifferenceTypeEnum.PrimaryKeyInconsistency.name()), admin.user()))
                .andExpect(status().isOk()).andReturn();
        JsonNode data = MAPPER.readTree(res.getResponse().getContentAsString()).path("data");
        List<String> returnedTables = new ArrayList<>();
        data.path("compareDtos").path("items").forEach(i -> returnedTables.add(i.path("tableName").asText()));
        returnedTables.sort(String::compareTo);

        assertEquals(List.of("tbl_pk_comp", "tbl_pk_name"), returnedTables,
                "types=[PrimaryKeyInconsistency] 应仅返回含主键异常的表，排除纯普通列差异表");
    }

    // ==================== TM-05-06 ====================

    @Test
    @DisplayName("TM-05-06 saveMetadataInstancesCompareApply 自动排除 PrimaryKeyInconsistency 防误抹目标主键")
    void tm05_06_applyAutomaticallyExcludesPrimaryKeyInconsistency() {
        String tgtNodeId = trackNode("tgt-ex-pk-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("tbl_mixed_pk"), false, false, List.of(), null);

        String qn = seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_mixed_pk",
                List.of(numField("id", "bigint", 1, true), strField("drop_missing", "varchar(32)", 2, false)));
        seedTargetPhysicalModel("tbl_mixed_pk",
                List.of(numField("id", "bigint", 1, false)));

        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, taskId.toHexString(), admin.user(), false);
        compareService.saveMetadataInstancesCompareApply(List.of(), admin.user(), true, tgtNodeId);

        MetadataInstancesCompareDto savedApply = compareService.findOne(Query.query(
                Criteria.where("nodeId").is(tgtNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_APPLY)));
        MetadataInstancesDto afterModel = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());

        assertAll("Apply 自动排除 PrimaryKeyInconsistency 仅应用 Missing 且保护主键",
                () -> assertNotNull(savedApply),
                () -> assertTrue(savedApply.getDifferenceFieldList().stream()
                        .noneMatch(d -> d.getType() == DifferenceTypeEnum.PrimaryKeyInconsistency)),
                () -> assertEquals(List.of("drop_missing"),
                        savedApply.getDifferenceFieldList().stream().map(DifferenceField::getColumnName).toList()),
                () -> assertEquals(List.of("id"), afterModel.getFields().stream().map(Field::getFieldName).toList()),
                () -> assertTrue(afterModel.getFields().get(0).getPrimaryKey(), "主键标志不得被误抹除")
        );
    }

    // ==================== TM-05-07 ====================

    @Test
    @DisplayName("TM-05-07 批量应用/排除 Additional & CannotWrite(rowversion)、撤销闭环与 sync 开发任务 Apply 生效")
    void tm05_07_batchApplyUndoAndSyncTaskCompareApply() throws Exception {
        String tgtNodeId = trackNode("tgt-sync-" + runTag);
        ObjectId syncTaskId = seedSyncTaskWithTarget(tgtNodeId, "orders_sync", false, false, List.of());

        String qn = seedDeductionModel(syncTaskId.toHexString(), tgtNodeId, "orders_sync",
                List.of(numField("id", "bigint", 1, true), cannotWriteField("rv_col", "timestamp", 2)));
        seedTargetPhysicalModel("orders_sync",
                List.of(numField("id", "bigint", 1, true),
                        cannotWriteField("rv_col", "rowversion", 2),
                        strField("extra_col", "varchar(64)", 3, false)));

        // sync 任务比对
        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, syncTaskId.toHexString(), admin.user(), false);

        // 空配置撤销应抛 metadatainstances.compare.undo.configuration
        BizException undoEmpty = assertThrows(BizException.class,
                () -> compareService.deleteMetadataInstancesCompareApply(List.of(), admin.user(), true, false, tgtNodeId));
        assertTrue(String.valueOf(undoEmpty.getMessage()).contains("metadatainstances.compare.undo.configuration")
                || "metadatainstances.compare.undo.configuration".equals(undoEmpty.getErrorCode()));

        // REST 全量 Apply：移除 CannotWrite 的 rv_col，新增 Additional 的 extra_col
        mockMvc.perform(asUser(
                        post("/api/MetadataInstances/saveMetadataInstancesCompareApply")
                                .param("all", "true")
                                .param("nodeId", tgtNodeId)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("[]"), admin.user()))
                .andExpect(status().isOk());

        MetadataInstancesDto appliedModel = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        Set<String> appliedNames = appliedModel.getFields().stream().map(Field::getFieldName).collect(Collectors.toSet());
        assertEquals(Set.of("id", "extra_col"), appliedNames, "Apply 后应排除 CannotWrite 并补入 Additional");

        // REST 全量撤销：恢复 rv_col、移除 extra_col
        mockMvc.perform(asUser(
                        delete("/api/MetadataInstances/deleteMetadataInstancesCompareApply")
                                .param("all", "true")
                                .param("nodeId", tgtNodeId)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("[]"), admin.user()))
                .andExpect(status().isOk());

        MetadataInstancesDto undoneModel = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        Set<String> undoneNames = undoneModel.getFields().stream().map(Field::getFieldName).collect(Collectors.toSet());
        assertEquals(Set.of("id", "rv_col"), undoneNames, "全量撤销后必须还原至比对前字段集");
    }

    // ==================== TM-05-08 ====================

    @Test
    @DisplayName("TM-05-08 大小写不敏感表/字段比对不误报 + migrate/saveTable 与 migrate/reset 默认值维护")
    void tm05_08_caseInsensitiveCompareAndMigrateDefaultValueLifecycle() throws Exception {
        // 1. 大小写不敏感比对
        String tgtNodeId = trackNode("tgt-ci-" + runTag);
        ObjectId syncTaskId = seedSyncTaskWithTarget(tgtNodeId, "Orders_Case", true, false, List.of());

        seedDeductionModel(syncTaskId.toHexString(), tgtNodeId, "Orders_Case",
                List.of(numField("Order_Id", "BIGINT", 1, true), strField("User_Name", "VARCHAR(64)", 2, false)));
        seedTargetPhysicalModel("orders_case",
                List.of(numField("order_id", "bigint", 1, true), strField("user_name", "varchar(64)", 2, false)));

        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, syncTaskId.toHexString(), admin.user(), false);
        MetadataInstancesCompareResult detail = compareService.getMetadataInstancesCompareResult(
                tgtNodeId, syncTaskId.toHexString(), null, 1, 20, null);
        assertEquals(0L, detail.getCompareDtos().getTotal(),
                "compareIgnoreCase=true 时大小写不同的表名与列名不得误报 Missing/Additional");

        // 2. migrate/saveTable 与 migrate/reset REST 闭环
        String migTgtNode = trackNode("mig-tgt-" + runTag);
        ObjectId migTaskId = seedMigrateTaskWithTarget(migTgtNode, List.of("tbl_def"), false, false, List.of(), null);
        Field col = strField("status_col", "varchar(16)", 1, false);
        col.setDefaultValue("INIT");
        col.setOriginalDefaultValue("INIT");
        String qn = seedDeductionModel(migTaskId.toHexString(), migTgtNode, "tbl_def", List.of(col));

        MigrateTableInfoDto.Field editField = new MigrateTableInfoDto.Field();
        editField.setFieldName("status_col");
        editField.setDefaultValue("MANUAL_VAL");
        editField.setUseDefaultValue(true);
        MigrateTableInfoDto saveReq = new MigrateTableInfoDto(migTaskId.toHexString(), "tbl_def", migTgtNode, List.of(editField));

        mockMvc.perform(asUser(
                        post("/api/MetadataInstances/migrate/saveTable")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(saveReq)), admin.user()))
                .andExpect(status().isOk());

        MetadataInstancesDto afterSave = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        assertEquals("MANUAL_VAL", afterSave.getFields().get(0).getDefaultValue());
        assertEquals("manual", afterSave.getFields().get(0).getSource());

        MigrateResetTableDto resetReq = new MigrateResetTableDto(migTaskId.toHexString(), migTgtNode);
        mockMvc.perform(asUser(
                        post("/api/MetadataInstances/migrate/reset")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(MAPPER.writeValueAsString(resetReq)), admin.user()))
                .andExpect(status().isOk());

        MetadataInstancesDto afterReset = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        assertEquals("INIT", afterReset.getFields().get(0).getDefaultValue(), "migrate/reset 必须将默认值还原为 originalDefaultValue");
    }

    // ==================== TM-05-09 ====================

    @Test
    @DisplayName("TM-05-09 目标物理列序推演契约：新建遵循推演序 vs 已有目标 fieldsAfter/已有列保序")
    void tm05_09_targetPhysicalColumnOrderNewVsExistingPreservation() {
        // 1. 新建目标（无 fieldsAfter）：遵循上游推演列序 (id, name, extra)
        Schema deduced = new Schema();
        deduced.setOriginalName("orders_order");
        deduced.setAncestorsName("orders_order");
        deduced.setFields(new ArrayList<>(List.of(
                numField("id", "bigint", 1, true),
                strField("name", "varchar(64)", 2, false),
                strField("extra", "varchar(32)", 3, false))));

        TestableDataNode newTargetNode = new TestableDataNode();
        newTargetNode.sortOrder(deduced);
        assertEquals(List.of("id", "name", "extra"),
                deduced.getFields().stream().map(Field::getFieldName).toList(),
                "新建目标无物理列序配置时必须遵循推演列序");

        // 2. 已有目标存在物理列序 (name:1, id:2) 且源端新增列 extra：保留原物理列序并将新增列追加末尾
        TestableDataNode existingTargetNode = new TestableDataNode();
        FieldPostion fp = new FieldPostion();
        fp.setTableName("orders_order");
        FieldPostion.Postion p1 = new FieldPostion.Postion();
        p1.setFieldName("name");
        p1.setColumnPosition(1);
        FieldPostion.Postion p2 = new FieldPostion.Postion();
        p2.setFieldName("id");
        p2.setColumnPosition(2);
        fp.setFields(List.of(p1, p2));
        existingTargetNode.setFieldsAfter(List.of(fp));

        existingTargetNode.sortOrder(deduced);
        assertAll("已有目标必须保持原物理列序且新增列追加末尾",
                () -> assertEquals(List.of("name", "id", "extra"),
                        deduced.getFields().stream().map(Field::getFieldName).toList()),
                () -> assertEquals(1, deduced.getFields().get(0).getColumnPosition()),
                () -> assertEquals(2, deduced.getFields().get(1).getColumnPosition())
        );
    }

    // ==================== TM-07.3-01 ====================

    @Test
    @DisplayName("TM-07.3-01 SchemaUtils#compareSchema 单列优先级契约(isPrimaryKey=true 透传)与单侧 primaryKey==null 漏报缺陷")
    void tm07_3_01_compareSchemaPriorityMaskingAndNullPrimaryKeyMiss() {
        MetadataInstancesDto src = new MetadataInstancesDto();
        Field srcPkDiff = strField("pk_with_prec", "varchar(32)", 1, true);
        Field srcNullPk = numField("pk_null_side", "bigint", 2, true);
        src.setFields(List.of(srcPkDiff, srcNullPk));

        MetadataInstancesDto tgt = new MetadataInstancesDto();
        Field tgtPkDiff = strField("pk_with_prec", "varchar(64)", 1, false);
        Field tgtNullPk = numField("pk_null_side", "bigint", 2, false);
        tgtNullPk.setPrimaryKey(null);
        tgt.setFields(List.of(tgtPkDiff, tgtNullPk));

        List<DifferenceField> diffs = SchemaUtils.compareSchema(src, tgt, false);
        List<DifferenceField> pkWithPrecDiffs = diffs.stream()
                .filter(d -> "pk_with_prec".equals(d.getColumnName()))
                .toList();
        List<DifferenceTypeEnum> nullSideTypes = diffs.stream()
                .filter(d -> "pk_null_side".equals(d.getColumnName()))
                .map(DifferenceField::getType).toList();

        // 正向产品契约：每列仅产出 1 条高优先级 DifferenceField，且通过 isPrimaryKey=true 供下游主键异常视图检索
        assertAll("单列唯一 DifferenceField 优先级契约与 isPrimaryKey 标记保真",
                () -> assertEquals(1, pkWithPrecDiffs.size()),
                () -> assertEquals(DifferenceTypeEnum.Precision, pkWithPrecDiffs.get(0).getType()),
                () -> assertTrue(Boolean.TRUE.equals(pkWithPrecDiffs.get(0).getIsPrimaryKey()),
                        "主键列命中 Precision 时必须标记 isPrimaryKey=true")
        );

        // 真实生产缺陷：L402 要求双方 primaryKey 均非 null，单侧 primaryKey==null 对 true 静默漏报
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#39/TM-DEF-TBD-5C-10",
                "SchemaUtils#compareSchema L402 要求双方 primaryKey 均非 null，单侧 primaryKey==null 对 true 静默漏报",
                "单侧 primaryKey==null 对 true 静默漏报",
                () -> assertTrue(nullSideTypes.contains(DifferenceTypeEnum.PrimaryKeyInconsistency),
                        "单侧 primaryKey==null 对 true 静默漏报，实际=" + nullSideTypes));
    }

    // ==================== TM-07.3-02 ====================

    @Test
    @DisplayName("TM-07.3-02 SchemaUtils#compareSchema 非法 JSON tapType 触发 catch 源/目标写反并抹除 CannotWrite 缺陷")
    void tm07_3_02_compareSchemaCatchSwapsSourceAndTargetTapType() {
        // 目标字段带有效 cannotWrite=true (TapBinary)，先在 try 块成功解析为 targetTapType；
        // 源字段 tapType 为空串触发 getClassByJson 异常进入 catch，
        // L389 把 sourceField.getTapType() 写反赋给 targetTapType 并覆写为 null，导致 CannotWrite 静默丢失
        MetadataInstancesDto src = new MetadataInstancesDto();
        Field srcField = strField("rv_col", "rowversion", 1, false);
        srcField.setTapType("");
        src.setFields(List.of(srcField));

        MetadataInstancesDto tgt = new MetadataInstancesDto();
        Field tgtField = cannotWriteField("rv_col", "rowversion", 1);
        tgt.setFields(List.of(tgtField));

        List<DifferenceField> diffs = SchemaUtils.compareSchema(src, tgt, false);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#39/TM-DEF-TBD-5C-11",
                "SchemaUtils#compareSchema L388-395 catch 源/目标写反且覆写已解析的 targetTapType 致 CannotWrite 静默丢失",
                "目标字段为 cannotWrite=true，不得因 catch 写反覆写而漏报 CannotWrite",
                () -> assertTrue(diffs.stream().anyMatch(d -> d.getType() == DifferenceTypeEnum.CannotWrite),
                        "目标字段为 cannotWrite=true，不得因 catch 写反覆写而漏报 CannotWrite，实际=" + diffs));
    }

    // ==================== TM-07.3-03 ====================

    @Test
    @DisplayName("TM-07.3-03 saveMetadataInstancesCompareApply(all=false) 增量部分应用与既有 TYPE_APPLY 合并")
    void tm07_3_03_partialApplyMergesWithExistingApplyDtos() {
        String tgtNodeId = trackNode("tgt-partial-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("tbl_part"), false, false, List.of(), null);

        String qn = seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_part",
                List.of(numField("id", "bigint", 1, true),
                        strField("col_a", "varchar(16)", 2, false),
                        strField("col_b", "varchar(16)", 3, false)));
        seedTargetPhysicalModel("tbl_part",
                List.of(numField("id", "bigint", 1, true),
                        strField("col_a", "varchar(64)", 2, false),
                        strField("col_b", "varchar(128)", 3, false)));

        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, taskId.toHexString(), admin.user(), false);

        // 第一次仅应用 col_a
        MetadataInstancesApplyParam pA = new MetadataInstancesApplyParam();
        pA.setQualifiedName(qn);
        pA.setFieldNames(List.of("col_a"));
        compareService.saveMetadataInstancesCompareApply(List.of(pA), admin.user(), false, tgtNodeId);

        // 第二次仅应用 col_b
        MetadataInstancesApplyParam pB = new MetadataInstancesApplyParam();
        pB.setQualifiedName(qn);
        pB.setFieldNames(List.of("col_b"));
        compareService.saveMetadataInstancesCompareApply(List.of(pB), admin.user(), false, tgtNodeId);

        List<MetadataInstancesCompareDto> applies = compareService.findAll(Query.query(
                Criteria.where("nodeId").is(tgtNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_APPLY)));
        MetadataInstancesDto afterModel = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        Map<String, Field> fieldMap = afterModel.getFields().stream().collect(Collectors.toMap(Field::getFieldName, f -> f));

        assertAll("两次增量部分应用合并保留 col_a 与 col_b 且无重复文档，模型回写生效",
                () -> assertEquals(1, applies.size()),
                () -> assertEquals(Set.of("col_a", "col_b"),
                        applies.get(0).getDifferenceFieldList().stream().map(DifferenceField::getColumnName).collect(Collectors.toSet())),
                () -> assertEquals(2, applies.get(0).getDifferenceFieldList().size()),
                () -> assertEquals("varchar(64)", fieldMap.get("col_a").getDataType()),
                () -> assertEquals("varchar(128)", fieldMap.get("col_b").getDataType())
        );
    }

    // ==================== TM-07.3-04 ====================

    @Test
    @DisplayName("TM-07.3-04 saveMetadataInstancesCompareApply(all=true) 全量覆写、空差异表过滤与幂等空返")
    void tm07_3_04_saveAllApplyOverwriteEmptyFilterAndNoopGuard() {
        String tgtNodeId = trackNode("tgt-all-" + runTag);
        // 1. 无非空 TYPE_COMPARE 时直接返回，不误删既有 TYPE_APPLY
        MetadataInstancesCompareDto preExistingApply = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoApply(
                tgtNodeId, "keep_tbl", "qn.keep." + runTag,
                List.of(DifferenceField.buildMissingField("c1", strField("c1", "varchar(10)", 1, false))));
        compareService.save(List.of(preExistingApply), admin.user());
        MetadataInstancesCompareDto emptyCompare = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoCompare(
                "t1", tgtNodeId, "empty_diff_tbl", "qn.empty." + runTag, new ArrayList<>());
        compareService.save(List.of(emptyCompare), admin.user());

        compareService.saveMetadataInstancesCompareApply(List.of(), admin.user(), true, tgtNodeId);
        List<MetadataInstancesCompareDto> afterEmptyGuard = compareService.findAll(Query.query(
                Criteria.where("nodeId").is(tgtNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_APPLY)));
        assertEquals(1, afterEmptyGuard.size(), "无非空差异表时不得误删既有 TYPE_APPLY");

        // 2. 插入非空差异表后再全量 Apply：删旧建新且排除空差异表
        String qnReal = seedDeductionModel("t1", tgtNodeId, "real_diff_tbl",
                List.of(numField("id", "bigint", 1, true), strField("drop_col", "varchar(10)", 2, false)));
        MetadataInstancesCompareDto realCompare = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoCompare(
                "t1", tgtNodeId, "real_diff_tbl", qnReal,
                List.of(DifferenceField.buildMissingField("drop_col", strField("drop_col", "varchar(10)", 2, false))));
        compareService.save(List.of(realCompare), admin.user());

        compareService.saveMetadataInstancesCompareApply(List.of(), admin.user(), true, tgtNodeId);
        List<MetadataInstancesCompareDto> afterReal = compareService.findAll(Query.query(
                Criteria.where("nodeId").is(tgtNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_APPLY)));
        assertEquals(1, afterReal.size());
        assertEquals("real_diff_tbl", afterReal.get(0).getTableName(), "空差异表必须被 ne([]) 排除，旧 Apply 被覆写");
    }

    // ==================== TM-07.3-05 ====================

    @Test
    @DisplayName("TM-07.3-05 deleteMetadataInstancesCompareApply(all=false) 单字段撤销、整表撤销与无配置报错")
    void tm07_3_05_partialUndoSingleFieldFullTableAndMissingConfigError() {
        String tgtNodeId = trackNode("tgt-undo-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("tbl_undo"), false, false, List.of(), null);

        String qn = seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_undo",
                List.of(numField("id", "bigint", 1, true),
                        strField("col_a", "varchar(16)", 2, false),
                        strField("col_b", "varchar(16)", 3, false)));
        seedTargetPhysicalModel("tbl_undo",
                List.of(numField("id", "bigint", 1, true),
                        strField("col_a", "varchar(64)", 2, false),
                        strField("col_b", "varchar(128)", 3, false)));

        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, taskId.toHexString(), admin.user(), false);
        compareService.saveMetadataInstancesCompareApply(List.of(), admin.user(), true, tgtNodeId);

        // 1. 单字段撤销 col_a：保留 col_b 且仅恢复 col_a
        MetadataInstancesApplyParam undoA = new MetadataInstancesApplyParam();
        undoA.setQualifiedName(qn);
        undoA.setFieldNames(List.of("col_a"));
        compareService.deleteMetadataInstancesCompareApply(List.of(undoA), admin.user(), false, false, tgtNodeId);

        MetadataInstancesDto afterUndoA = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        Map<String, Field> mapAfterA = afterUndoA.getFields().stream().collect(Collectors.toMap(Field::getFieldName, f -> f));
        MetadataInstancesCompareDto remainApply = compareService.findOne(Query.query(
                Criteria.where("nodeId").is(tgtNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_APPLY)));
        assertAll("单字段撤销仅恢复 col_a 并保留 col_b",
                () -> assertEquals("varchar(16)", mapAfterA.get("col_a").getDataType()),
                () -> assertEquals("varchar(128)", mapAfterA.get("col_b").getDataType()),
                () -> assertEquals(List.of("col_b"),
                        remainApply.getDifferenceFieldList().stream().map(DifferenceField::getColumnName).toList())
        );

        // 2. 空 fieldNames 整表撤销
        MetadataInstancesApplyParam undoTable = new MetadataInstancesApplyParam();
        undoTable.setQualifiedName(qn);
        undoTable.setFieldNames(List.of());
        compareService.deleteMetadataInstancesCompareApply(List.of(undoTable), admin.user(), false, false, tgtNodeId);

        MetadataInstancesDto afterUndoAll = metadataInstancesService.findByQualifiedNameNotDelete(qn, admin.user());
        assertEquals("varchar(16)", afterUndoAll.getFields().stream()
                .filter(f -> "col_b".equals(f.getFieldName())).findFirst().orElseThrow().getDataType());

        // 3. 已无 TYPE_APPLY 再撤销抛 metadatainstances.compare.undo.configuration
        BizException ex = assertThrows(BizException.class,
                () -> compareService.deleteMetadataInstancesCompareApply(List.of(undoTable), admin.user(), false, false, tgtNodeId));
        assertTrue(String.valueOf(ex.getMessage()).contains("metadatainstances.compare.undo.configuration")
                || "metadatainstances.compare.undo.configuration".equals(ex.getErrorCode()));
    }

    // ==================== TM-07.3-06 ====================

    @Test
    @DisplayName("TM-07.3-06 deleteMetadataInstancesCompareApply(all=true, invalid=true) 精准清理 4 类失效配置保留有效配置")
    void tm07_3_06_deleteInvalidApplyFourInvalidScenariosAndKeepValid() {
        String tgtNodeId = trackNode("tgt-inv-" + runTag);
        Field validSrc = strField("valid_col", "varchar(16)", 1, false);
        Field validTgt = strField("valid_col", "varchar(64)", 1, false);
        Field typeChgSrc = strField("type_chg_col", "varchar(16)", 2, false);
        Field typeChgTgt = numField("type_chg_col", "bigint", 2, false);
        Field fieldChgSrc = strField("field_chg_col", "varchar(16)", 3, false);
        Field fieldChgTgtOld = strField("field_chg_col", "varchar(64)", 3, false);
        Field fieldChgTgtNew = strField("field_chg_col", "varchar(256)", 3, false);

        // 当前 TYPE_COMPARE：tbl_alive 含 valid_col(Precision), type_chg_col(Different), field_chg_col(Precision 256)
        // tbl_gone 已不在 compare 中；gone_col 已不在 tbl_alive 中
        MetadataInstancesCompareDto cmpAlive = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoCompare(
                "t-inv", tgtNodeId, "tbl_alive", "qn.alive." + runTag,
                List.of(DifferenceField.buildPrecisionField("valid_col", validSrc, validTgt),
                        DifferenceField.buildDifferentField("type_chg_col", typeChgSrc, typeChgTgt),
                        DifferenceField.buildPrecisionField("field_chg_col", fieldChgSrc, fieldChgTgtNew)));
        compareService.save(List.of(cmpAlive), admin.user());

        // TYPE_APPLY：包含 4 类失效 + 1 条有效
        MetadataInstancesCompareDto applyGoneTable = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoApply(
                tgtNodeId, "tbl_gone", "qn.gone." + runTag,
                List.of(DifferenceField.buildMissingField("x", strField("x", "varchar(10)", 1, false))));
        MetadataInstancesCompareDto applyMixed = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoApply(
                tgtNodeId, "tbl_alive", "qn.alive." + runTag,
                List.of(DifferenceField.buildPrecisionField("valid_col", validSrc, validTgt),
                        DifferenceField.buildMissingField("gone_col", strField("gone_col", "varchar(10)", 4, false)),
                        DifferenceField.buildPrecisionField("type_chg_col", typeChgSrc, typeChgTgt),
                        DifferenceField.buildPrecisionField("field_chg_col", fieldChgSrc, fieldChgTgtOld)));
        compareService.save(List.of(applyGoneTable, applyMixed), admin.user());

        compareService.deleteMetadataInstancesCompareApply(null, admin.user(), true, true, tgtNodeId);

        List<MetadataInstancesCompareDto> remains = compareService.findAll(Query.query(
                Criteria.where("nodeId").is(tgtNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_APPLY)));
        assertEquals(1, remains.size(), "消失的表 tbl_gone 的 Apply 应被彻底删除");
        assertEquals("tbl_alive", remains.get(0).getTableName());
        assertEquals(List.of("valid_col"),
                remains.get(0).getDifferenceFieldList().stream().map(DifferenceField::getColumnName).toList(),
                "3 类字段失效配置应被清除，仅保留有效字段 valid_col");

        // 写入 DONE 状态，验证 valid_col 标记 applyType=manual
        MetadataInstancesCompareDto statusDone = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoStatus(tgtNodeId);
        statusDone.setStatus(MetadataInstancesCompareDto.STATUS_DONE);
        compareService.save(List.of(statusDone), admin.user());
        MetadataInstancesCompareResult res = compareService.getMetadataInstancesCompareResult(
                tgtNodeId, null, null, 1, 20, null);
        DifferenceField validResult = res.getCompareDtos().getItems().get(0).getDifferenceFieldList().stream()
                .filter(d -> "valid_col".equals(d.getColumnName())).findFirst().orElseThrow();
        assertEquals(DifferenceField.APPLY_TYPE_MANUAL, validResult.getApplyType());
    }

    // ==================== TM-07.3-07 ====================

    @Test
    @DisplayName("TM-07.3-07 DifferenceField#equals 对 PrimaryKeyInconsistency 恒返 false 的失效判定与去重行为")
    void tm07_3_07_differenceFieldEqualsForPrimaryKeyInconsistency() {
        Field srcPk = numField("id", "bigint", 1, true);
        Field tgtPk = numField("id", "bigint", 1, false);
        DifferenceField pkDiff1 = DifferenceField.buildPrimaryKeyInconsistencyField("id", srcPk, tgtPk);
        DifferenceField pkDiff2 = DifferenceField.buildPrimaryKeyInconsistencyField("id", srcPk, tgtPk);

        assertFalse(pkDiff1.equals(pkDiff2), "当前源码 L74 走 default -> false");

        String tgtNodeId = trackNode("tgt-pkeq-" + runTag);
        String qn = "qn.pkeq." + runTag;
        compareService.save(List.of(
                MetadataInstancesCompareDto.createMetadataInstancesCompareDtoCompare("t1", tgtNodeId, "tbl_pkeq", qn, List.of(pkDiff1)),
                MetadataInstancesCompareDto.createMetadataInstancesCompareDtoApply(tgtNodeId, "tbl_pkeq", qn, List.of(pkDiff2))),
                admin.user());

        // getMetadataInstancesComparesByType 使用 HashSet 合并时不会按值去重（两份均进入集合）
        Map<String, List<DifferenceField>> merged = compareService.getMetadataInstancesComparesByType(
                tgtNodeId, List.of(DifferenceTypeEnum.PrimaryKeyInconsistency.name()));
        assertEquals(2, merged.get(qn).size(), "因 equals 恒返 false，HashSet 合并保留 2 条未去重");

        // getMetadataInstancesCompareResult 中该 PK 差异不会被置 manual，反而被列入 invalidApplyDtos
        MetadataInstancesCompareDto done = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoStatus(tgtNodeId);
        done.setStatus(MetadataInstancesCompareDto.STATUS_DONE);
        compareService.save(List.of(done), admin.user());
        MetadataInstancesCompareResult res = compareService.getMetadataInstancesCompareResult(tgtNodeId, null, null, 1, 20, null);
        assertNull(res.getCompareDtos().getItems().get(0).getDifferenceFieldList().get(0).getApplyType());
        assertEquals(1, res.getInvalidApplyDtos().size());
    }

    // ==================== TM-07.3-08 ====================

    @Test
    @DisplayName("TM-07.3-08 compareAndGetMetadataInstancesCompareResult 缓存命中、重算触发矩阵与 schema-free 跳过")
    void tm07_3_08_compareCacheHitRecomputeMatrixAndSchemaFreeSkip() {
        // 1. schema-free 连接标签直接跳过返空对象
        String freeNodeId = trackNode("tgt-free-" + runTag);
        ObjectId freeTaskId = seedMigrateTaskWithTarget(freeNodeId, List.of("tbl_free"),
                false, false, List.of(), Map.of("connectionTags", List.of("schema-free")));
        seedDeductionModel(freeTaskId.toHexString(), freeNodeId, "tbl_free", List.of(numField("id", "bigint", 1, true)));
        MetadataInstancesCompareResult freeRes = compareService.compareAndGetMetadataInstancesCompareResult(
                freeNodeId, freeTaskId.toHexString(), admin.user(), false);
        assertNull(freeRes.getFinishTime(), "schema-free 节点应跳过比对返回空结果");

        // 2. 首次无 TYPE_STATUS 触发重算
        String nodeId = trackNode("tgt-cache-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(nodeId, List.of("tbl_c1"), false, false, List.of(), null);
        seedDeductionModel(taskId.toHexString(), nodeId, "tbl_c1",
                List.of(numField("id", "bigint", 1, true), strField("c1", "varchar(16)", 2, false)));
        seedTargetPhysicalModel("tbl_c1",
                List.of(numField("id", "bigint", 1, true), strField("c1", "varchar(32)", 2, false)));

        compareService.compareAndGetMetadataInstancesCompareResult(nodeId, taskId.toHexString(), admin.user(), false);
        MetadataInstancesCompareDto status1 = findStatus(nodeId);
        assertEquals(MetadataInstancesCompareDto.STATUS_DONE, status1.getStatus());

        // 3. 均未变化 -> 走缓存 buildExistingComparisonResult，不覆盖 TYPE_STATUS.lastUpdAt 且不读最新目标表改动
        Date firstUpd = status1.getLastUpdAt();
        MetadataInstancesCompareResult cached = compareService.compareAndGetMetadataInstancesCompareResult(
                nodeId, taskId.toHexString(), admin.user(), false);
        assertEquals(firstUpd, cached.getFinishTime(), "无变化时必须命中缓存不重算");

        // 4. targetSchemaLoadTime 推进 -> 触发重算
        updateDatabaseLastUpdate(tgtConnDto, 20_000L);
        compareService.compareAndGetMetadataInstancesCompareResult(nodeId, taskId.toHexString(), admin.user(), false);
        assertEquals(20_000L, findStatus(nodeId).getTargetSchemaLoadTime().getTime(), "targetSchemaLoadTime 推进必须触发重算");

        // 5. 推演表数量变化 -> 触发重算
        seedDeductionModel(taskId.toHexString(), nodeId, "tbl_c2",
                List.of(numField("id", "bigint", 1, true), strField("only_src", "varchar(10)", 2, false)));
        seedTargetPhysicalModel("tbl_c2", List.of(numField("id", "bigint", 1, true)));
        compareService.compareAndGetMetadataInstancesCompareResult(nodeId, taskId.toHexString(), admin.user(), false);
        long compareCount = compareService.count(Query.query(
                Criteria.where("nodeId").is(nodeId).and("type").is(MetadataInstancesCompareDto.TYPE_COMPARE)));
        assertEquals(2L, compareCount, "推演表数量变化必须触发重算生成 2 张表比对记录");
    }

    // ==================== TM-07.3-09 ====================

    @Test
    @DisplayName("TM-07.3-09 getMetadataInstancesCompareResult tableFilter/分页、applyRules 自动应用防撤销与 PK 计数")
    void tm07_3_09_tableFilterPagingAutoApplyRulesAndPkCounting() {
        String tgtNodeId = trackNode("tgt-rules-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("Alpha_Orders", "Beta_Users"),
                false, true, List.of(DifferenceTypeEnum.Precision.name()), null);

        String qnAlpha = seedDeductionModel(taskId.toHexString(), tgtNodeId, "Alpha_Orders",
                List.of(numField("id", "bigint", 1, true), strField("code", "varchar(16)", 2, false)));
        seedTargetPhysicalModel("Alpha_Orders",
                List.of(numField("id", "int", 1, true), strField("code", "varchar(64)", 2, false)));

        seedDeductionModel(taskId.toHexString(), tgtNodeId, "Beta_Users",
                List.of(numField("id", "bigint", 1, true), strField("bio", "varchar(10)", 2, false)));
        seedTargetPhysicalModel("Beta_Users",
                List.of(numField("id", "bigint", 1, true)));

        compareService.compareAndGetMetadataInstancesCompareResult(tgtNodeId, taskId.toHexString(), admin.user(), false);

        // 1. tableFilter 大小写不敏感正则过滤
        MetadataInstancesCompareResult filtered = compareService.getMetadataInstancesCompareResult(
                tgtNodeId, taskId.toHexString(), "alpha_.*", 1, 10, null);
        assertEquals(1, filtered.getCompareDtos().getItems().size());
        assertEquals("Alpha_Orders", filtered.getCompareDtos().getItems().get(0).getTableName());

        // 2. applyRules=[Precision] 标记 applyType=auto，且 isPrimaryKey=true 的非 PK 差异同步计入 PrimaryKeyInconsistency 计数
        MetadataInstancesCompareResult full = compareService.getMetadataInstancesCompareResult(
                tgtNodeId, taskId.toHexString(), null, 1, 10, null);
        MetadataInstancesCompareDto alphaDto = full.getCompareDtos().getItems().stream()
                .filter(d -> "Alpha_Orders".equals(d.getTableName())).findFirst().orElseThrow();
        DifferenceField codeDiff = alphaDto.getDifferenceFieldList().stream()
                .filter(d -> "code".equals(d.getColumnName())).findFirst().orElseThrow();
        assertAll("applyRules 标记 auto 且 isPrimaryKey 非 PK 差异计入 PrimaryKeyInconsistency 统计",
                () -> assertEquals(DifferenceField.APPLY_TYPE_AUTO, codeDiff.getApplyType()),
                () -> assertTrue(full.getDifferentFieldNumberMap().getOrDefault(DifferenceTypeEnum.PrimaryKeyInconsistency.name(), 0) >= 1,
                        "isPrimaryKey=true 的 Precision 差异必须同步计入 PrimaryKeyInconsistency 计数: " + full.getDifferentFieldNumberMap())
        );

        // 3. types 过滤走 $filter 聚合仅返匹配字段，且分页 page=1,pageSize=1 生效
        MetadataInstancesCompareResult byTypes = compareService.getMetadataInstancesCompareResult(
                tgtNodeId, taskId.toHexString(), null, 1, 1, List.of(DifferenceTypeEnum.Missing.name()));
        assertEquals(1, byTypes.getCompareDtos().getItems().size());
        assertEquals("Beta_Users", byTypes.getCompareDtos().getItems().get(0).getTableName());
        assertTrue(byTypes.getCompareDtos().getItems().get(0).getDifferenceFieldList().stream()
                .allMatch(d -> d.getType() == DifferenceTypeEnum.Missing));

        // 4. 自动应用规则命中 Precision 时，手动 Apply 后再撤销不得还原 code 字段（L941-943 跳过 recoverField）
        compareService.saveMetadataInstancesCompareApply(List.of(), admin.user(), true, tgtNodeId);
        compareService.deleteMetadataInstancesCompareApply(List.of(), admin.user(), true, false, tgtNodeId);
        MetadataInstancesDto alphaAfterUndo = metadataInstancesService.findByQualifiedNameNotDelete(qnAlpha, admin.user());
        assertEquals("varchar(64)", alphaAfterUndo.getFields().stream()
                .filter(f -> "code".equals(f.getFieldName())).findFirst().orElseThrow().getDataType(),
                "命中 applyRules 的 Precision 差异在撤销时必须跳过 recoverField");
    }

    // ==================== TM-07.3-10 ====================

    @Test
    @DisplayName("TM-07.3-10 DifferenceTypeEnum Different/Precision 类型守卫、属性保真与 PrimaryKeyInconsistency 空操作")
    void tm07_3_10_differenceTypeEnumGuardsPreservationAndNoop() {
        for (DifferenceTypeEnum type : List.of(DifferenceTypeEnum.Different, DifferenceTypeEnum.Precision)) {
            Field src = strField("acct_id", "varchar(32)", 3, true);
            src.setOriginalFieldName("ORIG_ACCT_ID");
            src.setPrimaryKeyPosition(2);
            Field tgt = strField("other_name", "varchar(64)", 9, false);
            tgt.setOriginalFieldName("OTHER");
            tgt.setPrimaryKeyPosition(0);
            DifferenceField diff = type == DifferenceTypeEnum.Different
                    ? DifferenceField.buildDifferentField("acct_id", src, tgt)
                    : DifferenceField.buildPrecisionField("acct_id", src, tgt);

            // 类型不匹配守卫：current.dataType != sourceField.dataType 不覆盖
            Field mismatched = strField("acct_id", "text", 3, true);
            List<Field> mismatchList = new ArrayList<>(List.of(mismatched));
            type.processDifferenceField(mismatched, mismatchList, diff);
            assertEquals("text", mismatchList.get(0).getDataType(), type + " 类型不匹配不得覆盖");

            // 类型匹配：保留 originalFieldName / fieldName / columnPosition / primaryKey / primaryKeyPosition 并写 dataTypeTemp
            Field current = strField("acct_id", "varchar(32)", 3, true);
            current.setOriginalFieldName("ORIG_ACCT_ID");
            current.setPrimaryKeyPosition(2);
            List<Field> list = new ArrayList<>(List.of(current));
            type.processDifferenceField(current, list, diff);
            Field applied = list.get(0);
            assertAll(type + " 应用属性保真",
                    () -> assertEquals("varchar(64)", applied.getDataType()),
                    () -> assertEquals("varchar(64)", applied.getDataTypeTemp()),
                    () -> assertEquals("ORIG_ACCT_ID", applied.getOriginalFieldName()),
                    () -> assertEquals("acct_id", applied.getFieldName()),
                    () -> assertEquals(3, applied.getColumnPosition()),
                    () -> assertTrue(applied.getPrimaryKey()),
                    () -> assertEquals(2, applied.getPrimaryKeyPosition())
            );

            // 恢复守卫：仅 dataType == targetField.dataType 才还原
            type.recoverField(applied, list, diff);
            assertEquals("varchar(32)", list.get(0).getDataType());
            Field changedAfter = strField("acct_id", "nvarchar(99)", 3, true);
            List<Field> keepList = new ArrayList<>(List.of(changedAfter));
            type.recoverField(changedAfter, keepList, diff);
            assertEquals("nvarchar(99)", keepList.get(0).getDataType(), type + " 恢复类型不匹配不得还原");
        }

        // PrimaryKeyInconsistency process / recover 均为空操作
        Field f = numField("pk", "bigint", 1, true);
        DifferenceField pkDiff = DifferenceField.buildPrimaryKeyInconsistencyField("pk", f, numField("pk", "bigint", 1, false));
        List<Field> pkList = new ArrayList<>(List.of(f));
        DifferenceTypeEnum.PrimaryKeyInconsistency.processDifferenceField(f, pkList, pkDiff);
        DifferenceTypeEnum.PrimaryKeyInconsistency.recoverField(f, pkList, pkDiff);
        assertEquals(1, pkList.size());
        assertTrue(pkList.get(0).getPrimaryKey());
    }

    // ==================== TM-07.3-11 ====================

    @Test
    @DisplayName("TM-07.3-11 targetSchemaDetection 并发防重入(STATUS_RUNNING)、异常置 STATUS_ERROR 与非数据节点安全早退")
    void tm07_3_11_targetSchemaDetectionRunningGuardErrorStatusAndEarlyExit() {
        // 1. 任务不存在安全早退
        metadataInstancesService.targetSchemaDetection("no-node", new ObjectId().toHexString(), admin.user());

        // 2. 节点非 DataParentNode 安全早退
        String procNodeId = trackNode("proc-" + runTag);
        ObjectId procTaskId = seed.seedTask(new Document()
                .append("name", "proc-task-" + runTag)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("dag", new Document("nodes", List.of(new Document("id", procNodeId).append("type", "js_processor").append("name", "js")))
                        .append("edges", List.of()))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        metadataInstancesService.targetSchemaDetection(procNodeId, procTaskId.toHexString(), admin.user());
        assertNull(findStatus(procNodeId), "非 DataParentNode 必须早退不写 TYPE_STATUS");

        // 3. 已处于 STATUS_RUNNING 时防重入且不删除既有 TYPE_COMPARE
        String runningNodeId = trackNode("tgt-run-" + runTag);
        ObjectId runningTaskId = seedMigrateTaskWithTarget(runningNodeId, List.of("tbl_r"), false, false, List.of(), null);
        MetadataInstancesCompareDto runningStatus = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoStatus(runningNodeId);
        runningStatus.setStatus(MetadataInstancesCompareDto.STATUS_RUNNING);
        MetadataInstancesCompareDto existingCmp = MetadataInstancesCompareDto.createMetadataInstancesCompareDtoCompare(
                runningTaskId.toHexString(), runningNodeId, "tbl_r", "qn.r." + runTag, List.of());
        compareService.save(List.of(runningStatus, existingCmp), admin.user());

        metadataInstancesService.targetSchemaDetection(runningNodeId, runningTaskId.toHexString(), admin.user());
        assertEquals(1L, compareService.count(Query.query(
                Criteria.where("nodeId").is(runningNodeId).and("type").is(MetadataInstancesCompareDto.TYPE_COMPARE))),
                "STATUS_RUNNING 期间重入不得删除已有 TYPE_COMPARE");

        // 4. 目标连接不存在 -> 异步抛 BizException(EX_TASK_NOT_FOUND_DS) 并在 catch 中将 TYPE_STATUS 更新为 STATUS_ERROR
        String errNodeId = trackNode("tgt-err-" + runTag);
        ObjectId missingConnId = new ObjectId();
        ObjectId errTaskId = seedMigrateTaskWithCustomTargetConn(errNodeId, missingConnId, List.of("tbl_err"));
        seedDeductionModelWithConn(errTaskId.toHexString(), errNodeId, missingConnId.toHexString(), "tbl_err",
                List.of(numField("id", "bigint", 1, true)));

        metadataInstancesService.targetSchemaDetection(errNodeId, errTaskId.toHexString(), admin.user());
        awaitUntil(Duration.ofSeconds(10), () -> {
            MetadataInstancesCompareDto st = findStatus(errNodeId);
            return st != null && MetadataInstancesCompareDto.STATUS_ERROR.equals(st.getStatus());
        }, "目标连接不存在时 targetSchemaDetection 异步异常必须将 TYPE_STATUS 更新为 STATUS_ERROR");
    }

    // ==================== TM-07.3-12 ====================

    @Test
    @DisplayName("TM-07.3-12 MetaMigrateServiceImpl#saveMigrateTableInfo 默认值开关分支与 migrateResetAllTable 空表早退")
    void tm07_3_12_saveMigrateTableInfoBranchesAndResetEmptyTablesEarlyExit() {
        String tgtNodeId = trackNode("mig-branch-" + runTag);
        ObjectId taskId = seedMigrateTaskWithTarget(tgtNodeId, List.of("tbl_1", "tbl_2"), false, false, List.of(), null);

        Field f1 = strField("col_off", "varchar(32)", 1, false);
        f1.setDefaultValue("OLD");
        f1.setOriginalDefaultValue("ORIG_OFF");
        Field f2 = strField("col_fallback", "varchar(32)", 2, false);
        f2.setDefaultValue("CUSTOM");
        f2.setOriginalDefaultValue("ORIG_FALLBACK");
        String qn1 = seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_1", List.of(f1, f2));

        Field fSame = strField("col_same", "varchar(32)", 1, false);
        fSame.setDefaultValue("SAME");
        fSame.setOriginalDefaultValue("SAME");
        String qn2 = seedDeductionModel(taskId.toHexString(), tgtNodeId, "tbl_2", List.of(fSame));

        MigrateTableInfoDto.Field reqOff = new MigrateTableInfoDto.Field();
        reqOff.setFieldName("col_off");
        reqOff.setDefaultValue("SHOULD_BE_NULL");
        reqOff.setUseDefaultValue(false);

        MigrateTableInfoDto.Field reqFallback = new MigrateTableInfoDto.Field();
        reqFallback.setFieldName("col_fallback");
        reqFallback.setDefaultValue(null);
        reqFallback.setUseDefaultValue(true);

        metaMigrateService.saveMigrateTableInfo(
                new MigrateTableInfoDto(taskId.toHexString(), "tbl_1", tgtNodeId, List.of(reqOff, reqFallback)),
                admin.user());

        MetadataInstancesDto afterSave = metadataInstancesService.findByQualifiedNameNotDelete(qn1, admin.user());
        Map<String, Field> fMap = afterSave.getFields().stream().collect(Collectors.toMap(Field::getFieldName, f -> f));
        assertAll("useDefaultValue=false 置 null；useDefaultValue=true 且 defaultValue=null 回填 originalDefaultValue 并标 manual",
                () -> assertNull(fMap.get("col_off").getDefaultValue()),
                () -> assertFalse(fMap.get("col_off").getUseDefaultValue()),
                () -> assertEquals("ORIG_FALLBACK", fMap.get("col_fallback").getDefaultValue()),
                () -> assertEquals("manual", fMap.get("col_fallback").getSource())
        );

        // migrateResetAllTable 仅更新 defaultValue != originalDefaultValue 的表（tbl_1 恢复 ORIG_OFF，tbl_2 原值不变）
        metaMigrateService.migrateResetAllTable(new MigrateResetTableDto(taskId.toHexString(), tgtNodeId), admin.user());
        MetadataInstancesDto afterReset1 = metadataInstancesService.findByQualifiedNameNotDelete(qn1, admin.user());
        MetadataInstancesDto afterReset2 = metadataInstancesService.findByQualifiedNameNotDelete(qn2, admin.user());
        assertEquals("ORIG_OFF", afterReset1.getFields().stream()
                .filter(f -> "col_off".equals(f.getFieldName())).findFirst().orElseThrow().getDefaultValue());
        assertEquals("SAME", afterReset2.getFields().get(0).getDefaultValue());

        // sourceNode.tableNames 为空时直接早退不报错
        String emptyNode = trackNode("mig-empty-" + runTag);
        ObjectId emptyTaskId = seedMigrateTaskWithTarget(emptyNode, List.of(), false, false, List.of(), null);
        metaMigrateService.migrateResetAllTable(new MigrateResetTableDto(emptyTaskId.toHexString(), emptyNode), admin.user());
    }

    // ==================== Helpers ====================

    private static final class TestableDataNode extends DatabaseNode {
        void sortOrder(Schema schema) {
            super.sortFieldsByPostion(schema);
        }
    }

    private String trackNode(String nodeId) {
        trackedNodeIds.add(nodeId);
        return nodeId;
    }

    private MetadataInstancesCompareDto findStatus(String nodeId) {
        return compareService.findOne(Query.query(
                Criteria.where("nodeId").is(nodeId).and("type").is(MetadataInstancesCompareDto.TYPE_STATUS)));
    }

    private void seedDatabaseMeta(DataSourceConnectionDto conn, Long lastUpdate) {
        ObjectId id = new ObjectId();
        String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), conn, null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("original_name", conn.getName())
                .append("name", conn.getName())
                .append("meta_type", MetaType.database.name())
                .append("qualified_name", qn)
                .append("sourceType", SourceTypeEnum.SOURCE.name())
                .append("source", new Document("_id", conn.getId().toHexString()).append("database_type", conn.getDatabase_type()))
                .append("lastUpdate", lastUpdate)
                .append("is_deleted", false)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void updateDatabaseLastUpdate(DataSourceConnectionDto conn, long newLastUpdate) {
        String qn = MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), conn, null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .updateOne(new Document("qualified_name", qn), new Document("$set", new Document("lastUpdate", newLastUpdate)));
    }

    private ObjectId seedMigrateTaskWithTarget(String tgtNodeId, List<String> tables, boolean ignoreCase,
                                               boolean applyRule, List<String> applyRules, Map<String, Object> attrs) {
        return seedMigrateTaskInternal(tgtNodeId, tgtConnId, tables, ignoreCase, applyRule, applyRules, attrs);
    }

    private ObjectId seedMigrateTaskWithCustomTargetConn(String tgtNodeId, ObjectId customTgtConnId, List<String> tables) {
        return seedMigrateTaskInternal(tgtNodeId, customTgtConnId, tables, false, false, List.of(), null);
    }

    private ObjectId seedMigrateTaskInternal(String tgtNodeId, ObjectId targetConnectionId, List<String> tables,
                                             boolean ignoreCase, boolean applyRule, List<String> applyRules, Map<String, Object> attrs) {
        String srcNodeId = "src-" + tgtNodeId;
        Document srcNode = new Document("id", srcNodeId)
                .append("type", "database")
                .append("name", "source-db")
                .append("connectionId", srcConnId.toHexString())
                .append("databaseType", tgtConnDto.getDatabase_type())
                .append("migrateTableSelectType", "custom")
                .append("tableNames", tables);
        Document tgtNode = new Document("id", tgtNodeId)
                .append("type", "database")
                .append("name", "target-db")
                .append("connectionId", targetConnectionId.toHexString())
                .append("databaseType", tgtConnDto.getDatabase_type())
                .append("compareIgnoreCase", ignoreCase)
                .append("applyCompareRule", applyRule)
                .append("applyCompareRules", applyRules);
        if (attrs != null) {
            tgtNode.append("attrs", new Document(attrs));
        }
        return seed.seedTask(new Document()
                .append("name", "cmp-mig-" + tgtNodeId)
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", new Document("nodes", List.of(srcNode, tgtNode))
                        .append("edges", List.of(new Document("source", srcNodeId).append("target", tgtNodeId))))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
    }

    private ObjectId seedSyncTaskWithTarget(String tgtNodeId, String targetTableName, boolean ignoreCase,
                                            boolean applyRule, List<String> applyRules) {
        String srcNodeId = "src-" + tgtNodeId;
        Document srcNode = new Document("id", srcNodeId)
                .append("type", "table")
                .append("name", targetTableName)
                .append("connectionId", srcConnId.toHexString())
                .append("databaseType", tgtConnDto.getDatabase_type())
                .append("tableName", targetTableName);
        Document tgtNode = new Document("id", tgtNodeId)
                .append("type", "table")
                .append("name", targetTableName)
                .append("connectionId", tgtConnId.toHexString())
                .append("databaseType", tgtConnDto.getDatabase_type())
                .append("tableName", targetTableName)
                .append("compareIgnoreCase", ignoreCase)
                .append("applyCompareRule", applyRule)
                .append("applyCompareRules", applyRules);
        return seed.seedTask(new Document()
                .append("name", "cmp-sync-" + tgtNodeId)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", new Document("nodes", List.of(srcNode, tgtNode))
                        .append("edges", List.of(new Document("source", srcNodeId).append("target", tgtNodeId))))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
    }

    private String seedDeductionModel(String taskId, String nodeId, String tableName, List<Field> fields) {
        return seedDeductionModelWithConn(taskId, nodeId, tgtConnId.toHexString(), tableName, fields);
    }

    private String seedDeductionModelWithConn(String taskId, String nodeId, String connIdHex, String tableName, List<Field> fields) {
        String qn = "DED_" + connIdHex + "_" + tableName + "_" + taskId + "_" + nodeId;
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setOriginalName(tableName);
        dto.setName(tableName);
        dto.setMetaType(MetaType.table.name());
        dto.setQualifiedName(qn);
        dto.setSourceType(SourceTypeEnum.VIRTUAL.name());
        dto.setTaskId(taskId);
        dto.setNodeId(nodeId);
        com.tapdata.tm.commons.schema.bean.SourceDto src = new com.tapdata.tm.commons.schema.bean.SourceDto();
        src.set_id(connIdHex);
        src.setDatabase_type(tgtConnDto.getDatabase_type());
        dto.setSource(src);
        dto.setFields(new ArrayList<>(fields));
        dto.setDeleted(false);
        MetadataInstancesDto saved = metadataInstancesService.save(dto, admin.user());
        seed.track(TmTestData.COLL_METADATA_INSTANCES, saved.getId());
        return qn;
    }

    private void seedTargetPhysicalModel(String tableName, List<Field> fields) {
        String qn = "PHYS_" + tgtConnId.toHexString() + "_" + tableName + "_" + runTag;
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setOriginalName(tableName);
        dto.setName(tableName);
        dto.setMetaType(MetaType.table.name());
        dto.setQualifiedName(qn);
        dto.setSourceType(SourceTypeEnum.SOURCE.name());
        com.tapdata.tm.commons.schema.bean.SourceDto src = new com.tapdata.tm.commons.schema.bean.SourceDto();
        src.set_id(tgtConnId.toHexString());
        src.setDatabase_type(tgtConnDto.getDatabase_type());
        dto.setSource(src);
        dto.setFields(new ArrayList<>(fields));
        dto.setDeleted(false);
        MetadataInstancesDto saved = metadataInstancesService.save(dto, admin.user());
        seed.track(TmTestData.COLL_METADATA_INSTANCES, saved.getId());
    }

    private static Field strField(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setId(new ObjectId().toHexString());
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setTapType(TapSimplify.toJson(new TapString(64L, false)));
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        f.setIsNullable(!pk);
        f.setSource("auto");
        return f;
    }

    private static Field numField(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setId(new ObjectId().toHexString());
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setTapType(TapSimplify.toJson(new TapNumber().precision(19).scale(0)));
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        f.setIsNullable(!pk);
        f.setSource("auto");
        return f;
    }

    private static Field cannotWriteField(String name, String dataType, int pos) {
        Field f = new Field();
        f.setId(new ObjectId().toHexString());
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        TapBinary tb = new TapBinary().bytes(8L);
        tb.setCannotWrite(true);
        f.setTapType(TapSimplify.toJson(tb));
        f.setColumnPosition(pos);
        f.setPrimaryKey(false);
        f.setPrimaryKeyPosition(0);
        f.setIsNullable(false);
        f.setSource("auto");
        return f;
    }
}
