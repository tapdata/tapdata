package com.tapdata.tm.metadatainstance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.SchemaUtils;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.commons.util.NoPrimaryKeyTableSelectType;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.metadatainstance.param.TablesSupportInspectParam;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.metadatainstance.vo.MetaTableCheckVo;
import com.tapdata.tm.metadatainstance.vo.TableSupportInspectVo;
import com.tapdata.tm.task.service.TaskSaveService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.utils.MetadataInstancesFilterUtil;
import io.tapdata.entity.schema.TapConstraint;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapMap;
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
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-07.2（tapdata/tapdata-baseit#38，PR 按路径触发，16 条原子用例）：
 * 多维表列表查询、6 种无主键枚举、分区筛选、索引/视图保真、checkNames/supportInspect/filedIndex 与投影隔离。
 */
@Tag("tm-l1")
@DisplayName("TM-07.2 多维表列表查询、5 种无主键/分区筛选与索引/视图保真（L1 真 Mongo）")
class MetadataTableQueryAndSchemaFidelityMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String MYSQL_EXPR = """
            {
              "varchar($byte)": {"to": "TapString", "byte": 16358, "defaultByte": 1, "byteRatio": 3},
              "text": {"to": "TapString", "byte": 65535, "priority": 2},
              "json": {"to": "TapString", "byte": 16777215, "priority": 3},
              "bigint": {"to": "TapNumber", "bit": 64, "value": [-9223372036854775808, 9223372036854775807]}
            }
            """;

    @Autowired
    private MetadataInstancesServiceImpl metadataInstancesService;

    @Autowired
    private TaskSaveService taskSaveService;

    @Autowired
    private TaskService taskService;

    private String runTag;
    private MultiTenantAuthFixture.Identity admin;
    private ObjectId connId;
    private String connIdHex;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        runTag = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        admin = auth.admin("tm072-" + runTag);
        String dbType = "ItMysql072_" + runTag;
        seed.seedDatabaseType("pdk-072-" + runTag, "hash-072-" + runTag, dbType, MYSQL_EXPR);
        connId = seed.seedConnection("conn-072-" + runTag, dbType, "hash-072-" + runTag, Map.of(), admin.user());
        connIdHex = connId.toHexString();
    }

    @AfterEach
    void cleanMetadata() {
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .deleteMany(new Document("source._id", connIdHex));
    }

    // ==================== TM-05-14 ====================

    @Test
    @DisplayName("TM-05-14 表列表过滤综合：正则锚定、5 种无主键筛选、分区主子表过滤与软删/逻辑表隔离")
    void tm05_14_tableListFilteringComprehensive() throws Exception {
        insertTableDoc("orders_pk", "orders_pk", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("orders_uk", "orders_uk", "table", false, null, List.of(plainFieldDoc("code")),
                List.of(indexDoc("uk_code", true, "code")), null);
        insertTableDoc("orders_none", "orders_none", "table", false, null, List.of(plainFieldDoc("note")), List.of(), null);
        insertTableDoc("orders_view", "orders_view", "view", false, null, List.of(plainFieldDoc("vcol")), List.of(), null);
        insertTableDoc("part_master", "part_master", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), "part_master");
        insertTableDoc("part_child", "part_child", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), "part_master");
        insertTableDoc("orders_deleted", "orders_deleted", "table", true, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("orders_logic", "orders_logic", "table", false, new ObjectId().toHexString(),
                List.of(pkFieldDoc("id", 1)), List.of(), null);

        // 1. GET page-tables 正则锚定 + 软删/逻辑表隔离
        MvcResult anchored = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/page-tables")
                                .param("connectionId", connIdHex)
                                .param("regex", "orders_.*"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        List<String> matched = extractTableNames(MAPPER.readTree(anchored.getResponse().getContentAsString()));
        assertEquals(List.of("orders_none", "orders_pk", "orders_uk", "orders_view"), matched,
                "软删表与含 taskId 逻辑表必须被隔离，且正则全串锚定");

        // 2. GET partition/page-tables 分区主子表过滤
        MvcResult partMasterOnly = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/partition/page-tables")
                                .param("connectionId", connIdHex)
                                .param("regex", "part_.*")
                                .param("syncPartitionTableEnable", "true"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(List.of("part_master"), extractTableNames(MAPPER.readTree(partMasterOnly.getResponse().getContentAsString())));

        MvcResult partChildOnly = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/partition/page-tables")
                                .param("connectionId", connIdHex)
                                .param("regex", "part_.*")
                                .param("syncPartitionTableEnable", "false"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(List.of("part_child"), extractTableNames(MAPPER.readTree(partChildOnly.getResponse().getContentAsString())));
    }

    // ==================== TM-05-15 ====================

    @Test
    @DisplayName("TM-05-15 无主键复合唯一索引标识、JS 后索引元数据存活与 Mongo 索引名提取")
    void tm05_15_noPkCompositeUniqueIndexJsSurvivalAndMongoIndexName() {
        // 1. 无主键表带复合唯一索引，经 MigrateScriptProcessNode 演进保留复合唯一索引及元属性，删唯一索引列则自动剔除
        Schema input = new Schema();
        input.setOriginalName("no_pk_orders");
        input.setName("no_pk_orders");
        input.setMetaType(MetaType.table.name());
        input.setFields(new ArrayList<>(List.of(
                dtoField("tenant_id", "bigint", 1, false),
                dtoField("biz_no", "varchar(64)", 2, false),
                dtoField("amount", "bigint", 3, false))));
        TableIndex compositeUk = new TableIndex();
        compositeUk.setIndexName("uk_tenant_biz");
        compositeUk.setUnique(true);
        compositeUk.setIndexType("BTREE");
        compositeUk.setIndexSourceType("MYSQL");
        compositeUk.setColumns(new ArrayList<>(List.of(indexCol("tenant_id", true), indexCol("biz_no", true))));
        input.setIndices(new ArrayList<>(List.of(compositeUk)));

        MigrateJsProcessorNode jsNode = new MigrateJsProcessorNode();
        jsNode.setScript("return record;");
        jsNode.setId("js-1");
        jsNode.setName("js-1");
        List<Schema> outList = jsNode.mergeSchema(List.of(List.of(input)), null, new DAG.Options());
        assertEquals(1, outList.size());
        Schema afterJs = outList.get(0);
        assertAll("无主键复合唯一索引穿透 JS 节点完整存活且保留索引元数据",
                () -> assertEquals(1, afterJs.getIndices().size()),
                () -> assertEquals("uk_tenant_biz", afterJs.getIndices().get(0).getIndexName()),
                () -> assertTrue(afterJs.getIndices().get(0).isUnique()),
                () -> assertEquals("BTREE", afterJs.getIndices().get(0).getIndexType()),
                () -> assertEquals(List.of("tenant_id", "biz_no"),
                        afterJs.getIndices().get(0).getColumns().stream().map(TableIndexColumn::getColumnName).toList())
        );

        // 2. PdkSchemaConvert 往返保持 Mongo 复合索引简短原名不膨胀为超长 descriptor
        TapTable mongoTable = new TapTable("mongo_orders");
        mongoTable.setType(MetaType.collection.name());
        mongoTable.add(new TapField("tenant_id", "STRING").pos(1));
        mongoTable.add(new TapField("biz_no", "STRING").pos(2));
        TapIndex mongoUk = new TapIndex().name("tenant_id_1_biz_no_1").unique(true)
                .indexField(new TapIndexField().name("tenant_id").fieldAsc(true))
                .indexField(new TapIndexField().name("biz_no").fieldAsc(true));
        mongoTable.setIndexList(List.of(mongoUk));

        MetadataInstancesDto converted = PdkSchemaConvert.fromPdk(mongoTable);
        TapTable back = PdkSchemaConvert.toPdk(converted);
        assertAll("Mongo 复合索引名保持短名且列序保真",
                () -> assertEquals("tenant_id_1_biz_no_1", converted.getIndices().get(0).getIndexName()),
                () -> assertEquals("tenant_id_1_biz_no_1", back.getIndexList().get(0).getName()),
                () -> assertTrue(back.getIndexList().get(0).getName().length() < 64)
        );

        // 3. 无主键表复合唯一索引 (tenant_id, biz_no) 经 TaskSaveService#syncTaskSetting 自动推导 updateConditionFieldMap
        ObjectId tgtConnId = seed.seedConnection("tgt-072-" + runTag, "ItMysql072_" + runTag, "hash-072-" + runTag, Map.of(), admin.user());
        ObjectId migTaskId = seed.seedMigrateTask("uk-derive-" + runTag, TaskDto.STATUS_EDIT,
                connId, tgtConnId, List.of("no_pk_orders", "no_pk_no_uk"), admin.user());
        TaskDto migTask = taskService.findById(migTaskId);
        DatabaseNode targetDbNode = (DatabaseNode) migTask.getDag().getTargets().get(0);
        String tgtNodeId = targetDbNode.getId();

        // 目标逻辑模型 1：无主键且带复合唯一索引 uk_tenant_biz(tenant_id, biz_no)
        ObjectId ukMetaId = insertTableDoc("no_pk_orders", "no_pk_orders", "table", false, migTaskId.toHexString(),
                List.of(plainFieldDoc("tenant_id"), plainFieldDoc("biz_no"), plainFieldDoc("amount")),
                List.of(indexDoc("uk_tenant_biz", true, "tenant_id", "biz_no")), null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).updateOne(
                new Document("_id", ukMetaId),
                new Document("$set", new Document("nodeId", tgtNodeId)
                        .append("hasPrimaryKey", false)
                        .append("hasUnionIndex", true)
                        .append("hasUpdateField", false)));

        // 目标逻辑模型 2：无主键无索引触发 countUpdateExNum > 0，驱动 syncTaskSetting 为同节点全部表推导更新条件
        ObjectId plainMetaId = insertTableDoc("no_pk_no_uk", "no_pk_no_uk", "table", false, migTaskId.toHexString(),
                List.of(plainFieldDoc("note")), List.of(), null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).updateOne(
                new Document("_id", plainMetaId),
                new Document("$set", new Document("nodeId", tgtNodeId)
                        .append("hasPrimaryKey", false)
                        .append("hasUnionIndex", false)
                        .append("hasUpdateField", false)));

        taskSaveService.syncTaskSetting(migTask, admin.user());
        assertEquals(List.of("tenant_id", "biz_no"),
                targetDbNode.getUpdateConditionFieldMap().get("no_pk_orders"),
                "无主键复合唯一索引必须经 TaskSaveService#syncTaskSetting 自动推导为 updateConditionFieldMap");
    }

    // ==================== TM-05-16 ====================

    @Test
    @DisplayName("TM-05-16 视图 meta_type=view 穿透 JS 保留、Mongo 嵌套文档默认映射关系库文本与 Merge 一对多推演 ARRAY")
    void tm05_16_viewThroughJsMongoNestedMappingAndMergeOneToManyArray() {
        // 1. 源视图经 MigrateScriptProcessNode 与 SchemaUtils.inferModelMetaType 穿透保留 meta_type=view
        Schema viewSchema = new Schema();
        viewSchema.setOriginalName("v_active_orders");
        viewSchema.setName("v_active_orders");
        viewSchema.setMetaType(MetaType.view.name());
        viewSchema.setFields(new ArrayList<>(List.of(dtoField("id", "bigint", 1, false))));

        MigrateJsProcessorNode jsNode = new MigrateJsProcessorNode();
        jsNode.setScript("return record;");
        jsNode.setId("js-view");
        List<Schema> viewAfterJs = jsNode.mergeSchema(List.of(List.of(viewSchema)), null, new DAG.Options());
        assertEquals(MetaType.view.name(), viewAfterJs.get(0).getMetaType(), "视图经 JS 节点后必须保留 meta_type=view");
        assertEquals(MetaType.view.name(), SchemaUtils.inferModelMetaType("table", MetaType.view.name(), MetaType.processor_node.name()),
                "视图经 processor_node 下游继承必须维持 view");

        // 2. Mongo 嵌套文档 TapMap 默认映射到关系库文本/JSON 且移除子路径属性（removeSubFieldsForFreeSchemaDatasource）
        Schema mongoDoc = new Schema();
        mongoDoc.setOriginalName("orders_nested");
        mongoDoc.setMetaType(MetaType.collection.name());
        Field rootMap = dtoField("profile", "DOCUMENT", 1, false);
        rootMap.setTapType(TapSimplify.toJson(new TapMap()));
        Field nestedLeaf = dtoField("profile.city", "STRING", 2, false);
        nestedLeaf.setTapType(TapSimplify.toJson(new TapString(64L, false)));
        mongoDoc.setFields(new ArrayList<>(List.of(rootMap, nestedLeaf)));

        DataSourceConnectionDto mysqlTarget = new DataSourceConnectionDto();
        mysqlTarget.setId(new ObjectId());
        mysqlTarget.setName("mysql-target");
        mysqlTarget.setDatabase_type("MySQL");
        mysqlTarget.setDefinitionTags(List.of("Database"));
        SchemaUtils.removeSubFieldsForFreeSchemaDatasource(mysqlTarget, mongoDoc);
        assertEquals(List.of("profile"), mongoDoc.getFields().stream().map(Field::getFieldName).toList(),
                "映射至非 schema-free 关系库时应折叠移除 TapMap 子路径字段");

        // 3. MergeTableNode 一对多(updateIntoArray) 目标列推演为 Array / TapArray
        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-1");
        Field arrayField = mergeNode.createMapField("order_items", "orders_merged", MergeTableProperties.MergeType.updateIntoArray);
        Field mapField = mergeNode.createMapField("customer_info", "orders_merged", MergeTableProperties.MergeType.updateWrite);
        assertAll("Merge 一对多推演为 Array(TapArray)，一对一推演为 Map(TapMap)",
                () -> assertEquals("Array", arrayField.getDataType()),
                () -> assertTrue(arrayField.getTapType().contains("TapArray") || arrayField.getTapType().contains("\"type\":2"),
                        arrayField.getTapType()),
                () -> assertEquals("Map", mapField.getDataType()),
                () -> assertTrue(mapField.getTapType().contains("TapMap") || mapField.getTapType().contains("\"type\":4"),
                        mapField.getTapType())
        );
    }

    // ==================== TM-07.2-01 ====================

    @Test
    @DisplayName("TM-07.2-01 NoPrimaryKeyTableSelectType 6 枚举语义边界（含 OnlyPrimaryKey 排除唯一索引与 View 排除视图）")
    void tm07_2_01_noPrimaryKeyTableSelectTypeSixEnumBoundaries() {
        assertAll("NoPrimaryKeyTableSelectType.parse 空值与非法值回退 All",
                () -> assertEquals(NoPrimaryKeyTableSelectType.All, NoPrimaryKeyTableSelectType.parse(null)),
                () -> assertEquals(NoPrimaryKeyTableSelectType.All, NoPrimaryKeyTableSelectType.parse("UNKNOWN_ENUM")),
                () -> assertEquals(NoPrimaryKeyTableSelectType.OnlyPrimaryKey, NoPrimaryKeyTableSelectType.parse(" OnlyPrimaryKey "))
        );

        MetadataInstancesDto onlyPk = metaDto("t_only_pk", "table", true, List.of());
        MetadataInstancesDto pkAndUk = metaDto("t_pk_and_uk", "table", true, List.of(uniqueIdx("uk_1")));
        MetadataInstancesDto onlyUk = metaDto("t_only_uk", "table", false, List.of(uniqueIdx("uk_2")));
        MetadataInstancesDto noKeysEmptyIdx = metaDto("t_no_keys_empty_idx", "table", false, List.of());
        MetadataInstancesDto noKeysNullIdx = metaDto("t_no_keys_null_idx", "table", false, null);
        MetadataInstancesDto viewTable = metaDto("v_orders", "view", false, List.of());
        List<MetadataInstancesDto> all = List.of(onlyPk, pkAndUk, onlyUk, noKeysEmptyIdx, noKeysNullIdx, viewTable);

        assertAll("6 枚举在空索引列表上的精确语义",
                () -> assertEquals(List.of("t_only_pk", "t_only_uk", "t_pk_and_uk"),
                        select(all, "HasKeys")),
                () -> assertEquals(List.of("t_only_uk"),
                        select(all, "OnlyUniqueIndex")),
                () -> assertEquals(List.of("t_no_keys_empty_idx", "t_no_keys_null_idx", "t_only_pk", "t_only_uk", "t_pk_and_uk"),
                        select(all, "View")),
                () -> assertEquals(List.of("t_no_keys_empty_idx", "t_no_keys_null_idx", "t_only_pk", "t_only_uk", "t_pk_and_uk", "v_orders"),
                        select(all, "All")),
                () -> assertEquals(List.of("t_only_pk"),
                        select(all, "OnlyPrimaryKey"),
                        "OnlyPrimaryKey 应仅保留有主键且无唯一索引的表（同时排除 pk+uk）")
        );

        // NoKeys(L89) 与 OnlyPrimaryKey(L100) 在 indices==null 时各自反逻辑返回 true 误排除无索引表，分两独立块锁住防只修其一
        MetadataInstancesDto onlyPkNullIdx = metaDto("t_only_pk_null_idx", "table", true, null);
        List<MetadataInstancesDto> withNullIdx = List.of(onlyPkNullIdx, noKeysNullIdx, noKeysEmptyIdx);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-05A",
                "MetadataInstancesFilterUtil L89 NoKeys 在 indices==null 时误过滤排除无索引表",
                "t_no_keys_null_idx",
                () -> assertEquals(List.of("t_no_keys_empty_idx", "t_no_keys_null_idx"), select(withNullIdx, "NoKeys"),
                        "NoKeys 下 indices==null 应保留 t_no_keys_null_idx"));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-05B",
                "MetadataInstancesFilterUtil L100 OnlyPrimaryKey 在 indices==null 时误过滤排除仅有主键表",
                "t_only_pk_null_idx",
                () -> assertEquals(List.of("t_only_pk_null_idx"), select(withNullIdx, "OnlyPrimaryKey"),
                        "OnlyPrimaryKey 下 indices==null 应保留 t_only_pk_null_idx"));
    }

    // ==================== TM-07.2-02 ====================

    @Test
    @DisplayName("TM-07.2-02 filterBySyncSourcePartitionTableEnable 三态对照与普通表免疫过滤")
    void tm07_2_02_partitionFilterTriStateAndNormalTableImmunity() {
        MetadataInstancesDto normal = metaDto("normal_tbl", "table", true, List.of());
        MetadataInstancesDto master = metaDto("part_master", "table", true, List.of());
        master.setPartitionInfo(new TapPartition());
        master.setPartitionMasterTableId("part_master");
        MetadataInstancesDto child = metaDto("part_child_1", "table", true, List.of());
        child.setPartitionInfo(new TapPartition());
        child.setPartitionMasterTableId("part_master");
        List<MetadataInstancesDto> list = List.of(normal, master, child);

        DatabaseNode nodeTrue = new DatabaseNode();
        nodeTrue.setSyncSourcePartitionTableEnable(true);
        DatabaseNode nodeFalse = new DatabaseNode();
        nodeFalse.setSyncSourcePartitionTableEnable(false);
        DatabaseNode nodeNull = new DatabaseNode();
        nodeNull.setSyncSourcePartitionTableEnable(null);

        assertAll("syncSourcePartitionTableEnable true/false/null 三态与普通表免疫",
                () -> assertEquals(List.of("normal_tbl", "part_master"),
                        MetadataInstancesFilterUtil.filterBySyncSourcePartitionTableEnable(nodeTrue, list)
                                .stream().map(MetadataInstancesDto::getOriginalName).toList()),
                () -> assertEquals(List.of("normal_tbl", "part_child_1"),
                        MetadataInstancesFilterUtil.filterBySyncSourcePartitionTableEnable(nodeFalse, list)
                                .stream().map(MetadataInstancesDto::getOriginalName).toList()),
                () -> assertEquals(List.of("normal_tbl", "part_master", "part_child_1"),
                        MetadataInstancesFilterUtil.filterBySyncSourcePartitionTableEnable(nodeNull, list)
                                .stream().map(MetadataInstancesDto::getOriginalName).toList())
        );
    }

    // ==================== TM-07.2-03 ====================

    @Test
    @DisplayName("TM-07.2-03 getSelectedOriginalNames 与 countFilteredOriginalNames 模式切换及空表达式边界")
    void tm07_2_03_expressionVsCustomSelectionAndEmptyExpression() {
        List<MetadataInstancesDto> metas = List.of(
                metaDto("order_2025", "table", true, List.of()),
                metaDto("order_2026_bak", "table", true, List.of()),
                metaDto("customer", "table", true, List.of()));

        DatabaseNode exprNode = new DatabaseNode();
        exprNode.setMigrateTableSelectType("expression");
        exprNode.setTableExpression("order_\\d{4}");
        assertAll("expression 模式全串锚定（order_2026_bak 不应被部分匹配）",
                () -> assertTrue(MetadataInstancesFilterUtil.isExpressionSelection(exprNode)),
                () -> assertEquals(List.of("order_2025"), MetadataInstancesFilterUtil.getSelectedOriginalNames(metas, exprNode)),
                () -> assertEquals(1L, MetadataInstancesFilterUtil.countFilteredOriginalNames(metas, exprNode))
        );

        exprNode.setTableExpression("");
        assertEquals(List.of(), MetadataInstancesFilterUtil.getSelectedOriginalNames(metas, exprNode));
        assertEquals(0L, MetadataInstancesFilterUtil.countFilteredOriginalNames(metas, exprNode));

        exprNode.setTableExpression(null);
        assertEquals(List.of(), MetadataInstancesFilterUtil.getSelectedOriginalNames(metas, exprNode));
        assertEquals(0L, MetadataInstancesFilterUtil.countFilteredOriginalNames(metas, exprNode));

        DatabaseNode customNode = new DatabaseNode();
        customNode.setMigrateTableSelectType("custom");
        customNode.setTableExpression("not_matching_anything");
        customNode.setTableNames(List.of("customer", "manual_pick"));
        assertFalse(MetadataInstancesFilterUtil.isExpressionSelection(customNode));
        assertEquals(List.of("customer", "manual_pick"),
                MetadataInstancesFilterUtil.getSelectedOriginalNames(metas, customNode));
    }

    // ==================== TM-07.2-04 ====================

    @Test
    @DisplayName("TM-07.2-04 page-tables 的 keyword vs regex 优先级、元字符转义与 a|b 锚定缺陷核验")
    void tm07_2_04_pageTablesKeywordEscapeRegexPriorityAndAlternationDefect() throws Exception {
        insertTableDoc("Orders.Special", "Orders.Special", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("OrdersXSpecial", "OrdersXSpecial", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("alpha", "alpha", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("alpha_extra", "alpha_extra", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("beta", "beta", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("pre_beta", "pre_beta", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);

        // 1. 仅传 keyword 含点号元字符：MongoUtils.replaceLike 转义避免误匹配 OrdersXSpecial
        MvcResult kwRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/page-tables")
                                .param("connectionId", connIdHex)
                                .param("keyword", "Orders.Special"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(List.of("Orders.Special"), extractTableNames(MAPPER.readTree(kwRes.getResponse().getContentAsString())));

        // 2. 同时传 keyword 和 regex：仅 regex 生效
        MvcResult bothRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/page-tables")
                                .param("connectionId", connIdHex)
                                .param("keyword", "Orders.Special")
                                .param("regex", "alpha"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        assertEquals(List.of("alpha"), extractTableNames(MAPPER.readTree(bothRes.getResponse().getContentAsString())));

        // 3. regex="alpha|beta" 预期仅精确匹配 alpha 和 beta（实查 L1374 拼成 ^alpha|beta$ 会误匹配 alpha_extra 与 pre_beta）
        MvcResult altRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/page-tables")
                                .param("connectionId", connIdHex)
                                .param("regex", "alpha|beta"), admin.user()))
                .andExpect(status().isOk())
                .andReturn();
        List<String> altNames = extractTableNames(MAPPER.readTree(altRes.getResponse().getContentAsString()));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-06",
                "MetadataInstancesServiceImpl#pageTables L1374 直接拼 '^'+regex+'$' 致 alpha|beta 误匹配 alpha_extra 与 pre_beta",
                "but was: <[alpha, alpha_extra, beta, pre_beta]>",
                () -> assertEquals(List.of("alpha", "beta"), altNames,
                        "regex=alpha|beta 应整体锚定为 ^(?:alpha|beta)$ 而非 ^alpha|beta$"));
    }

    // ==================== TM-07.2-05 ====================

    @Test
    @DisplayName("TM-07.2-05 pageTables 聚合 unwind 缺陷：空 fields 总数失配与主键/唯一索引笛卡尔积放大及 limit<=0")
    void tm07_2_05_pageTablesUnwindEmptyFieldsCartesianInflationAndNoPaging() {
        // 1. 空 fields 表
        insertTableDoc("empty_fields_tbl", "empty_fields_tbl", "table", false, null, List.of(), List.of(), null);
        // 2. 1 主键 + 2 唯一索引 -> 正常应为 primaryKeyCounts=1, uniqueIndexCounts=2
        insertTableDoc("pk1_uk2_tbl", "pk1_uk2_tbl", "table", false, null,
                List.of(pkFieldDoc("id", 1)),
                List.of(indexDoc("uk_a", true, "a"), indexDoc("uk_b", true, "b")), null);
        // 3. 3 主键 + 1 唯一索引 -> 正常应为 primaryKeyCounts=3, uniqueIndexCounts=1
        insertTableDoc("pk3_uk1_tbl", "pk3_uk1_tbl", "table", false, null,
                List.of(pkFieldDoc("k1", 1), pkFieldDoc("k2", 2), pkFieldDoc("k3", 3)),
                List.of(indexDoc("uk_only", true, "k1")), null);

        // limit <= 0 不分页分支且按 tableId 升序
        Page<Map<String, Object>> noLimitPage = metadataInstancesService.pageTables(connIdHex, "SOURCE", null, 0, 0, null);
        List<String> ids = noLimitPage.getItems().stream().map(m -> String.valueOf(m.get("tableId"))).toList();
        List<String> sortedIds = ids.stream().sorted().toList();
        assertEquals(sortedIds, ids, "结果必须按 tableId 升序排列");

        // 分页模式 limit=20：核查空 fields 表的 total vs items 一致性与主键/唯一索引计数精确性
        Page<Map<String, Object>> page = metadataInstancesService.pageTables(connIdHex, "SOURCE", null, 0, 20, null);
        Map<String, Map<String, Object>> byName = page.getItems().stream()
                .collect(Collectors.toMap(m -> String.valueOf(m.get("tableName")), m -> m));

        assertEquals(3L, page.getTotal());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-07A",
                "MetadataInstancesServiceImpl#pageTables L1381 unwind(FIELDS) 缺 preserveNullAndEmptyArrays 致空 fields 表从 items 丢失",
                "空 fields 表不得因 unwind(fields) 从 items 丢失",
                () -> assertEquals(3, page.getItems().size(), "空 fields 表不得因 unwind(fields) 从 items 丢失"));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-07B",
                "MetadataInstancesServiceImpl#pageTables L1381-1382 unwind(FIELDS)×unwind(indices) 笛卡尔积放大主键/唯一索引计数",
                "1 主键 × 2 唯一索引的 primaryKeyCounts 应为 1",
                () -> assertAll("pageTables 主键与唯一索引计数不得被 unwind 笛卡尔积放大",
                        () -> assertEquals(1, ((Number) byName.get("pk1_uk2_tbl").get("primaryKeyCounts")).intValue(),
                                "1 主键 × 2 唯一索引的 primaryKeyCounts 应为 1"),
                        () -> assertEquals(2, ((Number) byName.get("pk1_uk2_tbl").get("uniqueIndexCounts")).intValue()),
                        () -> assertEquals(3, ((Number) byName.get("pk3_uk1_tbl").get("primaryKeyCounts")).intValue()),
                        () -> assertEquals(1, ((Number) byName.get("pk3_uk1_tbl").get("uniqueIndexCounts")).intValue(),
                                "3 主键 × 1 唯一索引的 uniqueIndexCounts 应为 1")
                ));
    }

    // ==================== TM-07.2-06 ====================

    @Test
    @DisplayName("TM-07.2-06 setPartitionFilterIfNeed 对缺失/显式 null 的 partitionMasterTableId 与 $expr 语义")
    void tm07_2_06_partitionFilterMissingAndExplicitNullMasterTableId() throws Exception {
        insertTableDoc("t_missing_pm", "t_missing_pm", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDocWithExplicitNullPm("t_null_pm");
        insertTableDoc("t_master", "t_master", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), "t_master");
        insertTableDoc("t_child", "t_child", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), "t_master");

        // partition/page-tables 默认 syncPartitionTableEnable=true
        MvcResult defMaster = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/partition/page-tables").param("connectionId", connIdHex), admin.user()))
                .andExpect(status().isOk()).andReturn();
        // 显式 syncPartitionTableEnable=false
        MvcResult childOnly = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/partition/page-tables")
                                .param("connectionId", connIdHex)
                                .param("syncPartitionTableEnable", "false"), admin.user()))
                .andExpect(status().isOk()).andReturn();
        // page-tables（传 null，不过滤分区）
        MvcResult allTables = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/page-tables").param("connectionId", connIdHex), admin.user()))
                .andExpect(status().isOk()).andReturn();

        assertAll("缺失/显式 null partitionMasterTableId 与主子表筛选三态精确一致",
                () -> assertEquals(List.of("t_master", "t_missing_pm", "t_null_pm"),
                        extractTableNames(MAPPER.readTree(defMaster.getResponse().getContentAsString()))),
                () -> assertEquals(List.of("t_child", "t_missing_pm", "t_null_pm"),
                        extractTableNames(MAPPER.readTree(childOnly.getResponse().getContentAsString()))),
                () -> assertEquals(List.of("t_child", "t_master", "t_missing_pm", "t_null_pm"),
                        extractTableNames(MAPPER.readTree(allTables.getResponse().getContentAsString())))
        );
    }

    // ==================== TM-07.2-07 ====================

    @Test
    @DisplayName("TM-07.2-07 GET /tables 与 /tablesValue 基础投影、空白 comment 归一与软删/逻辑表隔离")
    void tm07_2_07_tablesAndTablesValueProjectionAndIsolation() throws Exception {
        insertTableDocWithComment("t_tbl", "table", "核心订单表", false, null);
        insertTableDocWithComment("c_col", "collection", "   ", false, null);
        insertTableDocWithComment("v_view", "view", null, false, null);
        insertTableDocWithComment("mv_view", "mongo_view", "Mongo视图", false, null);
        insertTableDocWithComment("db_ignored", "database", "库级忽略", false, null);
        insertTableDocWithComment("del_ignored", "table", "已删除", true, null);
        insertTableDocWithComment("logic_ignored", "table", "逻辑表", false, new ObjectId().toHexString());

        MvcResult tablesRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/tables").param("connectionId", connIdHex), admin.user()))
                .andExpect(status().isOk()).andReturn();
        List<String> names = new ArrayList<>();
        MAPPER.readTree(tablesRes.getResponse().getContentAsString()).path("data").forEach(n -> names.add(n.asText()));
        names.sort(String::compareTo);
        assertEquals(List.of("c_col", "mv_view", "t_tbl", "v_view"), names);

        MvcResult valuesRes = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/tablesValue").param("connectionId", connIdHex), admin.user()))
                .andExpect(status().isOk()).andReturn();
        Map<String, JsonNode> byName = new LinkedHashMap<>();
        MAPPER.readTree(valuesRes.getResponse().getContentAsString()).path("data")
                .forEach(n -> byName.put(n.path("tableName").asText(), n));
        assertAll("tablesValue 精确投影 4 字段并把 null/空白 comment 归一为空串",
                () -> assertEquals(Set.of("c_col", "mv_view", "t_tbl", "v_view"), byName.keySet()),
                () -> assertEquals("核心订单表", byName.get("t_tbl").path("tableComment").asText()),
                () -> assertEquals("", byName.get("c_col").path("tableComment").asText()),
                () -> assertEquals("", byName.get("v_view").path("tableComment").asText()),
                () -> assertEquals("mongo_view", byName.get("mv_view").path("meta_type").asText()),
                () -> assertTrue(ObjectId.isValid(byName.get("t_tbl").path("tableId").asText()))
        );
    }

    // ==================== TM-07.2-08 ====================

    @Test
    @DisplayName("TM-07.2-08 GET /checkNames 批量校验与漏 collection / 别名错配 / 缺省 is_deleted 缺陷核验")
    void tm07_2_08_checkTableNamesCollectionAliasAndDefaultDeletedDefects() {
        insertTableDoc("normal_tbl", "normal_tbl", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("mongo_coll", "mongo_coll", "collection", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("orig_alias_tbl", "logic_alias_name", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDocWithoutIsDeleted("legacy_no_deleted_flag");

        // 正向正常表 + 不存在表
        MetaTableCheckVo basic = metadataInstancesService.checkTableNames(connIdHex, List.of("normal_tbl", "missing_tbl"), admin.user());
        assertNotNull(basic);
        assertEquals(List.of("normal_tbl"), basic.getExitsTables());
        assertEquals(List.of("missing_tbl"), basic.getErrorTables());

        // 核验 4 个独立缺陷（各配独立 Strict XFAIL 块，避免 assertAll 短路遮蔽）：
        MetaTableCheckVo complex = metadataInstancesService.checkTableNames(
                connIdHex, List.of("normal_tbl", "mongo_coll", "orig_alias_tbl", "legacy_no_deleted_flag"), admin.user());
        assertNotNull(complex);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-08A",
                "MetadataInstancesServiceImpl#checkTableNames L2193 metaTypes 漏 collection 致 Mongo 集合误判不存在",
                "collection 类型的 Mongo 集合应判存在",
                () -> assertTrue(complex.getExitsTables().contains("mongo_coll"), "collection 类型的 Mongo 集合应判存在"));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-08B",
                "MetadataInstancesServiceImpl#checkTableNames L2197 查 original_name 但 L2205 取 getName() 比对致别名表误入 errorTables",
                "有别名的表应按 original_name 判存在",
                () -> assertTrue(complex.getExitsTables().contains("orig_alias_tbl"), "有别名的表应按 original_name 判存在"));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-08C",
                "MetadataInstancesServiceImpl#checkTableNames L2195 is_deleted:false 漏查缺省 is_deleted 字段旧文档",
                "缺省 is_deleted 字段文档应判存在",
                () -> assertTrue(complex.getExitsTables().contains("legacy_no_deleted_flag"), "缺省 is_deleted 字段文档应判存在"));

        // 注：修复非空 names 全未命中返 null 时须保留 names=[] 空入参返 null 契约（兼容 MetadataInstancesServiceImplTest:2788）
        MetaTableCheckVo allMissing = metadataInstancesService.checkTableNames(connIdHex, List.of("none_exist_1"), admin.user());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-08D",
                "MetadataInstancesServiceImpl#checkTableNames L2201 非空 names 全未命中返回 null 而非含 errorTables 的 MetaTableCheckVo",
                "非空 names 全未命中时应返回包含 errorTables 的对象而非 null",
                () -> assertNotNull(allMissing, "非空 names 全未命中时应返回包含 errorTables 的对象而非 null"));
    }

    // ==================== TM-07.2-09 ====================

    @Test
    @DisplayName("TM-07.2-09 tableSupportInspect 与 tablesSupportInspect 主键判定及缺失表/null primaryKeyPosition/缺省 is_deleted 边界")
    void tm07_2_09_tableSupportInspectPrimaryKeyAndNpeBoundaries() {
        insertTableDoc("has_pk", "has_pk", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDoc("no_pk", "no_pk", "table", false, null, List.of(plainFieldDoc("name")), List.of(), null);
        insertTableDoc("null_pk_pos", "null_pk_pos", "table", false, null,
                List.of(new Document("field_name", "x").append("data_type", "int")), List.of(), null);
        insertTableDocWithoutIsDeleted("legacy_pk_no_flag");

        // 正向
        TableSupportInspectVo voPk = metadataInstancesService.tableSupportInspect(connIdHex, "has_pk");
        TableSupportInspectVo voNoPk = metadataInstancesService.tableSupportInspect(connIdHex, "no_pk");
        TablesSupportInspectParam param = new TablesSupportInspectParam();
        param.setConnectionId(connIdHex);
        param.setTableNames(List.of("has_pk", "no_pk"));
        List<TableSupportInspectVo> batch = metadataInstancesService.tablesSupportInspect(param);
        assertAll("显式 primaryKeyPosition 的正常表准确判定 supportInspect",
                () -> assertTrue(voPk.getSupportInspect()),
                () -> assertFalse(voNoPk.getSupportInspect()),
                () -> assertEquals(2, batch.size())
        );

        // 缺陷 5C-09A：表不存在 L1446 直接解引用 null 抛 NPE
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-09A",
                "MetadataInstancesServiceImpl#tableSupportInspect L1446 表不存在解引用 null 抛 NPE",
                NullPointerException.class,
                "getFields()",
                () -> assertFalse(metadataInstancesService.tableSupportInspect(connIdHex, "not_exists_tbl").getSupportInspect()));

        // 缺陷 5C-09B：字段 primaryKeyPosition==null L1447/L1466 拆箱抛 NPE
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-09B",
                "MetadataInstancesServiceImpl#tableSupportInspect L1447 primaryKeyPosition==null 拆箱抛 NPE",
                NullPointerException.class,
                "getPrimaryKeyPosition()",
                () -> assertFalse(metadataInstancesService.tableSupportInspect(connIdHex, "null_pk_pos").getSupportInspect()));

        TablesSupportInspectParam nullPkBatch = new TablesSupportInspectParam();
        nullPkBatch.setConnectionId(connIdHex);
        nullPkBatch.setTableNames(List.of("null_pk_pos"));
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-09B",
                "MetadataInstancesServiceImpl#tablesSupportInspect L1466 primaryKeyPosition==null 拆箱抛 NPE",
                NullPointerException.class,
                "getPrimaryKeyPosition()",
                () -> assertFalse(metadataInstancesService.tablesSupportInspect(nullPkBatch).get(0).getSupportInspect()));

        // 缺陷 5C-09C：缺省 is_deleted 字段旧文档被 L1440 is_deleted:false 过滤掉导致 NPE（与 5C-08C 同类根因）
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#38/TM-DEF-TBD-5C-09C",
                "MetadataInstancesServiceImpl#tableSupportInspect L1440 is_deleted:false 过滤缺省字段旧文档导致 NPE",
                NullPointerException.class,
                "getFields()",
                () -> assertTrue(metadataInstancesService.tableSupportInspect(connIdHex, "legacy_pk_no_flag").getSupportInspect()));
    }

    // ==================== TM-07.2-10 ====================

    @Test
    @DisplayName("TM-07.2-10 GET /check/filedIndex 常规索引列、Mongo JSON 索引名与畸形负例边界")
    void tm07_2_10_checkFiledIndexStandardMongoJsonAndNegativeCases() throws Exception {
        ObjectId normalId = insertTableDoc("idx_std", "idx_std", "table", false, null,
                List.of(pkFieldDoc("id", 1)),
                List.of(indexDoc("idx_ab", false, "col_a", "col_b")), null);
        ObjectId mongoJsonId = insertTableDoc("idx_mongo", "idx_mongo", "collection", false, null,
                List.of(pkFieldDoc("id", 1)),
                List.of(new Document("indexName", "idx__{\"key\":{\"tenant\":1,\"uid\":-1}}")
                        .append("columns", List.of(new Document("columnName", "")))), null);
        ObjectId emptyColsId = insertTableDoc("idx_empty_cols", "idx_empty_cols", "table", false, null,
                List.of(pkFieldDoc("id", 1)),
                List.of(new Document("indexName", "idx_empty").append("columns", List.of())), null);
        ObjectId shortNameId = insertTableDoc("idx_short", "idx_short", "collection", false, null,
                List.of(pkFieldDoc("id", 1)),
                List.of(new Document("indexName", "ab")
                        .append("columns", List.of(new Document("columnName", "")))), null);
        ObjectId badJsonId = insertTableDoc("idx_bad_json", "idx_bad_json", "collection", false, null,
                List.of(pkFieldDoc("id", 1)),
                List.of(new Document("indexName", "idx__not-valid-json")
                        .append("columns", List.of(new Document("columnName", "")))), null);

        MvcResult hitStd = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/check/filedIndex")
                                .param("cacheKeys", "col_a,col_b")
                                .param("id", normalId.toHexString()), admin.user()))
                .andExpect(status().isOk()).andReturn();
        MvcResult missStd = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/check/filedIndex")
                                .param("cacheKeys", "col_b,col_a")
                                .param("id", normalId.toHexString()), admin.user()))
                .andExpect(status().isOk()).andReturn();
        MvcResult hitMongo = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/check/filedIndex")
                                .param("cacheKeys", "tenant,uid")
                                .param("id", mongoJsonId.toHexString()), admin.user()))
                .andExpect(status().isOk()).andReturn();

        assertAll("常规索引与 Mongo JSON 索引名精确匹配",
                () -> assertTrue(MAPPER.readTree(hitStd.getResponse().getContentAsString()).path("data").asBoolean()),
                () -> assertFalse(MAPPER.readTree(missStd.getResponse().getContentAsString()).path("data").asBoolean()),
                () -> assertTrue(MAPPER.readTree(hitMongo.getResponse().getContentAsString()).path("data").asBoolean())
        );

        // 三类畸形负例边界验证
        assertThrows(IndexOutOfBoundsException.class,
                () -> metadataInstancesService.checkMetadataInstancesIndex("a", emptyColsId.toHexString()));
        assertThrows(StringIndexOutOfBoundsException.class,
                () -> metadataInstancesService.checkMetadataInstancesIndex("a", shortNameId.toHexString()));
        assertThrows(RuntimeException.class,
                () -> metadataInstancesService.checkMetadataInstancesIndex("a", badJsonId.toHexString()));
    }

    // ==================== TM-07.2-11 ====================

    @Test
    @DisplayName("TM-07.2-11 GET check/table/exist 与 DELETE logic/schema/{taskId} 物理/逻辑模型隔离")
    void tm07_2_11_checkTableExistAndDeleteLogicModelIsolation() throws Exception {
        String taskId = new ObjectId().toHexString();
        insertTableDoc("phys_real", "phys_real", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        // 仅存在同名逻辑表（带 taskId），不得被 checkTableExist 判存在
        insertTableDocWithNode("logic_only", taskId, "node-A");
        // 同任务不同节点与源物理表隔离验证
        insertTableDocWithNode("phys_real", taskId, "node-A");
        insertTableDocWithNode("phys_real", taskId, "node-B");

        MvcResult existPhys = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/check/table/exist")
                                .param("connectionId", connIdHex)
                                .param("tableName", "phys_real"), admin.user()))
                .andExpect(status().isOk()).andReturn();
        MvcResult existLogicOnly = mockMvc.perform(asUser(
                        get("/api/MetadataInstances/check/table/exist")
                                .param("connectionId", connIdHex)
                                .param("tableName", "logic_only"), admin.user()))
                .andExpect(status().isOk()).andReturn();

        assertTrue(MAPPER.readTree(existPhys.getResponse().getContentAsString()).path("data").path("exist").asBoolean());
        assertFalse(MAPPER.readTree(existLogicOnly.getResponse().getContentAsString()).path("data").path("exist").asBoolean(),
                "同名逻辑表不得触发 checkTableExist 假阳性");

        // 删除 node-A 逻辑模型，零影响 node-B 与源物理表
        mockMvc.perform(asUser(
                        delete("/api/MetadataInstances/logic/schema/" + taskId).param("nodeId", "node-A"), admin.user()))
                .andExpect(status().isOk());

        long countNodeA = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .countDocuments(new Document("taskId", taskId).append("nodeId", "node-A"));
        long countNodeB = mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .countDocuments(new Document("taskId", taskId).append("nodeId", "node-B"));
        assertAll("deleteLogicModel 精准清理目标节点逻辑模型，零影响其他节点与源物理模型",
                () -> assertEquals(0L, countNodeA),
                () -> assertEquals(1L, countNodeB),
                () -> assertTrue(metadataInstancesService.checkTableExist(connIdHex, "phys_real", admin.user()))
        );
    }

    // ==================== TM-07.2-12 ====================

    @Test
    @DisplayName("TM-07.2-12 SchemaUtils#inferModelMetaType 优先级与 mergeSchema 索引/约束保留及字段冲突裁决")
    void tm07_2_12_inferModelMetaTypePriorityAndMergeSchemaConflictResolution() {
        assertAll("inferModelMetaType 忽略非继承类型且物理表/集合优先于视图",
                () -> assertEquals("table", SchemaUtils.inferModelMetaType("table", MetaType.processor_node.name(), "unknown")),
                () -> assertEquals("view", SchemaUtils.inferModelMetaType("table", MetaType.processor_node.name(), MetaType.view.name())),
                () -> assertEquals("table", SchemaUtils.inferModelMetaType("view", MetaType.view.name(), MetaType.table.name())),
                () -> assertEquals("collection", SchemaUtils.inferModelMetaType("table", MetaType.mongo_view.name(), MetaType.collection.name()))
        );

        Schema inputA = new Schema();
        inputA.setMetaType(MetaType.view.name());
        Field fAuto = dtoField("shared_col", "varchar(32)", 1, false);
        fAuto.setSource("auto");
        Field fAnalyze = dtoField("analyze_vs_auto", "varchar(10)", 2, false);
        fAnalyze.setSource("job_analyze");
        inputA.setFields(new ArrayList<>(List.of(fAuto, fAnalyze)));
        inputA.setIndices(new ArrayList<>(List.of(uniqueIdx("idx_a"))));
        TapConstraint fk = new TapConstraint("fk_orders_user", TapConstraint.ConstraintType.FOREIGN_KEY);
        inputA.setConstraints(new ArrayList<>(List.of(fk)));

        Schema inputB = new Schema();
        inputB.setMetaType(MetaType.table.name());
        Field fAuto2 = dtoField("analyze_vs_auto", "varchar(64)", 2, false);
        fAuto2.setSource("auto");
        inputB.setFields(new ArrayList<>(List.of(fAuto2)));
        inputB.setIndices(new ArrayList<>(List.of(uniqueIdx("idx_b"))));

        Schema targetExisting = new Schema();
        targetExisting.setMetaType(MetaType.view.name());
        Field fManual = dtoField("shared_col", "varchar(256)", 1, false);
        fManual.setSource("manual");
        targetExisting.setFields(new ArrayList<>(List.of(fManual)));

        Schema merged = SchemaUtils.mergeSchema(List.of(inputA, inputB), targetExisting, true);
        Map<String, Field> map = merged.getFields().stream().collect(Collectors.toMap(Field::getFieldName, f -> f));
        assertAll("mergeSchema 汇总索引与约束、按 manual > auto > job_analyze 裁决并收敛 meta_type",
                () -> assertEquals("table", merged.getMetaType()),
                () -> assertEquals("varchar(256)", map.get("shared_col").getDataType(), "manual 必须战胜 auto"),
                () -> assertEquals("varchar(64)", map.get("analyze_vs_auto").getDataType(), "auto 必须战胜 job_analyze"),
                () -> assertEquals(2, merged.getIndices().size()),
                () -> assertEquals(1, merged.getConstraints().size()),
                () -> assertEquals("fk_orders_user", merged.getConstraints().get(0).getName())
        );
    }

    // ==================== TM-07.2-13 ====================

    @Test
    @DisplayName("TM-07.2-13 findSourceSchemaBySourceIdIgnoreCase 正则转义、findSourceSchemasForStart 7 字段投影与 taskId 隔离")
    void tm07_2_13_ignoreCaseEscapeStartProjectionAndTaskIdIsolation() {
        String taskId = new ObjectId().toHexString();
        insertTableDoc("Orders.Special", "Orders.Special", "table", false, null, List.of(pkFieldDoc("id", 1)),
                List.of(indexDoc("uk_s", true, "id")), null);
        insertTableDoc("OrdersXSpecial", "OrdersXSpecial", "table", false, null, List.of(pkFieldDoc("id", 1)), List.of(), null);
        insertTableDocWithNode("Orders.Special", taskId, "node-1");

        // 1. IgnoreCase 使用 Pattern.quote 防止 Orders.Special 误匹配 OrdersXSpecial
        List<MetadataInstancesDto> ic = metadataInstancesService.findSourceSchemaBySourceIdIgnoreCase(
                connIdHex, List.of("orders.special"), admin.user(), "original_name", "qualified_name");
        assertEquals(1, ic.size());
        assertEquals("Orders.Special", ic.get(0).getOriginalName());

        // 2. findSourceSchemasForStart 仅投影 7 字段（fields.primaryKey 保留，fields.fieldName 为 null；indices.unique 保留，indexName 为 null）
        List<MetadataInstancesDto> startProjected = metadataInstancesService.findSourceSchemasForStart(
                connIdHex, List.of("Orders.Special"), admin.user());
        assertEquals(1, startProjected.size());
        MetadataInstancesDto p = startProjected.get(0);
        assertAll("findSourceSchemasForStart 精确 7 字段投影",
                () -> assertEquals("Orders.Special", p.getOriginalName()),
                () -> assertEquals("table", p.getMetaType()),
                () -> assertTrue(p.getFields().get(0).getPrimaryKey()),
                () -> assertNull(p.getFields().get(0).getFieldName()),
                () -> assertTrue(p.getIndices().get(0).isUnique()),
                () -> assertNull(p.getIndices().get(0).getIndexName())
        );

        // 3. findBySourceIdAndTableNameList(taskId) 与 NeTaskId 严格隔离
        List<MetadataInstancesDto> taskModels = metadataInstancesService.findBySourceIdAndTableNameList(
                connIdHex, List.of("Orders.Special"), admin.user(), taskId);
        List<MetadataInstancesDto> physModels = metadataInstancesService.findBySourceIdAndTableNameListNeTaskId(
                connIdHex, List.of("Orders.Special"), admin.user());
        assertAll("taskId 模型与源物理模型严格隔离",
                () -> assertEquals(1, taskModels.size()),
                () -> assertEquals(taskId, taskModels.get(0).getTaskId()),
                () -> assertEquals(1, physModels.size()),
                () -> assertNull(physModels.get(0).getTaskId())
        );
    }

    // ==================== Helpers ====================

    private ObjectId insertTableDoc(String originalName, String name, String metaType, boolean deleted, String taskId,
                                    List<Document> fields, List<Document> indices, String partitionMasterTableId) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("original_name", originalName)
                .append("name", name)
                .append("meta_type", metaType)
                .append("qualified_name", "T_" + connIdHex + "_" + originalName + (taskId == null ? "" : "_" + taskId) + "_" + id.toHexString())
                .append("sourceType", taskId == null ? SourceTypeEnum.SOURCE.name() : SourceTypeEnum.VIRTUAL.name())
                .append("source", new Document("_id", connIdHex))
                .append("fields", fields)
                .append("indices", indices)
                .append("is_deleted", deleted)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        if (taskId != null) {
            doc.append("taskId", taskId);
        }
        if (partitionMasterTableId != null) {
            doc.append("partitionMasterTableId", partitionMasterTableId);
            doc.append("partitionInfo", new Document("partitionFields", List.of()));
        }
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
        return id;
    }

    private void insertTableDocWithExplicitNullPm(String originalName) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("original_name", originalName)
                .append("name", originalName)
                .append("meta_type", "table")
                .append("qualified_name", "T_" + connIdHex + "_" + originalName)
                .append("sourceType", SourceTypeEnum.SOURCE.name())
                .append("source", new Document("_id", connIdHex))
                .append("fields", List.of(pkFieldDoc("id", 1)))
                .append("indices", List.of())
                .append("partitionMasterTableId", null)
                .append("is_deleted", false)
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId());
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void insertTableDocWithComment(String originalName, String metaType, String comment, boolean deleted, String taskId) {
        ObjectId id = insertTableDoc(originalName, originalName, metaType, deleted, taskId,
                List.of(pkFieldDoc("id", 1)), List.of(), null);
        if (comment != null) {
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                    .updateOne(new Document("_id", id), new Document("$set", new Document("comment", comment)));
        }
    }

    private void insertTableDocWithoutIsDeleted(String originalName) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("original_name", originalName)
                .append("name", originalName)
                .append("meta_type", "table")
                .append("qualified_name", "T_" + connIdHex + "_" + originalName)
                .append("sourceType", SourceTypeEnum.SOURCE.name())
                .append("source", new Document("_id", connIdHex))
                .append("fields", List.of(pkFieldDoc("id", 1)))
                .append("indices", List.of())
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId());
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void insertTableDocWithNode(String originalName, String taskId, String nodeId) {
        ObjectId id = insertTableDoc(originalName, originalName, "table", false, taskId,
                List.of(pkFieldDoc("id", 1)), List.of(), null);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .updateOne(new Document("_id", id), new Document("$set", new Document("nodeId", nodeId)));
    }

    private static Document pkFieldDoc(String name, int pkPos) {
        return new Document("id", new ObjectId().toHexString())
                .append("field_name", name)
                .append("original_field_name", name)
                .append("data_type", "bigint")
                .append("primaryKey", true)
                .append("primary_key_position", pkPos)
                .append("columnPosition", pkPos);
    }

    private static Document plainFieldDoc(String name) {
        return new Document("id", new ObjectId().toHexString())
                .append("field_name", name)
                .append("original_field_name", name)
                .append("data_type", "varchar(64)")
                .append("primaryKey", false)
                .append("primary_key_position", 0)
                .append("columnPosition", 2);
    }

    private static Document indexDoc(String name, boolean unique, String... cols) {
        List<Document> colDocs = new ArrayList<>();
        for (String c : cols) {
            colDocs.add(new Document("columnName", c).append("columnIsAsc", true));
        }
        return new Document("indexName", name).append("unique", unique).append("columns", colDocs);
    }

    private static List<String> extractTableNames(JsonNode root) {
        List<String> names = new ArrayList<>();
        root.path("data").path("items").forEach(item -> names.add(item.path("tableName").asText()));
        names.sort(String::compareTo);
        return names;
    }

    private static List<String> select(List<MetadataInstancesDto> all, String selectType) {
        DatabaseNode node = new DatabaseNode();
        node.setMigrateTableSelectType("expression");
        node.setTableExpression(".*");
        node.setNoPrimaryKeyTableSelectType(selectType);
        return MetadataInstancesFilterUtil.getSelectedOriginalNames(all, node).stream().sorted().toList();
    }

    private static MetadataInstancesDto metaDto(String name, String metaType, boolean hasPk, List<TableIndex> indices) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setOriginalName(name);
        dto.setName(name);
        dto.setMetaType(metaType);
        dto.setFields(List.of(dtoField("id", "bigint", 1, hasPk)));
        dto.setIndices(indices);
        return dto;
    }

    private static Field dtoField(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setId(new ObjectId().toHexString());
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        f.setIsNullable(!pk);
        return f;
    }

    private static TableIndex uniqueIdx(String name) {
        TableIndex idx = new TableIndex();
        idx.setIndexName(name);
        idx.setUnique(true);
        idx.setColumns(List.of(indexCol("id", true)));
        return idx;
    }

    private static TableIndexColumn indexCol(String colName, boolean asc) {
        TableIndexColumn c = new TableIndexColumn();
        c.setColumnName(colName);
        c.setColumnIsAsc(asc);
        return c;
    }
}
