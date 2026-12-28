package com.tapdata.tm.task.dag;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.NodeEnum;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.MigrateAddDateFieldProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateDateProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateUnionProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.vo.FieldInfo;
import com.tapdata.tm.commons.dag.vo.MigrateJsResultVo;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.CapitalizedEnum;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.error.TapDynamicTableNameExCode_35;
import com.tapdata.tm.task.service.impl.TaskNodeServiceImpl;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapConstraint;
import io.tapdata.entity.schema.TapConstraintMapping;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.exception.TapCodeException;
import io.tapdata.testsupport.annotation.TmL1Lite;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-02.4（tapdata/tapdata-baseit#10，PR 必跑，L1-lite 14 条原子用例）：
 * 迁移加工节点模型推演（TableRename / MigrateFieldRename / MigrateDate / MigrateAddDateField /
 * MigrateTypeFilter / MigrateUnion / MigrateScript）。
 */
@TmL1Lite
@Timeout(30)
@DisplayName("TM-02.4 迁移加工节点模型推演与边界契约（L1-lite）")
class MigrateProcessorsSchemaDeductionIT {

    // ==================== TM-02.4-01 ====================

    @Test
    @DisplayName("TM-02.4-01 TableRenameProcessNode 全局改名顺序与自定义映射优先覆盖")
    void tm02_4_01_tableRenameGlobalOrderAndCustomOverride() {
        TableRenameProcessNode node = new TableRenameProcessNode();
        node.setId("tr-1");
        node.setPrefix("pre_");
        node.setSuffix("_suf");
        node.setReplaceBefore("order");
        node.setReplaceAfter("ord");
        node.setTransferCase("toUpperCase");

        // 1. 验证严格顺序：prefix -> suffix -> replaceBefore/replaceAfter -> transferCase
        // "order_item" -> "pre_order_item" -> "pre_order_item_suf" -> "pre_ord_item_suf" -> "PRE_ORD_ITEM_SUF"
        assertEquals("PRE_ORD_ITEM_SUF", node.convertTableName("order_item"));

        TableRenameProcessNode lowerNode = new TableRenameProcessNode();
        lowerNode.setPrefix("PRE_");
        lowerNode.setSuffix("_SUF");
        lowerNode.setReplaceBefore("PRE_A");
        lowerNode.setReplaceAfter("X_a");
        lowerNode.setTransferCase("toLowerCase");
        // 若先 replace 后 prefix 无法匹配 "PRE_A"，借此验证 prefix 在 replace 之前执行
        assertEquals("x_a_suf", lowerNode.convertTableName("A"));

        // 2. 自定义映射覆盖全局规则，并同步更新 schema.name/originalName 与 options.includes，保留 ancestorsName
        LinkedHashSet<TableRenameTableInfo> customMappings = new LinkedHashSet<>();
        customMappings.add(new TableRenameTableInfo("users", "users", "custom_users_v2"));
        node.setTableNames(customMappings);

        Schema s1 = schema("order_item", field("id", "INT", 1, true));
        Schema s2 = schema("users", field("id", "INT", 1, true));
        DAG.Options options = new DAG.Options();
        options.setIncludes(new ArrayList<>(Arrays.asList("order_item", "users", "untouched")));

        List<Schema> output = node.mergeSchema(Collections.singletonList(Arrays.asList(s1, s2)), null, options);
        assertEquals(2, output.size());

        Schema outOrder = output.get(0);
        assertEquals("PRE_ORD_ITEM_SUF", outOrder.getName());
        assertEquals("PRE_ORD_ITEM_SUF", outOrder.getOriginalName());
        assertEquals("order_item", outOrder.getAncestorsName());

        Schema outUsers = output.get(1);
        assertEquals("custom_users_v2", outUsers.getName());
        assertEquals("custom_users_v2", outUsers.getOriginalName());
        assertEquals("users", outUsers.getAncestorsName());

        assertEquals(Arrays.asList("PRE_ORD_ITEM_SUF", "custom_users_v2", "untouched"), options.getIncludes());
    }

    // ==================== TM-02.4-02 ====================

    @Test
    @DisplayName("TM-02.4-02 TableRenameProcessNode 自定义表名与改名 DDL 冲突抛错误码 35006")
    void tm02_4_02_tableRenameCustomMappingConflictsWithRenameDdl() {
        TableRenameProcessNode node = new TableRenameProcessNode();
        node.setPrefix("global_");
        LinkedHashSet<TableRenameTableInfo> mappings = new LinkedHashSet<>();
        mappings.add(new TableRenameTableInfo("orders", "orders", "ods_orders"));
        mappings.add(new TableRenameTableInfo("blank_target", "blank_target", "   "));
        node.setTableNames(mappings);

        Map<String, TableRenameTableInfo> originalMap = node.originalMap();

        // 1. isRenameDDL = true 命中自定义映射抛 TapCodeException(35006)
        TapCodeException ex = assertThrows(TapCodeException.class,
                () -> node.convertTableName(originalMap, "orders", true));
        assertEquals(TapDynamicTableNameExCode_35.RENAME_DDL_CONFLICTS_WITH_CUSTOM_TABLE_NAME, ex.getCode());
        assertEquals("35006", ex.getCode());

        // 2. isRenameDDL = false 返回 currentTableName
        assertEquals("ods_orders", node.convertTableName(originalMap, "orders", false));

        // 3. currentTableName 为空白时回退原 tableName（不走全局 prefix）
        assertEquals("blank_target", node.convertTableName(originalMap, "blank_target", false));

        // 4. 未命中自定义映射时走全局规则（isRenameDDL=true 也不抛 35006）
        assertEquals("global_payments", node.convertTableName(originalMap, "payments", true));
    }

    // ==================== TM-02.4-03 ====================

    @Test
    @DisplayName("TM-02.4-03 TableRenameProcessNode 同步重写分区主表 ID 与外键引用表名")
    void tm02_4_03_tableRenameUpdatesPartitionMasterIdAndForeignKeyReferences() {
        TableRenameProcessNode node = new TableRenameProcessNode();
        node.setPrefix("ods_");
        LinkedHashSet<TableRenameTableInfo> mappings = new LinkedHashSet<>();
        mappings.add(new TableRenameTableInfo("parent_tbl", "parent_tbl", "custom_parent"));
        node.setTableNames(mappings);

        Schema masterPartition = schema("part_master", field("id", "INT", 1, true));
        masterPartition.setPartitionMasterTableId("part_master");

        Schema childPartition = schema("part_child_2026", field("id", "INT", 1, true));
        childPartition.setPartitionMasterTableId("part_master");

        TapConstraint fkToCustomParent = new TapConstraint("fk_parent", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("parent_tbl")
                .add(new TapConstraintMapping().foreignKey("parent_id").referenceKey("id"));
        TapConstraint fkToGlobalRenamed = new TapConstraint("fk_dept", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("dept")
                .add(new TapConstraintMapping().foreignKey("dept_id").referenceKey("id"));
        TapConstraint uniqueConstraint = new TapConstraint("uk_code", TapConstraint.ConstraintType.UNIQUE)
                .referencesTable("dept");
        masterPartition.setConstraints(new ArrayList<>(Arrays.asList(fkToCustomParent, fkToGlobalRenamed, uniqueConstraint)));

        List<Schema> output = node.mergeSchema(
                Collections.singletonList(Arrays.asList(masterPartition, childPartition)), null, new DAG.Options());

        Schema outMaster = output.get(0);
        assertEquals("ods_part_master", outMaster.getName());
        assertEquals("ods_part_master", outMaster.getPartitionMasterTableId(), "分区主表名等于 partitionMasterTableId 时必须同步改名");
        assertEquals("custom_parent", outMaster.getConstraints().get(0).getReferencesTableName());
        assertEquals("ods_dept", outMaster.getConstraints().get(1).getReferencesTableName());
        assertEquals("dept", outMaster.getConstraints().get(2).getReferencesTableName(), "非 FOREIGN_KEY 约束不应被重写引用表名");

        Schema outChild = output.get(1);
        assertEquals("ods_part_child_2026", outChild.getName());
        assertEquals("part_master", outChild.getPartitionMasterTableId(), "子表 name != partitionMasterTableId 时保持原值");
    }

    // ==================== TM-02.4-04 ====================

    @Test
    @DisplayName("TM-02.4-04 TableRenameProcessNode 重复 originTableName/currentTableName 冲突边界")
    void tm02_4_04_tableRenameDuplicateKeyConflictBoundaries() {
        // 1. 重复 originTableName -> originalMap 抛 IllegalStateException
        TableRenameProcessNode dupOriginNode = new TableRenameProcessNode();
        LinkedHashSet<TableRenameTableInfo> dupOrigin = new LinkedHashSet<>();
        dupOrigin.add(new TableRenameTableInfo("t1", "prev_1", "target_1"));
        dupOrigin.add(new TableRenameTableInfo("t1", "prev_2", "target_2"));
        dupOriginNode.setTableNames(dupOrigin);
        assertThrows(IllegalStateException.class, dupOriginNode::originalMap);
        assertEquals(2, dupOriginNode.currentMap().size());

        // 2. 重复 currentTableName -> currentMap 抛 IllegalStateException
        TableRenameProcessNode dupCurrentNode = new TableRenameProcessNode();
        LinkedHashSet<TableRenameTableInfo> dupCurrent = new LinkedHashSet<>();
        dupCurrent.add(new TableRenameTableInfo("t1", "prev_same", "same_target"));
        dupCurrent.add(new TableRenameTableInfo("t2", "prev_same", "same_target"));
        dupCurrentNode.setTableNames(dupCurrent);
        assertThrows(IllegalStateException.class, dupCurrentNode::currentMap);

        // 3. previousMap 采用循环 put 后写覆盖
        Map<String, TableRenameTableInfo> prevMap = dupCurrentNode.previousMap();
        assertEquals(1, prevMap.size());
        assertEquals("t2", prevMap.get("prev_same").getOriginTableName());
    }

    // ==================== TM-02.4-05 ====================

    @Test
    @DisplayName("TM-02.4-05 MigrateFieldRenameProcessorNode 全局/表级/字段级三级改名叠加与软删")
    void tm02_4_05_migrateFieldRenameThreeTierStackingAndSoftDelete() {
        // 1. 验证三级叠加：fieldsOperation(全局) -> tableFieldInfo.operation(表级) -> fieldInfo.targetFieldName(字段级) + isShow=false 软删
        MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
        node.setId("mfr-1");
        node.setFieldsOperation(new Operation("g_", "_end", CapitalizedEnum.UPPER.getValue()));

        LinkedList<FieldInfo> fieldInfos = new LinkedList<>();
        fieldInfos.add(new FieldInfo("custom_col", "FinalCustomCol", true, null));
        fieldInfos.add(new FieldInfo("hidden_col", null, false, null));
        TableFieldInfo tableInfo = new TableFieldInfo("qn_orders", "orders", "orders",
                new Operation("t_", "_tail", CapitalizedEnum.LOWER.getValue()), fieldInfos);
        node.setFieldsMapping(new LinkedList<>(Collections.singletonList(tableInfo)));

        Schema orders = schema("orders",
                field("normal_col", "VARCHAR(32)", 1, false),
                field("custom_col", "VARCHAR(32)", 2, false),
                field("hidden_col", "VARCHAR(32)", 3, false));
        Schema otherTable = schema("other_tbl", field("alpha_col", "VARCHAR(32)", 1, false));

        List<Schema> out = node.mergeSchema(Collections.singletonList(Arrays.asList(orders, otherTable)), null, new DAG.Options());
        Map<String, Field> orderFields = out.get(0).getFields().stream()
                .collect(Collectors.toMap(Field::getOriginalFieldName, f -> f));

        // normal_col: 全局 -> G_NORMAL_COL_END -> 表级 -> t_g_normal_col_end_tail
        assertEquals("t_g_normal_col_end_tail", orderFields.get("normal_col").getFieldName());
        assertFalse(orderFields.get("normal_col").isDeleted());
        // custom_col: 字段级 targetFieldName 覆盖全局+表级
        assertEquals("FinalCustomCol", orderFields.get("custom_col").getFieldName());
        assertFalse(orderFields.get("custom_col").isDeleted());
        // hidden_col: isShow=false 软删
        assertTrue(orderFields.get("hidden_col").isDeleted());
        // other_tbl 仅走全局
        assertEquals("G_ALPHA_COL_END", out.get(1).getFields().get(0).getFieldName());

        // 2. 验证 CapitalizedEnum 全部 4 种转换模式：UPPER / LOWER / SNAKE / CAMEL
        assertEquals("ORDER_ID", applyGlobalCapitalized(CapitalizedEnum.UPPER, "order_id"));
        assertEquals("order_id", applyGlobalCapitalized(CapitalizedEnum.LOWER, "ORDER_ID"));
        assertEquals("order_item_id", applyGlobalCapitalized(CapitalizedEnum.SNAKE, "orderItemId"));
        assertEquals("orderItemId", applyGlobalCapitalized(CapitalizedEnum.CAMEL, "order_item_id"));
    }

    private String applyGlobalCapitalized(CapitalizedEnum mode, String inputField) {
        MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
        node.setFieldsOperation(new Operation(null, null, mode.getValue()));
        Schema s = schema("t", field(inputField, "VARCHAR(32)", 1, false));
        List<Schema> out = node.mergeSchema(Collections.singletonList(Collections.singletonList(s)), null, new DAG.Options());
        return out.get(0).getFields().get(0).getFieldName();
    }

    // ==================== TM-02.4-06 ====================

    @Test
    @DisplayName("TM-02.4-06 MigrateFieldRenameProcessorNode 结合 tableRenameRelationMap 重映射及空列表 NPE 边界")
    void tm02_4_06_migrateFieldRenameWithTableRenameMapAndNullFieldsMappingDefect() {
        // 1. 正常路径：上游表改名后 options.tableRenameRelationMap 驱动 ApplyConfig 刷新 previousTableName 匹配改名后模型
        MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
        TableFieldInfo tableInfo = new TableFieldInfo("qn_orders", "orders", "orders",
                new Operation("f_", null, null), new LinkedList<>());
        node.setFieldsMapping(new LinkedList<>(Collections.singletonList(tableInfo)));

        Schema renamedSchema = schema("ods_orders", field("amount", "DECIMAL", 1, false));
        renamedSchema.setAncestorsName("orders");
        DAG.Options options = new DAG.Options();
        options.setTableRenameRelationMap(Map.of("orders", "ods_orders"));

        List<Schema> out = node.mergeSchema(Collections.singletonList(Collections.singletonList(renamedSchema)), null, options);
        assertEquals("ods_orders", tableInfo.getPreviousTableName(), "ApplyConfig 应按 originTableName 刷新 previousTableName");
        assertEquals("f_amount", out.get(0).getFields().get(0).getFieldName());

        // 2. 仅配置全局 fieldsOperation（fieldsMapping == null）且上游存在 tableRenameRelationMap 时安全生效不抛 NPE
        MigrateFieldRenameProcessorNode globalOnlyNode = new MigrateFieldRenameProcessorNode();
        globalOnlyNode.setFieldsOperation(new Operation("g_", null, null));
        globalOnlyNode.setFieldsMapping(null);
        Schema schemaForGlobal = schema("ods_orders", field("amount", "DECIMAL", 1, false));
        DAG.Options optionsWithRenameMap = new DAG.Options();
        optionsWithRenameMap.setTableRenameRelationMap(Map.of("orders", "ods_orders"));

        List<Schema> globalOut = globalOnlyNode.mergeSchema(
                Collections.singletonList(Collections.singletonList(schemaForGlobal)), null, optionsWithRenameMap);
        assertEquals("g_amount", globalOut.get(0).getFields().get(0).getFieldName());
    }

    // ==================== TM-02.4-07 ====================

    @Test
    @DisplayName("TM-02.4-07 MigrateFieldRenameProcessorNode 外键与被引用外键级联改名/删约束及 TAP-13224 兜底")
    void tm02_4_07_migrateFieldRenameForeignKeyCascadeAndTap13224Drop() {
        MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();

        // 表 child: col_fk -> col_fk_renamed, col_drop -> 软删(isShow=false)
        TableFieldInfo childCfg = new TableFieldInfo("qn_child", "child", "child", null, new LinkedList<>(Arrays.asList(
                new FieldInfo("col_fk", "col_fk_renamed", true, null),
                new FieldInfo("col_drop", null, false, null)
        )));
        // 被引用表 parent: ref_id -> ref_id_v2, ref_del -> 软删
        TableFieldInfo parentCfg = new TableFieldInfo("qn_parent", "parent", "parent", null, new LinkedList<>(Arrays.asList(
                new FieldInfo("ref_id", "ref_id_v2", true, null),
                new FieldInfo("ref_del", null, false, null)
        )));
        // 用全局后缀验证被引用外键按每表仅执行一次（不会按 child 字段数重复拼接后缀）
        TableFieldInfo refOnceCfg = new TableFieldInfo("qn_ref_once", "ref_once", "ref_once",
                new Operation(null, "_v1", null), new LinkedList<>());
        node.setFieldsMapping(new LinkedList<>(Arrays.asList(childCfg, parentCfg, refOnceCfg)));

        Schema child = schema("child",
                field("id", "INT", 1, true),
                field("col_fk", "INT", 2, false),
                field("col_drop", "INT", 3, false),
                field("col_ref_once", "INT", 4, false),
                field("col_ref_del", "INT", 5, false));

        TapConstraint fkRenameBoth = new TapConstraint("fk_rename_both", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("parent")
                .add(new TapConstraintMapping().foreignKey("col_fk").referenceKey("ref_id"));
        TapConstraint fkDropLocal = new TapConstraint("fk_drop_local", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("parent")
                .add(new TapConstraintMapping().foreignKey("col_drop").referenceKey("ref_id"));
        TapConstraint fkDropRef = new TapConstraint("fk_drop_ref", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("parent")
                .add(new TapConstraintMapping().foreignKey("col_ref_del").referenceKey("ref_del"));
        TapConstraint fkRefOnce = new TapConstraint("fk_ref_once", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("ref_once")
                .add(new TapConstraintMapping().foreignKey("col_ref_once").referenceKey("pk"));
        // TAP-13224: referenceKey == null 必须直接丢弃
        TapConstraint fkNullRefKey = new TapConstraint("fk_null_ref", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("parent")
                .add(new TapConstraintMapping().foreignKey("id").referenceKey(null));
        child.setConstraints(new ArrayList<>(Arrays.asList(fkRenameBoth, fkDropLocal, fkDropRef, fkRefOnce, fkNullRefKey)));

        List<Schema> out = node.mergeSchema(Collections.singletonList(Collections.singletonList(child)), null, new DAG.Options());
        Map<String, TapConstraint> remaining = out.get(0).getConstraints().stream()
                .collect(Collectors.toMap(TapConstraint::getName, c -> c));

        assertEquals(Set.of("fk_rename_both", "fk_ref_once"), remaining.keySet(),
                "删除本表外键列、删除被引用列以及 referenceKey==null(TAP-13224) 的约束均须移除");

        TapConstraintMapping renamedMapping = remaining.get("fk_rename_both").getMappingFields().get(0);
        assertEquals("col_fk_renamed", renamedMapping.getForeignKey());
        assertEquals("ref_id_v2", renamedMapping.getReferenceKey());

        // child 有 5 个字段，但 ref_once 的 referenceKey 只应追加一次 "_v1"
        assertEquals("pk_v1", remaining.get("fk_ref_once").getMappingFields().get(0).getReferenceKey());
    }

    // ==================== TM-02.4-08 ====================

    @Test
    @DisplayName("TM-02.4-08 MigrateFieldRenameProcessorNode#fieldDdlEvent 改名 DDL 回调正向同步与单次命中边界")
    void tm02_4_08_migrateFieldRenameFieldDdlEventReverseAssignmentBoundary() throws Exception {
        MigrateFieldRenameProcessorNode node = new MigrateFieldRenameProcessorNode();
        FieldInfo firstMatch = new FieldInfo("before_col", "custom_target_1", true, null);
        FieldInfo secondSameName = new FieldInfo("before_col", "custom_target_2", true, null);
        TableFieldInfo table1 = new TableFieldInfo("qn_t1", "origin_t1", "prev_t1", null,
                new LinkedList<>(Arrays.asList(firstMatch, secondSameName)));
        FieldInfo otherTableField = new FieldInfo("before_col", "other_target", true, null);
        TableFieldInfo table2 = new TableFieldInfo("qn_t2", "origin_t2", "prev_t2", null,
                new LinkedList<>(Collections.singletonList(otherTableField)));
        node.setFieldsMapping(new LinkedList<>(Arrays.asList(table1, table2)));

        TapAlterFieldNameEvent ddl = new TapAlterFieldNameEvent()
                .nameChange(ValueChange.create("before_col", "after_col"));
        ddl.setTableId("prev_t1");

        node.fieldDdlEvent(ddl);

        assertEquals("after_col", firstMatch.getSourceFieldName());
        assertEquals("before_col", secondSameName.getSourceFieldName(), "命中第一条后立即 return，不继续修改同表后续条目");
        assertEquals("before_col", otherTableField.getSourceFieldName(), "不匹配 previousTableName 的表不受影响");
    }

    // ==================== TM-02.4-09 ====================

    @Test
    @DisplayName("TM-02.4-09 MigrateDateProcessorNode#mergeSchema 虚拟模型优先与输入透传合并")
    void tm02_4_09_migrateDateProcessorMergeSchemaVirtualPriorityAndPassThrough() {
        MigrateDateProcessorNode node = new MigrateDateProcessorNode();
        node.setDataTypes(Arrays.asList("DATETIME", "TIMESTAMP"));
        node.setAdd(true);
        node.setHours(8);

        Schema in1 = schema("t1", field("ts", "DATETIME", 1, false));
        Schema in2 = schema("t2", field("created_at", "TIMESTAMP", 1, false));
        Schema virtualSchema = schema("virtual_t", field("v_col", "VARCHAR(16)", 1, false));

        // 1. schemas 非空时优先原样返回 schemas
        List<Schema> virtualOut = node.mergeSchema(
                Collections.singletonList(Arrays.asList(in1, in2)),
                Collections.singletonList(virtualSchema),
                new DAG.Options());
        assertEquals(1, virtualOut.size());
        assertSame(virtualSchema, virtualOut.get(0));

        // 2. schemas 为空时扁平合并全部 inputSchemas 且不改写字段类型或值
        List<Schema> mergedOut = node.mergeSchema(
                Arrays.asList(Collections.singletonList(in1), Collections.singletonList(in2)),
                Collections.emptyList(),
                new DAG.Options());
        assertEquals(2, mergedOut.size());
        assertEquals("DATETIME", mergedOut.get(0).getFields().get(0).getDataType());
        assertEquals("TIMESTAMP", mergedOut.get(1).getFields().get(0).getDataType());
    }

    // ==================== TM-02.4-10 ====================

    @Test
    @DisplayName("TM-02.4-10 MigrateAddDateFieldProcessorNode 新增日期字段幂等性与构造函数类型缺陷")
    void tm02_4_10_migrateAddDateFieldIdempotencyAndConstructorTypeDefect() {
        MigrateAddDateFieldProcessorNode node = new MigrateAddDateFieldProcessorNode();
        node.setId("add-date-1");

        // 1. dateFieldName 为空不改模型
        Schema blankTest = schema("t_blank", field("id", "INT", 1, true));
        List<Schema> blankOut = node.mergeSchema(Collections.singletonList(Collections.singletonList(blankTest)), null, new DAG.Options());
        assertEquals(1, blankOut.get(0).getFields().size());

        // 2. 非空时新增 Date 字段，属性完整且同名字段已存在时幂等不重复添加
        node.setDateFieldName("etl_sync_time");
        Schema fresh = schema("t_fresh", field("id", "INT", 1, true));
        Schema alreadyHas = schema("t_dup", field("id", "INT", 1, true), field("etl_sync_time", "VARCHAR(32)", 2, false));

        List<Schema> out = node.mergeSchema(Collections.singletonList(Arrays.asList(fresh, alreadyHas)), null, new DAG.Options());

        List<Field> freshFields = out.get(0).getFields();
        assertEquals(2, freshFields.size());
        Field added = freshFields.get(1);
        assertEquals("etl_sync_time", added.getFieldName());
        assertEquals("Date", added.getDataType());
        assertEquals("job_analyze", added.getSource());
        assertEquals(Boolean.FALSE, added.getPrimaryKey());
        assertEquals(Boolean.FALSE, added.getIsNullable());
        assertNotNull(added.getTapType(), "新增日期字段必须携带 tapType");
        assertInstanceOf(TapDateTime.class, JsonUtil.parseJsonUseJackson(added.getTapType(), TapType.class));

        // 再次调用依然幂等
        node.mergeSchema(Collections.singletonList(out), null, new DAG.Options());
        assertEquals(2, out.get(0).getFields().size(), "重复调用 mergeSchema 不得重复添加同名日期字段");
        assertEquals(2, out.get(1).getFields().size(), "已存在同名字段的表不得重复添加");

        // 3. 无参构造器默认 type 与 @NodeType 一致
        MigrateAddDateFieldProcessorNode freshConstructed = new MigrateAddDateFieldProcessorNode();
        assertNotNull(freshConstructed.getType(), "前置哨兵：构造后 type 非空");
        assertEquals("migrate_add_date_field_processor", freshConstructed.getType(),
                "MigrateAddDateFieldProcessorNode 默认 type 应为 migrate_add_date_field_processor");
    }

    // ==================== TM-02.4-11 ====================

    @Test
    @DisplayName("TM-02.4-11 MigrateTypeFilterProcessorNode 去括号类型匹配软删与过滤映射记录")
    void tm02_4_11_migrateTypeFilterRemoveBracketsSoftDeleteAndMapRecord() {
        MigrateTypeFilterProcessorNode node = new MigrateTypeFilterProcessorNode();
        node.setId("tf-1");

        // 1. filterTypes 为空直接透传
        Schema passThrough = schema("t_pass", field("c1", "varchar(255)", 1, false));
        List<Schema> emptyFilterOut = node.mergeSchema(
                Collections.singletonList(Collections.singletonList(passThrough)), null, new DAG.Options());
        assertFalse(emptyFilterOut.get(0).getFields().get(0).isDeleted());
        assertTrue(node.getFieldTypeFilterMap().isEmpty());

        // 2. 非空时经 RemoveBracketsUtil.removeBrackets 去括号匹配，置 deleted=true 并记录 fieldTypeFilterMap
        node.setFilterTypes(Arrays.asList("varchar", "decimal"));
        Schema s = schema("orders",
                field("id", "bigint(20)", 1, true),
                field("memo", "varchar(255)", 2, false),
                field("amount", "decimal(10,2)", 3, false));
        List<Schema> filtered = node.mergeSchema(Collections.singletonList(Collections.singletonList(s)), null, new DAG.Options());

        Map<String, Field> fieldMap = filtered.get(0).getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, f -> f));
        assertFalse(fieldMap.get("id").isDeleted());
        assertTrue(fieldMap.get("memo").isDeleted());
        assertTrue(fieldMap.get("amount").isDeleted());

        Map<String, FieldInfo> recorded = node.getFieldTypeFilterMap().get("orders");
        assertNotNull(recorded);
        assertEquals(Set.of("memo", "amount"), recorded.keySet());
        assertEquals("memo", recorded.get("memo").getSourceFieldName());
        assertNull(recorded.get("memo").getTargetFieldName());
        assertEquals(Boolean.FALSE, recorded.get("memo").getIsShow());
        assertEquals("varchar(255)", recorded.get("memo").getType());
        assertEquals("decimal(10,2)", recorded.get("amount").getType());
    }

    // ==================== TM-02.4-12 ====================

    @Test
    @DisplayName("TM-02.4-12 MigrateUnionProcessorNode 多表合并单表重写三元表名及 checkUnionProcess 联动")
    void tm02_4_12_migrateUnionMergeSingleTableAndCheckUnionProcess() {
        MigrateUnionProcessorNode union1 = new MigrateUnionProcessorNode();
        union1.setId("union-1");
        union1.setTableName("mid_union");

        // 1. inputSchemas 为空返回空列表
        assertTrue(union1.mergeSchema(Collections.emptyList(), null, new DAG.Options()).isEmpty());

        // 2. 多表合并单表并重写 name/originalName/ancestorsName
        Schema t1 = schema("orders_2025", field("id", "INT", 1, true), field("a", "VARCHAR(32)", 2, false));
        Schema t2 = schema("orders_2026", field("id", "INT", 1, true), field("b", "VARCHAR(32)", 2, false));
        List<Schema> mutableInput = new ArrayList<>(Arrays.asList(t1, t2));
        List<Schema> merged = union1.mergeSchema(Collections.singletonList(mutableInput), null, new DAG.Options());

        assertEquals(1, merged.size());
        Schema single = merged.get(0);
        assertEquals("mid_union", single.getName());
        assertEquals("mid_union", single.getOriginalName());
        assertEquals("mid_union", single.getAncestorsName());
        Set<String> mergedFieldNames = single.getFields().stream().map(Field::getFieldName).collect(Collectors.toSet());
        assertTrue(mergedFieldNames.containsAll(Arrays.asList("id", "a", "b")));

        // 3. TaskNodeServiceImpl#checkUnionProcess：对非脚本下游收敛为最后 Union 节点 tableName；对脚本节点不收敛
        DatabaseNode src = new DatabaseNode();
        src.setId("src");
        MigrateUnionProcessorNode union2 = new MigrateUnionProcessorNode();
        union2.setId("union-2");
        union2.setTableName("final_union_table");
        MigrateFieldRenameProcessorNode nonScriptDownstream = new MigrateFieldRenameProcessorNode();
        nonScriptDownstream.setId("field-rename");
        StandardMigrateJsProcessorNode scriptDownstream = new StandardMigrateJsProcessorNode();
        scriptDownstream.setId("script-node");
        DatabaseNode tgt = new DatabaseNode();
        tgt.setId("tgt");

        Dag rawDag = new Dag();
        rawDag.setNodes(Arrays.asList(src, union1, union2, nonScriptDownstream, scriptDownstream, tgt));
        rawDag.setEdges(Arrays.asList(
                new Edge("src", "union-1"),
                new Edge("union-1", "union-2"),
                new Edge("union-2", "field-rename"),
                new Edge("field-rename", "script-node"),
                new Edge("script-node", "tgt")));
        DAG dag = DAG.build(rawDag);

        TaskNodeServiceImplAccessor accessor = new TaskNodeServiceImplAccessor();
        List<String> nonScriptTables = new ArrayList<>(Arrays.asList("orders_2025", "orders_2026"));
        accessor.invokeCheckUnionProcess(dag, "field-rename", nonScriptTables);
        assertEquals(Collections.singletonList("final_union_table"), nonScriptTables,
                "非脚本下游节点应收敛为最后一个 MigrateUnionProcessorNode 的 tableName");

        List<String> scriptTables = new ArrayList<>(Arrays.asList("orders_2025", "orders_2026"));
        accessor.invokeCheckUnionProcess(dag, "script-node", scriptTables);
        assertEquals(Arrays.asList("orders_2025", "orders_2026"), scriptTables,
                "MigrateScriptProcessNode 节点不触发 checkUnionProcess 收敛");
    }

    // ==================== TM-02.4-13 ====================

    @Test
    @DisplayName("TM-02.4-13 MigrateScriptProcessNode 脚本操作集应用与 newFieldOrder 新增字段尾排")
    void tm02_4_13_migrateScriptLoadSchemaAllOpsAndNewFieldOrder() {
        for (String jsType : Arrays.asList("migrate_js_processor", "standard_migrate_js_processor")) {
            ObjectId taskId = new ObjectId();
            String srcConnId = new ObjectId().toHexString();
            String tgtConnId = new ObjectId().toHexString();

            Map<String, Object> src = new LinkedHashMap<>();
            src.put("id", "src");
            src.put("type", "database");
            src.put("name", "src");
            src.put("connectionId", srcConnId);
            src.put("databaseType", "MySQL");
            src.put("migrateTableSelectType", "custom");
            src.put("tableNames", Collections.singletonList("orders"));

            Map<String, Object> js = new LinkedHashMap<>();
            js.put("id", "js");
            js.put("type", jsType);
            js.put("name", "js");
            js.put("script", "function process(record){ return record; }");
            js.put("newFieldOrder", Arrays.asList("z_first", "a_second"));

            Map<String, Object> tgt = new LinkedHashMap<>();
            tgt.put("id", "tgt");
            tgt.put("type", "database");
            tgt.put("name", "tgt");
            tgt.put("connectionId", tgtConnId);
            tgt.put("databaseType", "MySQL");

            DAG dag = DAG.build(JsonUtil.parseJsonUseJackson(
                    JsonUtil.toJsonUseJackson(Map.of(
                            "nodes", Arrays.asList(src, js, tgt),
                            "edges", Arrays.asList(Map.of("source", "src", "target", "js"), Map.of("source", "js", "target", "tgt"))
                    )), Dag.class));
            dag.setTaskId(taskId);
            dag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

            Field idField = field("id", "INT", 1, true);
            idField.setComment("origin_id_comment");
            Field dropCol = field("obsolete_col", "VARCHAR(32)", 2, false);
            Field convertCol = field("amount", "VARCHAR(32)", 3, false);
            convertCol.setComment("origin_amount_comment");
            Field newPkCol = field("biz_key", "VARCHAR(64)", 4, false);

            Schema sourceSchema = schema("orders", idField, dropCol, convertCol, newPkCol);
            // idx_mixed 含被删除列 obsolete_col（悬空列裁剪且保留原索引元数据）；idx_drop_only 全悬空（整条索引裁剪）；
            // uk_partial_removed 为唯一索引且含被删除列（禁止裁剪为窄唯一索引，必须整条移除）；idx_removed 被 REMOVE_INDEX 指定删除
            TableIndex idxMixed = tableIndex("idx_mixed", "obsolete_col", "biz_key");
            idxMixed.setClustered("NO");
            idxMixed.setIndexType("BTREE");
            idxMixed.setIndexSourceType("MYSQL");
            idxMixed.setDbIndexDescriptionJson("{\"origin\":\"idx_mixed\"}");
            TableIndex ukPartial = tableIndex("uk_partial_removed", "obsolete_col", "biz_key");
            ukPartial.setUnique(true);
            sourceSchema.setIndices(new ArrayList<>(Arrays.asList(
                    idxMixed,
                    tableIndex("idx_drop_only", "obsolete_col"),
                    ukPartial,
                    tableIndex("idx_removed", "amount")
            )));

            TapField convertedTapField = tapField("amount", "DECIMAL(18,2)", 3, false, new TapNumber());
            TapField createdA = tapField("a_second", "DATETIME", 20, false, new TapDateTime());
            TapField createdZ = tapField("z_first", "VARCHAR(32)", 21, false, new TapString());
            TapField createdUnlisted = tapField("extra_unlisted", "INT", 22, false, new TapNumber());

            TapIndex addedTapIndex = new TapIndex().name("idx_added_by_js")
                    .indexField(new TapIndexField().name("biz_key").fieldAsc(true));
            TapIndex removedTapIndex = new TapIndex().name("idx_removed");

            List<MigrateJsResultVo> jsOps = Arrays.asList(
                    new MigrateJsResultVo("REMOVE", "obsolete_col", null, null),
                    new MigrateJsResultVo("CONVERT", "amount", convertedTapField, null),
                    new MigrateJsResultVo("CREATE", "a_second", createdA, null),
                    new MigrateJsResultVo("CREATE", "extra_unlisted", createdUnlisted, null),
                    new MigrateJsResultVo("CREATE", "z_first", createdZ, null),
                    new MigrateJsResultVo("UN_SET_PK", "id", null, null),
                    new MigrateJsResultVo("SET_PK", "biz_key", null, null),
                    new MigrateJsResultVo("ADD_INDEX", null, null, addedTapIndex),
                    new MigrateJsResultVo("REMOVE_INDEX", null, null, removedTapIndex)
            );

            Map<String, List<Schema>> saved = new HashMap<>();
            DAGDataServiceImpl storage = mockStorage(taskId, srcConnId, tgtConnId, dag,
                    Collections.singletonList(sourceSchema), jsOps, saved);

            DAG.Options opts = new DAG.Options();
            opts.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            opts.setBatchNum(100);
            opts.setUuid("10001");
            Map<String, ?> errors = dag.transformSchema(null, storage, opts);
            assertTrue(errors.isEmpty(), jsType + " 推演不应报错: " + errors);

            Schema jsOut = saved.get("js").get(0);
            List<Field> activeFields = jsOut.getFields().stream().filter(f -> !f.isDeleted()).collect(Collectors.toList());
            List<String> orderedNames = activeFields.stream().map(Field::getFieldName).collect(Collectors.toList());
            List<Integer> orderedPos = activeFields.stream().map(Field::getColumnPosition).collect(Collectors.toList());

            // 验证 REMOVE/CONVERT/CREATE/newFieldOrder 尾排与 1..N 重编
            assertEquals(Arrays.asList("id", "amount", "biz_key", "extra_unlisted", "z_first", "a_second"), orderedNames,
                    jsType + " 新增字段顺序与未列入清单字段相对位置不符");
            assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6), orderedPos);

            Map<String, Field> byName = activeFields.stream().collect(Collectors.toMap(Field::getFieldName, f -> f));
            // 原字段元信息保留 + UN_SET_PK / SET_PK / CONVERT 生效
            assertEquals("origin_id_comment", byName.get("id").getComment());
            assertFalse(Boolean.TRUE.equals(byName.get("id").getPrimaryKey()));
            assertEquals("DECIMAL(18,2)", byName.get("amount").getDataType());
            assertEquals("origin_amount_comment", byName.get("amount").getComment());
            assertTrue(Boolean.TRUE.equals(byName.get("biz_key").getPrimaryKey()));

            // 悬空索引列裁剪：idx_mixed 仅留 biz_key 且保留原索引元数据，idx_drop_only 与部分列被删的唯一索引 uk_partial_removed 被整条移除
            Map<String, TableIndex> idxMap = jsOut.getIndices().stream()
                    .collect(Collectors.toMap(TableIndex::getIndexName, i -> i));
            assertTrue(idxMap.containsKey("idx_mixed"));
            assertEquals(Collections.singletonList("biz_key"),
                    idxMap.get("idx_mixed").getColumns().stream().map(TableIndexColumn::getColumnName).collect(Collectors.toList()));
            assertEquals("NO", idxMap.get("idx_mixed").getClustered());
            assertEquals("BTREE", idxMap.get("idx_mixed").getIndexType());
            assertEquals("MYSQL", idxMap.get("idx_mixed").getIndexSourceType());
            assertEquals("{\"origin\":\"idx_mixed\"}", idxMap.get("idx_mixed").getDbIndexDescriptionJson());
            assertFalse(idxMap.containsKey("idx_drop_only"), "全悬空列的索引必须被移除");
            assertFalse(idxMap.containsKey("uk_partial_removed"), "部分列被删的唯一索引不得裁剪成窄唯一索引");

            // ADD_INDEX 新增索引保留且 REMOVE_INDEX 删除索引彻底移除
            assertTrue(idxMap.containsKey("idx_added_by_js"),
                    "ADD_INDEX 新增索引 idx_added_by_js 应在输出模型保留，实际 indices=" + idxMap.keySet());
            assertFalse(idxMap.containsKey("idx_removed"),
                    "REMOVE_INDEX 删除的索引 idx_removed 不应再出现在输出模型，实际 indices=" + idxMap.keySet());
        }
    }

    // ==================== TM-02.4-14 ====================

    @Test
    @DisplayName("TM-02.4-14 MigrateScriptProcessNode 无法试运行时基于上次输出叠加 4 类字段级 DDL 及不匹配回退")
    void tm02_4_14_migrateScriptFallbackMergeWithPreviousOutputAcrossAllFourFieldDdls() throws Exception {
        ObjectId taskId = new ObjectId();
        String srcConnId = new ObjectId().toHexString();
        String tgtConnId = new ObjectId().toHexString();

        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", "src");
        src.put("type", "database");
        src.put("name", "src");
        src.put("connectionId", srcConnId);
        src.put("databaseType", "MySQL");
        src.put("migrateTableSelectType", "custom");
        src.put("tableNames", Collections.singletonList("orders"));

        Map<String, Object> js = new LinkedHashMap<>();
        js.put("id", "js");
        js.put("type", "standard_migrate_js_processor");
        js.put("name", "js");
        js.put("script", "function process(r){ return r; }");

        Map<String, Object> tgt = new LinkedHashMap<>();
        tgt.put("id", "tgt");
        tgt.put("type", "database");
        tgt.put("name", "tgt");
        tgt.put("connectionId", tgtConnId);
        tgt.put("databaseType", "MySQL");

        DAG dag = DAG.build(JsonUtil.parseJsonUseJackson(
                JsonUtil.toJsonUseJackson(Map.of(
                        "nodes", Arrays.asList(src, js, tgt),
                        "edges", Arrays.asList(Map.of("source", "src", "target", "js"), Map.of("source", "js", "target", "tgt"))
                )), Dag.class));
        dag.setTaskId(taskId);
        dag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

        List<Field> sourceFields = new ArrayList<>(Arrays.asList(
                field("id", "INT", 1, true),
                field("name", "VARCHAR(32)", 2, false),
                field("drop_by_js", "VARCHAR(16)", 3, false)
        ));

        Map<String, List<Schema>> saved = new HashMap<>();
        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setName("ddl-fallback-it");
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setTransformTaskId(new ObjectId().toHexString());
        taskDto.setDag(dag);

        when(storage.getTaskId()).thenReturn(taskId);
        when(storage.getTaskById(anyString())).thenReturn(taskDto);
        when(storage.getTaskById(isNull())).thenReturn(taskDto);
        when(storage.getJsResult(anyString(), anyString(), any())).thenReturn(null);
        when(storage.getDataSource(eq(srcConnId))).thenReturn(connection(srcConnId, "MySQL"));
        when(storage.getDataSource(eq(tgtConnId))).thenReturn(connection(tgtConnId, "MySQL"));
        when(storage.loadSchema(any(), eq(new ObjectId(srcConnId)), anyList(), any()))
                .thenAnswer(inv -> Collections.singletonList(schema("orders", sourceFields.stream()
                        .map(f -> JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(f), Field.class))
                        .toArray(Field[]::new))));
        when(storage.loadSchema(any(), eq(new ObjectId(tgtConnId)), anyList(), any())).thenAnswer(inv -> new ArrayList<>());

        // 启动试运行保存过的 JS 输出：已删 drop_by_js，已新增 js_tag
        MetadataInstancesDto prevMeta = new MetadataInstancesDto();
        prevMeta.setName("orders");
        prevMeta.setOriginalName("orders");
        prevMeta.setAncestorsName("orders");
        prevMeta.setFields(new ArrayList<>(Arrays.asList(
                field("id", "INT", 1, true),
                field("name", "VARCHAR(32)", 2, false),
                field("js_tag", "VARCHAR(16)", 3, false)
        )));
        when(storage.getSchemaByNodeAndTableName(eq("js"), eq("orders"))).thenReturn(prevMeta);
        doAnswer(inv -> {
            List<Schema> list = inv.getArgument(2);
            Node<?> n = inv.getArgument(4);
            saved.put(n.getId(), list);
            return list;
        }).when(storage).createOrUpdateSchema(any(), any(), anyList(), any(), any());

        // 1. TapNewFieldEvent：叠加新列且保留 js_tag、不复活 drop_by_js
        sourceFields.add(field("col_new", "VARCHAR(64)", 4, false));
        TapNewFieldEvent addEvent = new TapNewFieldEvent().field(new TapField("col_new", "VARCHAR(64)"));
        addEvent.setTableId("orders");
        runDdlStep(dag, storage, addEvent);
        assertEquals(Set.of("id", "name", "js_tag", "col_new"), activeNames(saved.get("js").get(0)));

        // 清空内存 outputSchema，验证从 lastSavedOutputSchema 继续接续（不丢 col_new）
        dag.getNodes().forEach(n -> {
            n.setSchema(null);
            n.setOutputSchema(null);
        });

        // 2. TapAlterFieldAttributesEvent：变更 name 类型，保留 js_tag 与 col_new
        sourceFields.stream().filter(f -> "name".equals(f.getFieldName())).findFirst().orElseThrow().setDataType("VARCHAR(128)");
        TapAlterFieldAttributesEvent alterAttr = new TapAlterFieldAttributesEvent()
                .fieldName("name")
                .dataType(ValueChange.create("VARCHAR(32)", "VARCHAR(128)"));
        alterAttr.setTableId("orders");
        runDdlStep(dag, storage, alterAttr);
        Schema afterAttr = saved.get("js").get(0);
        assertEquals(Set.of("id", "name", "js_tag", "col_new"), activeNames(afterAttr));
        assertEquals("VARCHAR(128)", afterAttr.getFields().stream()
                .filter(f -> "name".equals(f.getFieldName())).findFirst().orElseThrow().getDataType());

        // 3. TapAlterFieldNameEvent：name -> full_name，保留 js_tag 与 col_new
        Field nameField = sourceFields.stream().filter(f -> "name".equals(f.getFieldName())).findFirst().orElseThrow();
        nameField.setFieldName("full_name");
        nameField.setOriginalFieldName("full_name");
        TapAlterFieldNameEvent alterName = new TapAlterFieldNameEvent()
                .nameChange(ValueChange.create("name", "full_name"));
        alterName.setTableId("orders");
        runDdlStep(dag, storage, alterName);
        assertEquals(Set.of("id", "full_name", "js_tag", "col_new"), activeNames(saved.get("js").get(0)));

        // 4. TapDropFieldEvent：删除 col_new，保留 js_tag 与 full_name
        sourceFields.removeIf(f -> "col_new".equals(f.getFieldName()));
        TapDropFieldEvent dropEvent = new TapDropFieldEvent().fieldName("col_new");
        dropEvent.setTableId("orders");
        runDdlStep(dag, storage, dropEvent);
        assertEquals(Set.of("id", "full_name", "js_tag"), activeNames(saved.get("js").get(0)));

        // 5. 表不匹配回退输入模型
        TapNewFieldEvent wrongTable = new TapNewFieldEvent().field(new TapField("ghost", "INT"));
        wrongTable.setTableId("unknown_table");
        runDdlStep(dag, storage, wrongTable);
        assertEquals(Set.of("id", "full_name", "drop_by_js"), activeNames(saved.get("js").get(0)),
                "DDL 表名不匹配时必须回退输入模型");

        // 6. 字段在输入模型中不存在时回退输入模型
        TapNewFieldEvent missingField = new TapNewFieldEvent().field(new TapField("missing_in_input", "INT"));
        missingField.setTableId("orders");
        runDdlStep(dag, storage, missingField);
        assertEquals(Set.of("id", "full_name", "drop_by_js"), activeNames(saved.get("js").get(0)),
                "DDL 新增字段在输入模型中不存在时必须回退输入模型");
    }

    // ==================== TM-02.4-15 ====================

    @Test
    @DisplayName("TM-02.4-15 真实 DAGDataServiceImpl 链路：上游软删列剔除唯一索引、同名重建不继承旧元数据且经 fromPdk 保留存量索引元数据")
    void tm02_4_15_realDagDataServicePreservesIndexMetadataDropsSoftDeletedUniqueAndIsolatesRebuiltIndex() {
        ObjectId taskId = new ObjectId();
        String srcConnId = new ObjectId().toHexString();
        String tgtConnId = new ObjectId().toHexString();

        Map<String, Object> src = new LinkedHashMap<>();
        src.put("id", "src");
        src.put("type", "database");
        src.put("name", "src");
        src.put("connectionId", srcConnId);
        src.put("databaseType", "MySQL");
        src.put("migrateTableSelectType", "custom");
        src.put("tableNames", Collections.singletonList("orders"));

        Map<String, Object> typeFilter = new LinkedHashMap<>();
        typeFilter.put("id", "tf");
        typeFilter.put("type", "migrate_field_mod_type_filter_processor");
        typeFilter.put("name", "type-filter");
        typeFilter.put("filterTypes", Collections.singletonList("blob"));

        Map<String, Object> js = new LinkedHashMap<>();
        js.put("id", "js");
        js.put("type", "migrate_js_processor");
        js.put("name", "js");
        js.put("script", "function process(r){ return r; }");

        Map<String, Object> tgt = new LinkedHashMap<>();
        tgt.put("id", "tgt");
        tgt.put("type", "database");
        tgt.put("name", "tgt");
        tgt.put("connectionId", tgtConnId);
        tgt.put("databaseType", "MySQL");

        DAG dag = DAG.build(JsonUtil.parseJsonUseJackson(
                JsonUtil.toJsonUseJackson(Map.of(
                        "nodes", Arrays.asList(src, typeFilter, js, tgt),
                        "edges", Arrays.asList(
                                Map.of("source", "src", "target", "tf"),
                                Map.of("source", "tf", "target", "js"),
                                Map.of("source", "js", "target", "tgt"))
                )), Dag.class));
        dag.setTaskId(taskId);
        dag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

        DataSourceConnectionDto srcConn = connection(srcConnId, "MySQL");
        srcConn.setDefinitionPdkId("mysql");
        srcConn.setDefinitionGroup("mysql");
        srcConn.setDefinitionVersion("1.0");
        srcConn.setDefinitionBuildNumber("1");
        DataSourceConnectionDto tgtConn = connection(tgtConnId, "MySQL");
        tgtConn.setDefinitionPdkId("mysql");
        tgtConn.setDefinitionGroup("mysql");
        tgtConn.setDefinitionVersion("1.0");
        tgtConn.setDefinitionBuildNumber("1");

        DataSourceDefinitionDto mysqlDef = new DataSourceDefinitionDto();
        mysqlDef.setType("MySQL");
        mysqlDef.setPdkId("mysql");
        mysqlDef.setGroup("mysql");
        mysqlDef.setVersion("1.0");
        mysqlDef.setBuildNumber(1);
        mysqlDef.setScope("public");
        mysqlDef.setExpression("{\"int\":{\"to\":\"TapNumber\"},\"varchar($byte)\":{\"byte\":65535,\"to\":\"TapString\"},\"blob\":{\"to\":\"TapBinary\"}}");

        MetadataInstancesDto srcDbMeta = buildDbMeta(srcConn);
        MetadataInstancesDto tgtDbMeta = buildDbMeta(tgtConn);

        MetadataInstancesDto ordersMeta = new MetadataInstancesDto();
        ordersMeta.setId(new ObjectId());
        ordersMeta.setName("orders");
        ordersMeta.setOriginalName("orders");
        ordersMeta.setMetaType("table");
        ordersMeta.setDatabaseId(srcDbMeta.getId().toHexString());
        SourceDto srcSourceDto = new SourceDto();
        srcSourceDto.set_id(srcConnId);
        srcSourceDto.setDatabase_type("MySQL");
        ordersMeta.setSource(srcSourceDto);
        ordersMeta.setQualifiedName(MetaDataBuilderUtils.generateQualifiedName("table", srcConn, "orders"));
        ordersMeta.setFields(new ArrayList<>(Arrays.asList(
                field("id", "int", 1, true),
                field("del_blob", "blob", 2, false),
                field("keep_col", "varchar(32)", 3, false)
        )));

        TableIndex ukKeep = tableIndex("uk_keep", "id");
        ukKeep.setUnique(true);
        ukKeep.setClustered("YES");
        ukKeep.setIndexType("BTREE");
        ukKeep.setIndexSourceType("MYSQL");
        ukKeep.setDbIndexDescriptionJson("{\"desc\":\"uk_keep\"}");

        TableIndex ukRefSoftDeleted = tableIndex("uk_soft_del", "id", "del_blob");
        ukRefSoftDeleted.setUnique(true);
        TableIndex cukRefSoftDeleted = tableIndex("cuk_soft_del", "del_blob", "keep_col");
        cukRefSoftDeleted.setCoreUnique(true);

        TableIndex idxRebuild = tableIndex("idx_rebuild", "id");
        idxRebuild.setClustered("YES");
        idxRebuild.setIndexType("HASH");
        idxRebuild.setIndexSourceType("MYSQL");
        idxRebuild.setDbIndexDescriptionJson("{\"old\":\"idx_rebuild\"}");

        ordersMeta.setIndices(new ArrayList<>(Arrays.asList(ukKeep, ukRefSoftDeleted, cukRefSoftDeleted, idxRebuild)));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setName("real-dag-index-it");
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setTransformTaskId(new ObjectId().toHexString());
        taskDto.setDag(dag);

        List<MigrateJsResultVo> jsOps = Arrays.asList(
                new MigrateJsResultVo("CREATE", "js_extra", tapField("js_extra", "varchar(16)", 4, false, new TapString()), null),
                new MigrateJsResultVo("REMOVE_INDEX", null, null, new TapIndex().name("idx_rebuild")),
                new MigrateJsResultVo("ADD_INDEX", null, null,
                        new TapIndex().name("idx_rebuild").indexField(new TapIndexField().name("keep_col").fieldAsc(true)))
        );

        TransformerWsMessageDto wsDto = new TransformerWsMessageDto();
        wsDto.setTaskDto(taskDto);
        wsDto.setMetadataInstancesDtoList(Arrays.asList(srcDbMeta, tgtDbMeta, ordersMeta));
        wsDto.setDataSourceMap(Map.of(srcConnId, srcConn, tgtConnId, tgtConn));
        wsDto.setDefinitionDtoMap(Map.of("MySQL", mysqlDef));
        wsDto.setTransformerDtoMap(new HashMap<>());
        wsDto.setUserId("it-user");
        wsDto.setUserName("it-user");

        DAGDataServiceImpl realStorage = new DAGDataServiceImpl(wsDto) {
            @Override
            public List<MigrateJsResultVo> getJsResult(String jsNodeId, String virtualTargetId, TaskDto taskDto) {
                return jsOps;
            }
        };

        DAG.Options opts = new DAG.Options();
        opts.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        opts.setBatchNum(100);
        opts.setUuid("20001");
        Map<String, ?> errors = dag.transformSchema(null, realStorage, opts);
        assertTrue(errors.isEmpty(), "真实 DAGDataServiceImpl 推演不应报错: " + errors);

        // 1. 断言 JS 节点与 Target 节点输出模型（经真实 processFieldToDB + PdkSchemaConvert.fromPdk）
        Node<?> jsNode = dag.getNode("js");
        Node<?> tgtNode = dag.getNode("tgt");
        @SuppressWarnings("unchecked")
        List<Schema> jsOutSchemas = (List<Schema>) jsNode.getOutputSchema();
        @SuppressWarnings("unchecked")
        List<Schema> tgtOutSchemas = (List<Schema>) tgtNode.getOutputSchema();
        assertNotNull(jsOutSchemas);
        assertNotNull(tgtOutSchemas);
        assertExpectedRealIndices(jsOutSchemas.get(0).getIndices(), "js outputSchema");
        assertExpectedRealIndices(tgtOutSchemas.get(0).getIndices(), "tgt outputSchema");

        // 2. 断言待持久化 MetadataInstancesDto（batchInsertMetaDataList）完整保留已校验索引元数据
        MetadataInstancesDto persistedTgtDto = realStorage.getBatchInsertMetaDataList().stream()
                .filter(m -> "tgt".equals(m.getNodeId()) && "orders".equals(m.getOriginalName()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未找到目标节点待持久化 DTO"));
        assertExpectedRealIndices(persistedTgtDto.getIndices(), "persisted target DTO");
    }

    private static MetadataInstancesDto buildDbMeta(DataSourceConnectionDto conn) {
        MetadataInstancesDto db = new MetadataInstancesDto();
        db.setId(new ObjectId());
        db.setMetaType("database");
        db.setName("db_" + conn.getId().toHexString());
        db.setOriginalName("db_" + conn.getId().toHexString());
        SourceDto source = new SourceDto();
        source.set_id(conn.getId().toHexString());
        source.setDatabase_type(conn.getDatabase_type());
        db.setSource(source);
        db.setQualifiedName(MetaDataBuilderUtils.generateQualifiedName("database", conn, null));
        return db;
    }

    private static void assertExpectedRealIndices(List<TableIndex> indices, String label) {
        assertNotNull(indices, label + " indices 不应为空");
        Map<String, TableIndex> byName = indices.stream()
                .collect(Collectors.toMap(TableIndex::getIndexName, i -> i));
        assertEquals(Set.of("uk_keep", "idx_rebuild"), byName.keySet(),
                label + " 应剔除引用上游软删除列的唯一/核心唯一索引并保留有效索引");

        TableIndex keep = byName.get("uk_keep");
        assertEquals("YES", keep.getClustered(), label + " clustered 不得被 fromPdk 覆写为 false");
        assertEquals("BTREE", keep.getIndexType(), label + " indexType 不得丢失");
        assertEquals("MYSQL", keep.getIndexSourceType(), label + " indexSourceType 不得丢失");
        assertEquals("{\"desc\":\"uk_keep\"}", keep.getDbIndexDescriptionJson(), label + " dbIndexDescriptionJson 不得丢失");

        TableIndex rebuilt = byName.get("idx_rebuild");
        assertEquals(Collections.singletonList("keep_col"),
                rebuilt.getColumns().stream().map(TableIndexColumn::getColumnName).collect(Collectors.toList()),
                label + " 同名重建索引列应为新定义");
        assertNull(rebuilt.getClustered(), label + " 同名重建索引不得继承旧 clustered");
        assertNull(rebuilt.getIndexType(), label + " 同名重建索引不得继承旧 indexType");
        assertNull(rebuilt.getIndexSourceType(), label + " 同名重建索引不得继承旧 indexSourceType");
        assertNull(rebuilt.getDbIndexDescriptionJson(), label + " 同名重建索引不得继承旧 dbIndexDescriptionJson");
    }

    private static void runDdlStep(DAG dag, DAGDataServiceImpl storage, io.tapdata.entity.event.ddl.TapDDLEvent ddl) throws Exception {
        dag.filedDdlEvent("src", ddl);
        DAG.Options opts = new DAG.Options();
        opts.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        opts.setBatchNum(100);
        opts.setUuid(String.valueOf(System.nanoTime()));
        Map<String, ?> errors = dag.transformSchema(null, storage, opts);
        assertTrue(errors.isEmpty(), "DDL 推演失败: " + errors);
    }

    private static DAGDataServiceImpl mockStorage(
            ObjectId taskId,
            String srcConnId,
            String tgtConnId,
            DAG dag,
            List<Schema> sources,
            List<MigrateJsResultVo> jsOps,
            Map<String, List<Schema>> saved) {
        DAGDataServiceImpl storage = mock(DAGDataServiceImpl.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskId);
        taskDto.setName("script-ops-it");
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setTransformTaskId(new ObjectId().toHexString());
        taskDto.setDag(dag);
        when(storage.getTaskId()).thenReturn(taskId);
        when(storage.getTaskById(anyString())).thenReturn(taskDto);
        when(storage.getTaskById(isNull())).thenReturn(taskDto);
        when(storage.getJsResult(anyString(), anyString(), any())).thenReturn(jsOps);
        when(storage.getDataSource(eq(srcConnId))).thenReturn(connection(srcConnId, "MySQL"));
        when(storage.getDataSource(eq(tgtConnId))).thenReturn(connection(tgtConnId, "MySQL"));
        when(storage.loadSchema(any(), eq(new ObjectId(srcConnId)), anyList(), any()))
                .thenAnswer(inv -> sources.stream()
                        .map(s -> JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(s), Schema.class))
                        .collect(Collectors.toList()));
        when(storage.loadSchema(any(), eq(new ObjectId(tgtConnId)), anyList(), any())).thenAnswer(inv -> new ArrayList<>());
        doAnswer(inv -> {
            List<Schema> list = inv.getArgument(2);
            Node<?> n = inv.getArgument(4);
            saved.put(n.getId(), list);
            return list;
        }).when(storage).createOrUpdateSchema(any(), any(), anyList(), any(), any());
        return storage;
    }

    private static DataSourceConnectionDto connection(String id, String dbType) {
        DataSourceConnectionDto conn = new DataSourceConnectionDto();
        conn.setId(new ObjectId(id));
        conn.setDatabase_type(dbType);
        conn.setName(dbType);
        return conn;
    }

    private static Field field(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setPreviousFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        return f;
    }

    private static TapField tapField(String name, String dataType, int pos, boolean pk, TapType tapType) {
        TapField tf = new TapField(name, dataType).pos(pos);
        tf.setPrimaryKey(pk);
        if (pk) {
            tf.setPrimaryKeyPos(1);
        }
        tf.setTapType(tapType);
        return tf;
    }

    private static Schema schema(String tableName, Field... fields) {
        Schema s = new Schema();
        s.setName(tableName);
        s.setOriginalName(tableName);
        s.setAncestorsName(tableName);
        s.setDatabaseId(new ObjectId().toHexString());
        s.setFields(new ArrayList<>(Arrays.asList(fields)));
        return s;
    }

    private static TableIndex tableIndex(String indexName, String... columnNames) {
        TableIndex index = new TableIndex();
        index.setIndexName(indexName);
        List<TableIndexColumn> cols = new ArrayList<>();
        for (String col : columnNames) {
            TableIndexColumn c = new TableIndexColumn();
            c.setColumnName(col);
            c.setColumnIsAsc(true);
            cols.add(c);
        }
        index.setColumns(cols);
        return index;
    }

    private static Set<String> activeNames(Schema schema) {
        return schema.getFields().stream()
                .filter(f -> !f.isDeleted())
                .map(Field::getFieldName)
                .collect(Collectors.toSet());
    }

    private static final class TaskNodeServiceImplAccessor extends TaskNodeServiceImpl {
        void invokeCheckUnionProcess(DAG dag, String nodeId, List<String> tableNames) {
            super.checkUnionProcess(dag, nodeId, tableNames);
        }
    }
}
