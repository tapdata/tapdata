package com.tapdata.tm.task.dag;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.deduction.rule.ChangeRuleStage;
import com.tapdata.tm.commons.dag.deduction.rule.FieldStage;
import com.tapdata.tm.commons.dag.deduction.rule.NodeStage;
import com.tapdata.tm.commons.dag.deduction.rule.TableStage;
import com.tapdata.tm.commons.dag.deduction.rule.field.FieldOfDataType;
import com.tapdata.tm.commons.dag.deduction.rule.field.FieldOfMultiDataType;
import com.tapdata.tm.commons.dag.deduction.rule.field.InFieldStage;
import com.tapdata.tm.commons.dag.deduction.rule.node.InNodeStage;
import com.tapdata.tm.commons.dag.deduction.rule.node.NodeOfDataType;
import com.tapdata.tm.commons.dag.deduction.rule.node.NodeOfMultiDataType;
import com.tapdata.tm.commons.dag.dynamic.CouplingLocation;
import com.tapdata.tm.commons.dag.dynamic.DynamicTableConfig;
import com.tapdata.tm.commons.dag.dynamic.DynamicTableNameUtil;
import com.tapdata.tm.commons.dag.dynamic.DynamicTableResult;
import com.tapdata.tm.commons.dag.dynamic.DynamicTableRule;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.vo.FieldChangeRule;
import com.tapdata.tm.commons.dag.vo.FieldChangeRuleGroup;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import com.tapdata.tm.error.TapDynamicTableNameExCode_35;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.mapping.TypeExprResult;
import io.tapdata.entity.mapping.type.TapStringMapping;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-02.5（tapdata/tapdata-baseit#11，PR 改动触发，L1-lite 12 条原子用例）：
 * FieldChangeRuleGroup 4 级覆盖优先级与 MultiDataType 长度倍率重算、
 * ChangeRuleStage / FieldStage / NodeStage / TableStage 推演规则分发，
 * 以及 DynamicTableNameUtil / TableNode 动态表名生成与防重复拼接契约。
 */
@Tag(ItTags.TM_L1_LITE)
@Tag(ItTags.CARRIER_L1_LITE)
@Tag(ItTags.PR_ON_CHANGE)
@Timeout(30)
@DisplayName("TM-02.5 字段改型规则推演与动态表名核心契约（L1-lite）")
class FieldChangeRuleAndDynamicTableIT {

    private static final String VARCHAR_EXPR = """
            {
              "varchar($byte)": {"byte": 65535, "to": "TapString"},
              "text": {"byte": 65535, "to": "TapString"},
              "int": {"to": "TapNumber"}
            }
            """;

    // ==================== TM-02.5-01 ====================

    @Test
    @DisplayName("TM-02.5-01 FieldChangeRuleGroup#getRule 优先级（Field > Node）与同域后写覆盖")
    void tm02_5_01_fieldRuleOverridesNodeRuleAndLastWriteWins() {
        FieldChangeRuleGroup group = new FieldChangeRuleGroup();

        FieldChangeRule nodeOld = nodeDataTypeRule("node-r1", "n1", "varchar(32)", "varchar(64)");
        FieldChangeRule nodeNew = nodeDataTypeRule("node-r2", "n1", "varchar(32)", "varchar(128)");
        FieldChangeRule fieldOld = fieldDataTypeRule("field-r1", "n1", "orders", "name", "varchar(32)", "varchar(200)");
        FieldChangeRule fieldNew = fieldDataTypeRule("field-r2", "n1", "orders", "name", "varchar(32)", "varchar(256)");

        group.addAll("n1", Arrays.asList(nodeOld, nodeNew, fieldOld, fieldNew));

        // 1. Field 与 Node 同命中 -> Field 胜出，且同域后写覆盖（field-r2 胜出）
        FieldChangeRule hitField = group.getRule("n1", "orders", "name", "varchar(32)", null);
        assertNotNull(hitField);
        assertEquals("field-r2", hitField.getId());

        // 2. 仅命中 Node 域 -> 同域后写覆盖（node-r2 胜出）
        FieldChangeRule hitNode = group.getRule("n1", "orders", "other_col", "varchar(32)", null);
        assertNotNull(hitNode);
        assertEquals("node-r2", hitNode.getId());

        // 3. 未匹配 nodeId -> 返回 null
        assertNull(group.getRule("unknown-node", "orders", "name", "varchar(32)", null));
    }

    // ==================== TM-02.5-02 ====================

    @Test
    @DisplayName("TM-02.5-02 FieldChangeRuleGroup#getRule 中 Field 规则 ancestorsName 通配与表级隔离")
    void tm02_5_02_fieldRuleAncestorsWildcardTableIsolationAndPrecedence() {
        FieldChangeRuleGroup group = new FieldChangeRuleGroup();
        FieldChangeRule wildcard = fieldDataTypeRule("wild-r", "n1", null, "memo", "varchar(32)", "text");
        FieldChangeRule exactOrders = fieldDataTypeRule("orders-r", "n1", "orders", "memo", "varchar(32)", "varchar(512)");
        group.add("n1", wildcard);
        group.add("n1", exactOrders);

        // 1. 精确表规则后添加 -> 对 orders 覆盖先添加的通配规则
        FieldChangeRule forOrders = group.getRule("n1", "orders", "memo", "varchar(32)", null);
        assertNotNull(forOrders);
        assertEquals("orders-r", forOrders.getId());

        // 2. 任意其他表命中通配规则且不串 orders 规则
        FieldChangeRule forUsers = group.getRule("n1", "users", "memo", "varchar(32)", null);
        assertNotNull(forUsers);
        assertEquals("wild-r", forUsers.getId());

        // 3. 仅有精确表规则时对其他表严格隔离返回 null
        FieldChangeRuleGroup isolated = new FieldChangeRuleGroup();
        isolated.add("n1", exactOrders);
        assertNull(isolated.getRule("n1", "users", "memo", "varchar(32)", null));
        assertEquals("orders-r", isolated.getRule("n1", "orders", "memo", "varchar(32)", null).getId());
    }

    // ==================== TM-02.5-03 ====================

    @Test
    @DisplayName("TM-02.5-03 Scope.Table 规则在 getRule 与 TableStage 中当前未生效契约验证")
    void tm02_5_03_scopeTableRuleInactiveInGetRuleAndTableStage() {
        FieldChangeRuleGroup group = new FieldChangeRuleGroup();
        FieldChangeRule tableRule = new FieldChangeRule();
        tableRule.setId("tbl-r1");
        tableRule.setScope(FieldChangeRule.Scope.Table);
        tableRule.setNamespace(new String[]{"n1", "orders", "name"});
        tableRule.setType(FieldChangeRule.Type.DataType);
        tableRule.setAccept("varchar(32)");
        tableRule.setResult(Map.of("dataType", "varchar(128)", "tapType", "{\"type\":7}"));
        group.add("n1", tableRule);

        // 1. getRule 返回 null 且 process 不改字段
        assertNull(group.getRule("n1", "orders", "name", "varchar(32)", null));
        Field f = field("name", "varchar(32)", Field.SOURCE_AUTO);
        group.process("n1", "orders", f, DefaultExpressionMatchingMap.map(VARCHAR_EXPR));
        assertEquals("varchar(32)", f.getDataType());
        assertNull(f.getChangeRuleId());

        // 2. 直接调用 TableStage#change 为空实现，不修改字段 source 或 dataType
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setFields(Collections.singletonList(f));
        new TableStage().change(Collections.singletonList(tableRule), dto);
        assertEquals("varchar(32)", f.getDataType());
        assertEquals(Field.SOURCE_AUTO, f.getSource());
    }

    // ==================== TM-02.5-04 ====================

    @Test
    @DisplayName("TM-02.5-04 FieldChangeRuleGroup#process 之 DataType 改型与 changeRuleId 回填")
    void tm02_5_04_optionsProcessRuleAppliesDataTypeAndRecordsChangeRuleId() {
        FieldChangeRuleGroup group = new FieldChangeRuleGroup();
        String expectedTapType = PdkSchemaConvert.getJsonParser().toJson(new TapString(256L, false));
        FieldChangeRule rule = new FieldChangeRule();
        rule.setId("rule-dt-100");
        rule.setScope(FieldChangeRule.Scope.Field);
        rule.setNamespace(new String[]{"target-node", "orders", "title"});
        rule.setType(FieldChangeRule.Type.DataType);
        rule.setAccept("varchar(32)");
        rule.setResult(Map.of("dataType", "varchar(256)", "tapType", expectedTapType));
        group.add("target-node", rule);

        DAG.Options options = new DAG.Options();
        options.setFieldChangeRules(group);

        Field matched = field("title", "varchar(32)", Field.SOURCE_AUTO);
        Field untouched = field("other", "int", Field.SOURCE_AUTO);
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setNodeId("target-node");
        dto.setAncestorsName("orders");
        dto.setFields(Arrays.asList(matched, untouched));

        options.processRule(dto, DefaultExpressionMatchingMap.map(VARCHAR_EXPR));

        assertEquals("varchar(256)", matched.getDataType());
        assertEquals(expectedTapType, matched.getTapType());
        assertEquals("rule-dt-100", matched.getChangeRuleId());

        assertEquals("int", untouched.getDataType());
        assertNull(untouched.getChangeRuleId());

        // Field 级与 Node 级存在 type == null 损坏规则时通过 process() 跳过并命中后续有效规则
        FieldChangeRuleGroup groupWithNullType = new FieldChangeRuleGroup();
        groupWithNullType.add("target-node", fieldDataTypeRule("valid-field", "target-node", "orders", "title", "varchar(32)", "varchar(128)"));
        FieldChangeRule brokenField = fieldDataTypeRule("broken-field", "target-node", "orders", "title", "varchar(32)", "varchar(999)");
        brokenField.setType(null);
        groupWithNullType.add("target-node", brokenField);

        groupWithNullType.add("target-node", nodeDataTypeRule("valid-node", "target-node", "varchar(32)", "varchar(64)"));
        FieldChangeRule brokenNode = nodeDataTypeRule("broken-node", "target-node", "varchar(32)", "varchar(888)");
        brokenNode.setType(null);
        groupWithNullType.add("target-node", brokenNode);

        DefaultExpressionMatchingMap exprMap = DefaultExpressionMatchingMap.map(VARCHAR_EXPR);
        Field f1 = field("title", "varchar(32)", Field.SOURCE_AUTO);
        assertDoesNotThrow(() -> groupWithNullType.process("target-node", "orders", f1, exprMap));
        assertEquals("varchar(128)", f1.getDataType());
        assertEquals("valid-field", f1.getChangeRuleId());

        Field f2 = field("subtitle", "varchar(32)", Field.SOURCE_AUTO);
        assertDoesNotThrow(() -> groupWithNullType.process("target-node", "orders", f2, exprMap));
        assertEquals("varchar(64)", f2.getDataType());
        assertEquals("valid-node", f2.getChangeRuleId());
    }

    // ==================== TM-02.5-05 ====================

    @Test
    @DisplayName("TM-02.5-05 MutiDataType 字符串长度倍率重算与 CommonUtils.ignoreAnyError 吞异常边界")
    void tm02_5_05_mutiDataTypeLengthScalingAndErrorSwallowBoundary() {
        DefaultExpressionMatchingMap matchingMap = DefaultExpressionMatchingMap.map(VARCHAR_EXPR);
        TypeExprResult<DataMap> expr = matchingMap.get("varchar(50)");
        assertNotNull(expr);
        assertEquals("50", expr.getParams().get("byte"));
        assertInstanceOf(TapStringMapping.class, expr.getValue().get("_tapMapping"));

        FieldChangeRuleGroup group = new FieldChangeRuleGroup();
        FieldChangeRule multiRule = new FieldChangeRule();
        multiRule.setId("multi-2x");
        multiRule.setScope(FieldChangeRule.Scope.Node);
        multiRule.setNamespace(new String[]{"n1"});
        multiRule.setType(FieldChangeRule.Type.MutiDataType);
        multiRule.setAccept("varchar");
        multiRule.setMultiple(2.5d);
        group.add("n1", multiRule);

        // 1. 正常字符串长度倍率重算：50 * 2.5 = 125，核验 dataType、tapType.bytes 与 changeRuleId 同步更新
        Field f = field("desc", "varchar(50)", Field.SOURCE_AUTO);
        f.setTapType(PdkSchemaConvert.getJsonParser().toJson(new TapString(50L, false)));
        group.process("n1", "orders", f, matchingMap);

        assertEquals("varchar(125)", f.getDataType(),
                "L103-105 原地修改 tapType.bytes 后 fromTapType 必须产出新长度类型 varchar(125)");
        TapType parsed = PdkSchemaConvert.getJsonParser().fromJson(f.getTapType(), TapType.class);
        assertInstanceOf(TapString.class, parsed);
        assertEquals(125L, ((TapString) parsed).getBytes());
        assertEquals("multi-2x", f.getChangeRuleId());

        // 2. 核验 L101 CommonUtils.ignoreAnyError(..., "XXX") 吞异常边界：byte 参数非数字时 Long.parseLong 失败被静默吞掉且不改原字段
        DefaultExpressionMatchingMap badByteMap = DefaultExpressionMatchingMap.map(
                "{\"varchar($byte)\": {\"byte\": 65535, \"to\": \"TapString\"}}");
        Field badByteField = field("bad", "varchar(notanumber)", Field.SOURCE_AUTO);
        String originTapType = PdkSchemaConvert.getJsonParser().toJson(new TapString(50L, false));
        badByteField.setTapType(originTapType);

        assertDoesNotThrow(() -> group.process("n1", "orders", badByteField, badByteMap));
        assertEquals("varchar(notanumber)", badByteField.getDataType(), "异常被吞后不得改写原 dataType");
        assertEquals(originTapType, badByteField.getTapType());
        assertNull(badByteField.getChangeRuleId());
    }

    // ==================== TM-02.5-06 ====================

    @Test
    @DisplayName("TM-02.5-06 MutiDataType 非正倍率/非字符串/无 byte 跳过及 accept/multiple 空指针边界")
    void tm02_5_06_mutiDataTypeSkipCasesAndNullPointerDefects() {
        DefaultExpressionMatchingMap matchingMap = DefaultExpressionMatchingMap.map(VARCHAR_EXPR);

        // 1. multiple <= 0（0 与 -2.0）不修改字段
        for (double nonPositive : new double[]{0.0d, -2.0d}) {
            FieldChangeRuleGroup g = new FieldChangeRuleGroup();
            FieldChangeRule r = new FieldChangeRule();
            r.setId("multi-nonpos");
            r.setScope(FieldChangeRule.Scope.Node);
            r.setType(FieldChangeRule.Type.MutiDataType);
            r.setAccept("varchar");
            r.setMultiple(nonPositive);
            g.add("n1", r);

            Field f = field("col", "varchar(40)", Field.SOURCE_AUTO);
            String originTap = PdkSchemaConvert.getJsonParser().toJson(new TapString(40L, false));
            f.setTapType(originTap);
            g.process("n1", "orders", f, matchingMap);
            assertEquals("varchar(40)", f.getDataType());
            assertEquals(originTap, f.getTapType());
            assertNull(f.getChangeRuleId());
        }

        // 2. 非 TapString 字段（TapNumber）与无 byte 参数的 text 均跳过不修改
        FieldChangeRuleGroup validMulti = new FieldChangeRuleGroup();
        FieldChangeRule multi2x = new FieldChangeRule();
        multi2x.setId("multi-2");
        multi2x.setScope(FieldChangeRule.Scope.Node);
        multi2x.setType(FieldChangeRule.Type.MutiDataType);
        multi2x.setAccept("varchar");
        multi2x.setMultiple(2.0d);
        validMulti.add("n1", multi2x);

        Field numField = field("cnt", "varchar(10)", Field.SOURCE_AUTO);
        String numTap = PdkSchemaConvert.getJsonParser().toJson(new TapNumber());
        numField.setTapType(numTap);
        validMulti.process("n1", "orders", numField, matchingMap);
        assertEquals("varchar(10)", numField.getDataType());
        assertNull(numField.getChangeRuleId());

        Field noByteField = field("content", "text", Field.SOURCE_AUTO);
        String textTap = PdkSchemaConvert.getJsonParser().toJson(new TapString(65535L, false));
        noByteField.setTapType(textTap);
        validMulti.process("n1", "orders", noByteField, matchingMap);
        assertEquals("text", noByteField.getDataType());
        assertNull(noByteField.getChangeRuleId());

        // 3. Node 级规则 accept == null 时在 FieldChangeRuleGroup#getRule 中安全跳过不抛 NPE
        FieldChangeRuleGroup nullAcceptGroup = new FieldChangeRuleGroup();
        FieldChangeRule nullAcceptRule = new FieldChangeRule();
        nullAcceptRule.setId("node-null-accept");
        nullAcceptRule.setScope(FieldChangeRule.Scope.Node);
        nullAcceptRule.setType(FieldChangeRule.Type.DataType);
        nullAcceptRule.setAccept(null);
        nullAcceptGroup.add("n1", nullAcceptRule);

        FieldChangeRule matched = nullAcceptGroup.getRule("n1", "orders", "id", "int", null);
        assertNull(matched);

        // 4. MutiDataType 规则 multiple == null 时在 FieldChangeRuleGroup#process 中安全跳过不抛 NPE
        FieldChangeRuleGroup nullMultipleGroup = new FieldChangeRuleGroup();
        FieldChangeRule nullMultipleRule = new FieldChangeRule();
        nullMultipleRule.setId("multi-null");
        nullMultipleRule.setScope(FieldChangeRule.Scope.Node);
        nullMultipleRule.setType(FieldChangeRule.Type.MutiDataType);
        nullMultipleRule.setAccept("varchar");
        nullMultipleRule.setMultiple(null);
        nullMultipleGroup.add("n1", nullMultipleRule);

        Field targetField = field("col", "varchar(32)", Field.SOURCE_AUTO);
        targetField.setTapType(PdkSchemaConvert.getJsonParser().toJson(new TapString(32L, false)));

        nullMultipleGroup.process("n1", "orders", targetField, matchingMap);
        assertEquals("varchar(32)", targetField.getDataType());
    }

    // ==================== TM-02.5-07 ====================

    @Test
    @DisplayName("TM-02.5-07 ChangeRuleStage#changeStart 同构守卫与 DAGDataServiceImpl 停用现状")
    void tm02_5_07_changeRuleStageIsomorphismGuardAndModelDeductionDisabledStatus() {
        FieldChangeRuleGroup singleNodeGroup = new FieldChangeRuleGroup();
        singleNodeGroup.add("n1", fieldDataTypeRule("fr1", "n1", "orders", "col_a", "varchar(32)", "varchar(64)"));
        singleNodeGroup.add("n1", nodeDataTypeRule("nr1", "n1", "int", "bigint"));
        FieldChangeRule tblRule = new FieldChangeRule();
        tblRule.setScope(FieldChangeRule.Scope.Table);
        singleNodeGroup.add("n1", tblRule);

        // 1. isIsomorphismTask=false -> 直接返回不修改字段
        MetadataInstancesDto nonIsoMeta = metadataWithFields(
                field("col_a", "varchar(32)", Field.SOURCE_AUTO),
                field("col_b", "int", Field.SOURCE_AUTO));
        DAG.Options nonIsoOpts = new DAG.Options();
        nonIsoOpts.setIsomorphismTask(false);
        nonIsoOpts.setFieldChangeRules(singleNodeGroup);
        ChangeRuleStage.changeStart(nonIsoMeta, nonIsoOpts);
        assertEquals(Field.SOURCE_AUTO, nonIsoMeta.getFields().get(0).getSource());
        assertEquals(Field.SOURCE_AUTO, nonIsoMeta.getFields().get(1).getSource());

        // 2. rules.size() != 1（2 个 nodeId）-> 直接返回不修改字段
        FieldChangeRuleGroup twoNodeGroup = new FieldChangeRuleGroup();
        twoNodeGroup.add("n1", fieldDataTypeRule("fr1", "n1", "orders", "col_a", "varchar(32)", "varchar(64)"));
        twoNodeGroup.add("n2", fieldDataTypeRule("fr2", "n2", "orders", "col_a", "varchar(32)", "varchar(64)"));
        DAG.Options twoNodeOpts = new DAG.Options();
        twoNodeOpts.setIsomorphismTask(true);
        twoNodeOpts.setFieldChangeRules(twoNodeGroup);
        ChangeRuleStage.changeStart(nonIsoMeta, twoNodeOpts);
        assertEquals(Field.SOURCE_AUTO, nonIsoMeta.getFields().get(0).getSource());

        // 3. 同构且单节点规则 -> 按作用域分发 NodeStage / FieldStage / TableStage
        MetadataInstancesDto isoMeta = metadataWithFields(
                field("col_a", "varchar(32)", Field.SOURCE_AUTO),
                field("col_b", "int", Field.SOURCE_AUTO));
        DAG.Options isoOpts = new DAG.Options();
        isoOpts.setIsomorphismTask(true);
        isoOpts.setFieldChangeRules(singleNodeGroup);
        ChangeRuleStage.changeStart(isoMeta, isoOpts);
        assertEquals(Field.SOURCE_MANUAL, isoMeta.getFields().get(0).getSource(), "FieldStage 应标记 col_a 为 SOURCE_MANUAL");
        assertEquals(Field.SOURCE_MANUAL, isoMeta.getFields().get(1).getSource(), "NodeStage 应标记 col_b 为 SOURCE_MANUAL");

        // 4. 核验 DAGDataServiceImpl#modelDeduction L539 当前停用 ChangeRuleStage.changeStart 现状
        DataSourceConnectionDto conn = new DataSourceConnectionDto();
        conn.setId(new ObjectId());
        conn.setDatabase_type("MySQL");
        conn.setName("mysql-src");
        DataSourceDefinitionDto def = new DataSourceDefinitionDto();
        def.setType("MySQL");
        def.setExpression(VARCHAR_EXPR);

        TransformerWsMessageDto wsDto = new TransformerWsMessageDto();
        wsDto.setDataSourceMap(Map.of(conn.getId().toHexString(), conn));
        wsDto.setDefinitionDtoMap(Map.of("MySQL", def));
        wsDto.setMetadataInstancesDtoList(new ArrayList<>());

        DAGDataServiceAccessor accessor = new DAGDataServiceAccessor(wsDto);
        MetadataInstancesDto metaForDeduction = metadataWithFields(field("col_a", "varchar(32)", Field.SOURCE_AUTO));
        Schema schemaInput = new Schema();
        schemaInput.setName("orders");
        schemaInput.setOriginalName("orders");
        schemaInput.setFields(metaForDeduction.getFields());

        MetadataInstancesDto afterDeduction = accessor.invokeModelDeduction(metaForDeduction, schemaInput, conn, isoOpts);
        assertEquals(Field.SOURCE_AUTO, afterDeduction.getFields().get(0).getSource(),
                "DAGDataServiceImpl#modelDeduction:L539 当前已注释停用 ChangeRuleStage.changeStart，不会把字段置为 SOURCE_MANUAL");
    }

    // ==================== TM-02.5-08 ====================

    @Test
    @DisplayName("TM-02.5-08 FieldStage/InFieldStage/FieldOfDataType 分组打标与 FieldOfMultiDataType 空实现")
    void tm02_5_08_fieldStageGroupingManualTagAndMultiDataTypeNoop() {
        Field matched = field("col_match", "varchar(32)", Field.SOURCE_AUTO);
        Field mismatchedType = field("col_mismatch", "int", Field.SOURCE_AUTO);
        Field untouched = field("col_multi", "varchar(32)", Field.SOURCE_AUTO);
        MetadataInstancesDto dto = metadataWithFields(matched, mismatchedType, untouched);

        FieldChangeRule matchRule = fieldDataTypeRule("f1", "n1", "orders", "col_match", "varchar(32)", "varchar(64)");
        FieldChangeRule mismatchRule = fieldDataTypeRule("f2", "n1", "orders", "col_mismatch", "varchar(32)", "varchar(64)");
        FieldChangeRule multiRule = new FieldChangeRule("f3", FieldChangeRule.Scope.Field,
                new String[]{"n1", "orders", "col_multi"}, FieldChangeRule.Type.MutiDataType, "varchar(32)", 2.0, null);
        FieldChangeRule nullTypeRule = new FieldChangeRule("f4", FieldChangeRule.Scope.Field,
                new String[]{"n1", "orders", "col_multi"}, null, "varchar(32)", null, null);

        new FieldStage().change(Arrays.asList(matchRule, mismatchRule, multiRule, nullTypeRule, null), dto);

        assertEquals(Field.SOURCE_MANUAL, matched.getSource(), "fieldName 与 accept 同时匹配时应标记为 SOURCE_MANUAL");
        assertEquals(Field.SOURCE_AUTO, mismatchedType.getSource(), "accept != field.dataType 不应打标");
        assertEquals(Field.SOURCE_AUTO, untouched.getSource(), "FieldOfMultiDataType 为空实现且空规则类型应安全跳过");

        // 直接调用 FieldOfMultiDataType 与 InFieldStage 核验契约
        assertInstanceOf(FieldOfDataType.class, InFieldStage.createNodeStage("DataType"));
        assertInstanceOf(FieldOfMultiDataType.class, InFieldStage.createNodeStage("MutiDataType"));
        assertNull(InFieldStage.createNodeStage(null));
        new FieldOfMultiDataType().change(multiRule, Map.of("col_multi", Collections.singletonList(untouched)));
        assertEquals(Field.SOURCE_AUTO, untouched.getSource());
    }

    // ==================== TM-02.5-09 ====================

    @Test
    @DisplayName("TM-02.5-09 NodeStage/InNodeStage/NodeOfDataType 回退 accept 与 NodeOfMultiDataType 打标")
    void tm02_5_09_nodeStageDataTypeTempFallbackAndMultiDataTypeTagging() {
        Field byTemp = field("f1", "varchar(32)", Field.SOURCE_AUTO);
        Field byFallbackAccept = field("f2", "decimal(10,2)", Field.SOURCE_AUTO);
        Field byMulti = field("f3", "char(16)", Field.SOURCE_AUTO);
        Field other = field("f4", "bigint", Field.SOURCE_AUTO);
        MetadataInstancesDto dto = metadataWithFields(byTemp, byFallbackAccept, byMulti, other);

        // 1. NodeOfDataType 优先使用 result.dataTypeTemp
        FieldChangeRule tempRule = new FieldChangeRule();
        tempRule.setScope(FieldChangeRule.Scope.Node);
        tempRule.setType(FieldChangeRule.Type.DataType);
        tempRule.setResult(Map.of("dataTypeTemp", "varchar(32)", "accept", "bigint"));

        // 2. result.dataTypeTemp 为空时回退 result.accept
        FieldChangeRule fallbackRule = new FieldChangeRule();
        fallbackRule.setScope(FieldChangeRule.Scope.Node);
        fallbackRule.setType(FieldChangeRule.Type.DataType);
        fallbackRule.setResult(Map.of("accept", "decimal(10,2)"));

        // 3. NodeOfMultiDataType 按 changeRule.accept 匹配打标
        FieldChangeRule multiRule = new FieldChangeRule();
        multiRule.setScope(FieldChangeRule.Scope.Node);
        multiRule.setType(FieldChangeRule.Type.MutiDataType);
        multiRule.setAccept("char(16)");
        multiRule.setMultiple(2.0d);

        new NodeStage().change(Arrays.asList(tempRule, fallbackRule, multiRule), dto);

        assertEquals(Field.SOURCE_MANUAL, byTemp.getSource(), "优先命中 result.dataTypeTemp");
        assertEquals(Field.SOURCE_MANUAL, byFallbackAccept.getSource(), "dataTypeTemp 为空时回退命中 result.accept");
        assertEquals(Field.SOURCE_MANUAL, byMulti.getSource(), "NodeOfMultiDataType 命中 changeRule.accept");
        assertEquals(Field.SOURCE_AUTO, other.getSource(), "tempRule 有 dataTypeTemp 时不应再匹配 result.accept 对应的 bigint");

        assertInstanceOf(NodeOfDataType.class, InNodeStage.createNodeStage("DataType"));
        assertInstanceOf(NodeOfMultiDataType.class, InNodeStage.createNodeStage("MutiDataType"));
        assertNull(InNodeStage.createNodeStage(null));
    }

    // ==================== TM-02.5-10 ====================

    @Test
    @DisplayName("TM-02.5-10 DynamicTableNameUtil 前后缀/连接符规则与未知 ruleType 静默回退 DEFAULT")
    void tm02_5_10_dynamicTableNamePrefixSuffixSymbolsAndUnknownRuleFallback() {
        String today = new SimpleDateFormat("yyyy_MM_dd").format(new Date());

        // 1. rule == null -> 默认 SUFFIX + "_" + yyyy_MM_dd
        DynamicTableResult defaultRes = DynamicTableNameUtil.getDynamicTable("orders", null);
        assertEquals("orders", defaultRes.getOldName());
        assertEquals("orders_" + today, defaultRes.getDynamicName());

        // 2. PREFIX 生成 {date}{symbol}{table}
        DynamicTableConfig prefixCfg = DynamicTableConfig.of()
                .withRuleType("default")
                .withCouplingLocation(CouplingLocation.PREFIX)
                .withCouplingSymbols("-");
        DynamicTableResult prefixRes = DynamicTableNameUtil.getDynamicTable("orders", prefixCfg);
        assertEquals(today + "-orders", prefixRes.getDynamicName());

        // 3. couplingSymbols="" 保留空串不替换为 "_"
        DynamicTableConfig emptySymCfg = DynamicTableConfig.of()
                .withRuleType("default")
                .withCouplingLocation(CouplingLocation.SUFFIX)
                .withCouplingSymbols("");
        assertEquals("orders" + today, DynamicTableNameUtil.getDynamicTable("orders", emptySymCfg).getDynamicName());

        // 4. 未知 ruleType 经 DynamicTableRule.getRule 静默回退 DEFAULT 而非抛 35004
        assertEquals(DynamicTableRule.DEFAULT, DynamicTableRule.getRule("non_existent_rule_type"));
        DynamicTableConfig unknownCfg = DynamicTableConfig.of()
                .withRuleType("non_existent_rule_type")
                .withCouplingLocation(CouplingLocation.SUFFIX)
                .withCouplingSymbols("_");
        assertEquals("orders_" + today,
                assertDoesNotThrow(() -> DynamicTableNameUtil.getDynamicTable("orders", unknownCfg)).getDynamicName());
    }

    // ==================== TM-02.5-11 ====================

    @Test
    @DisplayName("TM-02.5-11 TableNode#dynamicTableName 连续重算防重复拼接、关闭开关与人工改名基准")
    void tm02_5_11_tableNodeDynamicTableNameAntiDoubleSuffixSwitchOffAndManualRenameBase() {
        String today = new SimpleDateFormat("yyyy_MM_dd").format(new Date());
        TestableTableNode node = new TestableTableNode();
        node.setTableName("orders");
        node.setNeedDynamicTableName(true);
        Schema schema = new Schema();

        // 1. 首次开启生成 orig_date 并记录 before/after
        DynamicTableResult first = node.invokeDynamicTableName(schema);
        assertEquals("orders", first.getOldName());
        assertEquals("orders_" + today, first.getDynamicName());
        assertEquals("orders_" + today, node.getTableName());
        assertEquals("orders", schema.getBeforeDynamicTableName());
        assertEquals("orders_" + today, schema.getAfterDynamicTableName());

        // 2. 二次连续调用命中 tableName.equals(afterDynamicTableName) -> 以 beforeDynamicTableName 重算不重复拼接后缀
        DynamicTableResult second = node.invokeDynamicTableName(schema);
        assertEquals("orders", second.getOldName());
        assertEquals("orders_" + today, second.getDynamicName(), "重复触发动态表名严禁产生 orders_date_date");
        assertEquals("orders_" + today, node.getTableName());

        // 3. 人工修改 tableName 为异于 afterDynamicTableName 的新名 -> 以新名为基准重算
        node.setTableName("orders_v2");
        DynamicTableResult afterManualRename = node.invokeDynamicTableName(schema);
        assertEquals("orders_v2", afterManualRename.getOldName());
        assertEquals("orders_v2_" + today, afterManualRename.getDynamicName());
        assertEquals("orders_v2", schema.getBeforeDynamicTableName());
        assertEquals("orders_v2_" + today, schema.getAfterDynamicTableName());

        // 4. 关闭开关 needDynamicTableName=false -> 还原为 beforeDynamicTableName（不加后缀）
        node.setNeedDynamicTableName(false);
        node.invokeDynamicTableName(schema);
        assertEquals("orders_v2", node.getTableName(), "关闭动态表名开关时不应叠加日期后缀");
    }

    // ==================== TM-02.5-12 ====================

    @Test
    @DisplayName("TM-02.5-12 DynamicTableConfig.params 瞬态序列化特性与 35002-35005 错误码契约")
    void tm02_5_12_dynamicTableConfigTransientParamsAndErrorCodeContracts() throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("tz", "UTC");
        DynamicTableConfig origin = DynamicTableConfig.of()
                .withRuleType("default")
                .withCouplingSymbols("__")
                .withCouplingLocation(CouplingLocation.PREFIX)
                .withParams(params);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(origin);
        }
        DynamicTableConfig restored;
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
            restored = (DynamicTableConfig) ois.readObject();
        }

        assertEquals("default", restored.getRuleType());
        assertEquals("__", restored.getCouplingSymbols());
        assertEquals(CouplingLocation.PREFIX, restored.getCouplingLocation());
        assertNull(restored.getParams(), "transient params 经 Java 序列化往返后必须为 null");

        // 核验 DynamicTableRule.DEFAULT 实现类暴露 public (String, DynamicTableConfig) 构造器
        Class<?> stageClass = Class.forName("com.tapdata.tm.commons.dag.dynamic.DynamicTableNameByDate");
        Constructor<?> ctor = stageClass.getConstructor(String.class, DynamicTableConfig.class);
        assertTrue(Modifier.isPublic(ctor.getModifiers()), "DynamicTableNameByDate 必须暴露 public (String, DynamicTableConfig) 构造器");

        // 核验 TapDynamicTableNameExCode_35 错误码常量 35002-35005 契约
        assertEquals("35002", TapDynamicTableNameExCode_35.DYNAMIC_INSTANTIATION_FAILED);
        assertEquals("35003", TapDynamicTableNameExCode_35.DYNAMIC_INVOCATION_FAILED);
        assertEquals("35004", TapDynamicTableNameExCode_35.UN_SUPPORT_DYNAMIC_RULE);
        assertEquals("35005", TapDynamicTableNameExCode_35.DYNAMIC_METHOD_ACCESS_FAILED);
    }

    private static FieldChangeRule fieldDataTypeRule(
            String id, String nodeId, String ancestorsName, String fieldName, String accept, String targetDataType) {
        FieldChangeRule r = new FieldChangeRule();
        r.setId(id);
        r.setScope(FieldChangeRule.Scope.Field);
        r.setNamespace(new String[]{nodeId, ancestorsName, fieldName});
        r.setType(FieldChangeRule.Type.DataType);
        r.setAccept(accept);
        r.setResult(Map.of("dataType", targetDataType, "tapType", "{\"type\":7}"));
        return r;
    }

    private static FieldChangeRule nodeDataTypeRule(String id, String nodeId, String accept, String targetDataType) {
        FieldChangeRule r = new FieldChangeRule();
        r.setId(id);
        r.setScope(FieldChangeRule.Scope.Node);
        r.setNamespace(new String[]{nodeId});
        r.setType(FieldChangeRule.Type.DataType);
        r.setAccept(accept);
        r.setResult(Map.of("dataType", targetDataType, "accept", accept, "tapType", "{\"type\":7}"));
        return r;
    }

    private static Field field(String name, String dataType, String source) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setSource(source);
        return f;
    }

    private static MetadataInstancesDto metadataWithFields(Field... fields) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        dto.setFields(new ArrayList<>(Arrays.asList(fields)));
        return dto;
    }

    private static final class TestableTableNode extends TableNode {
        DynamicTableResult invokeDynamicTableName(Schema schema) {
            return super.dynamicTableName(schema);
        }
    }

    private static final class DAGDataServiceAccessor extends DAGDataServiceImpl {
        DAGDataServiceAccessor(TransformerWsMessageDto dto) {
            super(dto);
        }

        MetadataInstancesDto invokeModelDeduction(
                MetadataInstancesDto meta, Schema schema, DataSourceConnectionDto conn, DAG.Options options) {
            return super.modelDeduction(meta, schema, conn, false, options);
        }
    }
}
