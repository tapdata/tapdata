package com.tapdata.tm.commons.dag.process.script;

import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardJsProcessorNode;
import com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode;
import com.tapdata.tm.commons.dag.process.script.py.MigratePyProcessNode;
import com.tapdata.tm.commons.dag.process.script.py.PyProcessNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.util.PdkSchemaConvert;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("ScriptNewFieldOrderHelper 单元测试")
class ScriptNewFieldOrderHelperTest {

    private static Field field(String name, String dataType, Integer pos, boolean pk) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        if (pk) {
            f.setPrimaryKeyPosition(1);
        }
        return f;
    }

    private static Schema schema(Field... fields) {
        Schema s = new Schema();
        s.setName("t");
        s.setOriginalName("t");
        s.setFields(new ArrayList<>(Arrays.asList(fields)));
        return s;
    }

    private static List<String> names(Schema s) {
        return s.getFields().stream().map(Field::getFieldName).collect(Collectors.toList());
    }

    private static List<Integer> positions(Schema s) {
        return s.getFields().stream().map(Field::getColumnPosition).collect(Collectors.toList());
    }

    @Test
    @DisplayName("按配置顺序将本节点新增字段追加至表末尾并更新连续 columnPosition，同时保留字段属性")
    void shouldReorderSelectedNewFieldsToTailAndPreserveMetadata() {
        Field id = field("id", "INT", 1, true);
        Field amount = field("amount", "DECIMAL(10,2)", 2, false);
        Field updateTime = field("cdc_update_time", "DATETIME", 3, false);
        Field isDelete = field("is_delete", "INT", 4, false);
        Field createTime = field("cdc_create_time", "DATETIME", 5, false);

        Schema output = schema(id, amount, updateTime, isDelete, createTime);
        ScriptNewFieldOrderHelper.applyNewFieldOrder(
                output,
                Arrays.asList("id", "amount"),
                Arrays.asList("cdc_create_time", "cdc_update_time", "is_delete"));

        assertEquals(Arrays.asList("id", "amount", "cdc_create_time", "cdc_update_time", "is_delete"), names(output));
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), positions(output));
        assertTrue(Boolean.TRUE.equals(output.getFields().get(0).getPrimaryKey()));
        assertEquals("DATETIME", output.getFields().get(2).getDataType());
        assertEquals("INT", output.getFields().get(4).getDataType());
    }

    @Test
    @DisplayName("源表已有同名字段保留原位，未产生字段不补列，未列入清单新增字段保留相对顺序")
    void shouldRespectExistingSourceFieldMissingFieldAndUnlistedNewFields() {
        Field id = field("id", "INT", 1, true);
        Field existingIsDelete = field("is_delete", "TINYINT", 2, false);
        Field name = field("name", "VARCHAR(64)", 3, false);
        Field unlistedA = field("extra_a", "VARCHAR(32)", 4, false);
        Field updateTime = field("cdc_update_time", "DATETIME", 5, false);
        Field unlistedB = field("extra_b", "VARCHAR(32)", 6, false);

        Schema output = schema(id, existingIsDelete, name, unlistedA, updateTime, unlistedB);
        // 输入表已存在 is_delete；本表未产生 cdc_create_time；extra_a/extra_b 未列入清单
        ScriptNewFieldOrderHelper.applyNewFieldOrder(
                output,
                Arrays.asList("id", "is_delete", "name"),
                Arrays.asList("cdc_create_time", "cdc_update_time", "is_delete"));

        assertEquals(Arrays.asList("id", "is_delete", "name", "extra_a", "extra_b", "cdc_update_time"), names(output));
        assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6), positions(output));
    }

    @Test
    @DisplayName("清单为空或仅空白时不改动原顺序；重复项与首尾空白按首次出现去重")
    void shouldHandleEmptyAndDirtyConfigSafely() {
        Schema emptyOrderSchema = schema(
                field("id", "INT", 1, true),
                field("cdc_update_time", "DATETIME", 2, false),
                field("cdc_create_time", "DATETIME", 3, false));
        ScriptNewFieldOrderHelper.applyNewFieldOrder(emptyOrderSchema, Collections.singletonList("id"), Collections.emptyList());
        assertEquals(Arrays.asList("id", "cdc_update_time", "cdc_create_time"), names(emptyOrderSchema));

        ScriptNewFieldOrderHelper.applyNewFieldOrder(
                emptyOrderSchema,
                Collections.singletonList("id"),
                Arrays.asList("  ", " cdc_create_time ", "cdc_update_time", "cdc_create_time", null));
        assertEquals(Arrays.asList("id", "cdc_create_time", "cdc_update_time"), names(emptyOrderSchema));
        assertEquals(Arrays.asList(1, 2, 3), positions(emptyOrderSchema));
    }

    @Test
    @DisplayName("上游列表与 columnPosition 顺序不一致时按原 columnPosition 稳定保序后再追加清单字段")
    void shouldPreserveOriginalColumnPositionsWhenListWasShuffled() {
        // 模拟经过 HashMap 合并后 fields 列表乱序，但 columnPosition 保留了原列位置
        Schema shuffled = schema(
                field("amount", "DECIMAL(10,2)", 2, false),
                field("cdc_update_time", "DATETIME", 4, false),
                field("id", "INT", 1, true),
                field("cdc_create_time", "DATETIME", 3, false));
        ScriptNewFieldOrderHelper.applyNewFieldOrder(
                shuffled,
                Arrays.asList("id", "amount"),
                Arrays.asList("cdc_create_time", "cdc_update_time"));

        assertEquals(Arrays.asList("id", "amount", "cdc_create_time", "cdc_update_time"), names(shuffled));
        assertEquals(Arrays.asList(1, 2, 3, 4), positions(shuffled));
    }

    @Test
    @DisplayName("4 类 JS 节点支持 newFieldOrder 与 @EqField 比较，Python 节点默认不受影响")
    void shouldExposeNewFieldOrderOnlyOnJsNodesAndDetectEqFieldChanges() {
        JsProcessorNode js = new JsProcessorNode();
        js.setNewFieldOrder(Arrays.asList("cdc_create_time", "is_delete"));
        assertEquals(Arrays.asList("cdc_create_time", "is_delete"), js.getNewFieldOrder());

        StandardJsProcessorNode stdJs = new StandardJsProcessorNode();
        stdJs.setNewFieldOrder(Collections.singletonList("cdc_create_time"));
        assertEquals(Collections.singletonList("cdc_create_time"), stdJs.getNewFieldOrder());

        MigrateJsProcessorNode m1 = new MigrateJsProcessorNode();
        m1.setId("js-1");
        m1.setScript("return record;");
        m1.setNewFieldOrder(Arrays.asList("cdc_create_time", "cdc_update_time"));

        MigrateJsProcessorNode m2 = new MigrateJsProcessorNode();
        m2.setId("js-1");
        m2.setScript("return record;");
        m2.setNewFieldOrder(Arrays.asList("cdc_update_time", "cdc_create_time"));
        assertNotEquals(m1, m2, "修改 newFieldOrder 顺序后 MigrateJsProcessorNode.equals 应判定节点变化");

        StandardMigrateJsProcessorNode sm1 = new StandardMigrateJsProcessorNode();
        sm1.setId("js-2");
        sm1.setScript("return record;");
        sm1.setNewFieldOrder(Arrays.asList("a", "b"));
        StandardMigrateJsProcessorNode sm2 = new StandardMigrateJsProcessorNode();
        sm2.setId("js-2");
        sm2.setScript("return record;");
        sm2.setNewFieldOrder(Arrays.asList("a", "b"));
        assertEquals(sm1, sm2);

        assertNull(new PyProcessNode().getNewFieldOrder());
        assertNull(new MigratePyProcessNode().getNewFieldOrder());
    }

    @Test
    @DisplayName("删列产生位置空洞并重编号后，Schema.partitionSet 正确重映射至原分区列的新位置")
    void shouldRemapPartitionSetWhenColumnPositionsShiftAfterFieldRemoval() {
        // 模拟源表原列位置 1,2,3,4（其中 pos=2 被 JS 删除，pos=4 的 pt_date 为分区列），JS 新增 2 列
        Field id = field("id", "INT", 1, true);
        Field name = field("name", "VARCHAR(64)", 3, false);
        Field ptDate = field("pt_date", "VARCHAR(16)", 4, false);
        Field updateTime = field("cdc_update_time", "DATETIME", 5, false);
        Field createTime = field("cdc_create_time", "DATETIME", 6, false);

        Schema output = schema(id, name, ptDate, updateTime, createTime);
        output.setPartitionSet(new HashSet<>(Collections.singletonList(4)));

        ScriptNewFieldOrderHelper.applyNewFieldOrder(
                output,
                Arrays.asList("id", "deleted_col", "name", "pt_date"),
                Arrays.asList("cdc_create_time", "cdc_update_time"));

        assertEquals(Arrays.asList("id", "name", "pt_date", "cdc_create_time", "cdc_update_time"), names(output));
        assertEquals(Arrays.asList(1, 2, 3, 4, 5), positions(output));
        assertEquals(Collections.singleton(3), output.getPartitionSet(),
                "pt_date 从 pos=4 压缩到 pos=3 后，partitionSet 必须重映射为 {3} 而非残留 {4}");

        TapTable pdkTable = PdkSchemaConvert.toPdk(output);
        assertTrue(Boolean.TRUE.equals(pdkTable.getNameFieldMap().get("pt_date").getPartitionKey()));
        assertFalse(Boolean.TRUE.equals(pdkTable.getNameFieldMap().get("cdc_create_time").getPartitionKey()));
        assertFalse(Boolean.TRUE.equals(pdkTable.getNameFieldMap().get("cdc_update_time").getPartitionKey()));
    }

    @Test
    @DisplayName("上游处理节点追加的 columnPosition=0 或 null 字段保留在原位，不被排序提到第 1 列")
    void shouldKeepZeroAndNullColumnPositionUpstreamFieldsInPlace() {
        // 模拟 source(id=1, amount=2) -> MigrateAddDateFieldProcessorNode(add_date pos=0) -> JS(+extra_unlisted=3, +cdc_update=4, +cdc_create=5)
        Field id = field("id", "INT", 1, true);
        Field amount = field("amount", "DECIMAL(10,2)", 2, false);
        Field addDate = field("add_date", "DATETIME", 0, false);
        Field nullPosUpstream = field("upstream_null_pos", "VARCHAR(32)", null, false);
        Field unlistedJs = field("extra_unlisted", "VARCHAR(32)", 3, false);
        Field updateTime = field("cdc_update_time", "DATETIME", 4, false);
        Field createTime = field("cdc_create_time", "DATETIME", 5, false);

        // 同时验证正位置乱序（amount(2) 在 id(1) 前）恢复时，pos=0 与 null 仍保留在各自原槽位不动
        Schema output = schema(amount, id, addDate, nullPosUpstream, unlistedJs, updateTime, createTime);
        output.setPartitionSet(new HashSet<>(Collections.singletonList(2)));

        ScriptNewFieldOrderHelper.applyNewFieldOrder(
                output,
                Arrays.asList("id", "amount", "add_date", "upstream_null_pos"),
                Arrays.asList("cdc_create_time", "cdc_update_time"));

        assertEquals(
                Arrays.asList("id", "amount", "add_date", "upstream_null_pos", "extra_unlisted", "cdc_create_time", "cdc_update_time"),
                names(output));
        assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6, 7), positions(output));
        assertEquals(Collections.singleton(2), output.getPartitionSet());
    }
}
