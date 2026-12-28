package com.tapdata.tm.commons.dag.process;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.script.MigrateScriptProcessNode;
import com.tapdata.tm.commons.dag.vo.MigrateJsResultVo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import org.bson.types.ObjectId;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import static org.junit.jupiter.api.Assertions.*;

public class MigrateScriptProcessNodeTest {

    @Nested
    class AddCrateTapFieldTest{
        private MigrateScriptProcessNode migrateScriptProcessNode;
        @BeforeEach
        void beforeEach(){
            migrateScriptProcessNode=new MigrateScriptProcessNode("processor",Node.NodeCatalog.processor);
        }
        @Test
        void testAddCrateTapFieldNullMap(){
            TapTable table = new TapTable("test1","test1Id");
            migrateScriptProcessNode.addCrateTapField(null, table);
            assertNull(table.getNameFieldMap());
        }
        @Test
        void testAddCrateTapFieldCreateMap(){
            String dataType = "string";
            String tapFieldName = "name1";
            Map<String, TapField> createTapFieldMap = new HashMap<>();
            createTapFieldMap.put("create", new TapField(tapFieldName, dataType));
            TapTable table = new TapTable("test1", "testId");
            migrateScriptProcessNode.addCrateTapField(createTapFieldMap, table);
            assertNotNull(table.getNameFieldMap());
            LinkedHashMap<String, TapField> nameFieldMap = table.getNameFieldMap();
            TapField tapField = nameFieldMap.get(tapFieldName);
            assertNotNull(tapField);
            assertEquals(dataType, tapField.getDataType());
            assertEquals(1, tapField.getPos());
        }

        @Test
        @DisplayName("多表共享 createMap 时逐表独立克隆并按各自表末尾重算 pos，不覆盖源表已有同名字段")
        void testAddCrateTapFieldClonesPerTableAndComputesTailPositions() {
            Map<String, TapField> createMap = new LinkedHashMap<>();
            // 模拟抽样表仅 2 列时产出的新增列 pos = 3, 4, 5
            createMap.put("cdc_create_time", new TapField("cdc_create_time", "DATETIME").pos(3));
            createMap.put("cdc_update_time", new TapField("cdc_update_time", "DATETIME").pos(4));
            createMap.put("is_delete", new TapField("is_delete", "INT").pos(5));

            // 表 A：5 列（比抽样表宽，原实现会导致新增列 pos=3,4,5 直接插队到第 3-5 列）
            TapTable tableA = new TapTable("table_a", "table_a");
            for (int i = 1; i <= 5; i++) {
                tableA.add(new TapField("col_" + i, "VARCHAR(32)").pos(i));
            }
            // 表 B：源表已含 is_delete 在第 2 列
            TapTable tableB = new TapTable("table_b", "table_b");
            tableB.add(new TapField("id", "INT").pos(1));
            tableB.add(new TapField("is_delete", "TINYINT").pos(2));
            tableB.add(new TapField("name", "VARCHAR(32)").pos(3));

            migrateScriptProcessNode.addCrateTapField(createMap, tableA);
            migrateScriptProcessNode.addCrateTapField(createMap, tableB);

            assertEquals(6, tableA.getNameFieldMap().get("cdc_create_time").getPos());
            assertEquals(7, tableA.getNameFieldMap().get("cdc_update_time").getPos());
            assertEquals(8, tableA.getNameFieldMap().get("is_delete").getPos());

            // 表 B 原有 is_delete 保持原位置与类型，新增两列落在末尾 4, 5
            assertEquals(2, tableB.getNameFieldMap().get("is_delete").getPos());
            assertEquals("TINYINT", tableB.getNameFieldMap().get("is_delete").getDataType());
            assertEquals(4, tableB.getNameFieldMap().get("cdc_create_time").getPos());
            assertEquals(5, tableB.getNameFieldMap().get("cdc_update_time").getPos());

            // 确认不同表不共享同一个 TapField 实例
            assertNotSame(
                    tableA.getNameFieldMap().get("cdc_create_time"),
                    tableB.getNameFieldMap().get("cdc_create_time"));
        }
    }

    @Nested
    @DisplayName("增量 DDL 推演无试运行结果时保留 JS 节点输出模型")
    class MergeSchemaWithoutJsResultTest {
        private static final String SOURCE_TABLE = "tt_test_data";
        private static final String RENAMED_TABLE = "ods_car_xdms_tt_test_data";
        private MigrateScriptProcessNode node;

        @BeforeEach
        void beforeEach() {
            node = new MigrateScriptProcessNode("migrate_js_processor", Node.NodeCatalog.processor);
            node.setId("js-node");
            node.setName("标准JS");
            ReflectionTestUtils.setField(node, "jsResultUnavailable", true);
        }

        private Field field(String name, String dataType) {
            Field field = new Field();
            field.setFieldName(name);
            field.setOriginalFieldName(name);
            field.setDataType(dataType);
            return field;
        }

        private Field jsField(String name, String dataType) {
            Field field = new Field();
            field.setFieldName(name);
            field.setDataType(dataType);
            return field;
        }

        private Schema schema(Field... fields) {
            Schema schema = new Schema();
            schema.setName(RENAMED_TABLE);
            schema.setOriginalName(RENAMED_TABLE);
            schema.setAncestorsName(SOURCE_TABLE);
            schema.setFields(new ArrayList<>(Arrays.asList(fields)));
            return schema;
        }

        /** 上次 JS 输出：源字段 id、name，加 JS 新增的 cdc_create_time、cdc_update_time、is_delete */
        private Schema previousOutput() {
            Field id = field("id", "INT");
            id.setPrimaryKey(true);
            id.setPrimaryKeyPosition(1);
            return schema(id, field("name", "VARCHAR(20)"),
                    jsField("cdc_create_time", "DATETIME"), jsField("cdc_update_time", "DATETIME"), jsField("is_delete", "INT"));
        }

        private List<List<Schema>> inputs(Schema... schemas) {
            return Collections.singletonList(new ArrayList<>(Arrays.asList(schemas)));
        }

        private <T extends TapDDLEvent> T table(T event) {
            event.setTableId(SOURCE_TABLE);
            return event;
        }

        private List<String> fieldNames(Schema schema) {
            return schema.getFields().stream().map(Field::getFieldName).collect(Collectors.toList());
        }

        private Field fieldOf(Schema schema, String name) {
            return schema.getFields().stream().filter(f -> name.equals(f.getFieldName())).findFirst().orElse(null);
        }

        private Schema merge(TapDDLEvent event, Schema input) throws Exception {
            node.fieldDdlEvent(event);
            List<Schema> result = node.mergeSchema(inputs(input), Collections.emptyList(), null);
            assertEquals(1, result.size());
            return result.get(0);
        }

        @Test
        @DisplayName("U1 加字段 DDL 后保留 JS 新增字段并加入新字段")
        void testAddFieldKeepsJsFields() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema input = schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)"));

            Schema result = merge(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))), input);

            assertEquals(Arrays.asList("id", "name", "cdc_create_time", "cdc_update_time", "is_delete", "col1"), fieldNames(result));
            assertEquals(RENAMED_TABLE, result.getOriginalName());
            assertEquals(SOURCE_TABLE, result.getAncestorsName());
        }

        @Test
        @DisplayName("U2 修改字段属性后更新字段定义及 dataTypeTemp 并保留 JS 字段")
        void testAlterFieldAttributesKeepsJsFields() throws Exception {
            Schema previous = previousOutput();
            fieldOf(previous, "name").setDataTypeTemp("VARCHAR(20)");
            node.setOutputSchema(Collections.singletonList(previous));
            // 源节点模型更新类型时 dataTypeTemp 仍可能是旧值
            Field inputName = field("name", "VARCHAR(30)");
            inputName.setDataTypeTemp("VARCHAR(20)");
            Schema input = schema(field("id", "INT"), inputName);

            Schema result = merge(table(new TapAlterFieldAttributesEvent().fieldName("name")
                    .dataType(ValueChange.create(null, "VARCHAR(30)"))), input);

            assertEquals(Arrays.asList("id", "name", "cdc_create_time", "cdc_update_time", "is_delete"), fieldNames(result));
            assertEquals("VARCHAR(30)", fieldOf(result, "name").getDataType());
            // 同库类型保存模型时按 dataTypeTemp 回填类型，必须随本次类型变更更新
            assertEquals("VARCHAR(30)", fieldOf(result, "name").getDataTypeTemp());
        }

        @Test
        @DisplayName("U3 删除字段后移除该字段并保留 JS 字段")
        void testDropFieldKeepsJsFields() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema input = schema(field("id", "INT"));

            Schema result = merge(table(new TapDropFieldEvent().fieldName("name")), input);

            assertEquals(Arrays.asList("id", "cdc_create_time", "cdc_update_time", "is_delete"), fieldNames(result));
        }

        @Test
        @DisplayName("U4 字段改名后在原位置替换为新字段并保留 JS 字段")
        void testRenameFieldKeepsJsFields() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema input = schema(field("id", "INT"), field("full_name", "VARCHAR(20)"));

            Schema result = merge(table(new TapAlterFieldNameEvent().nameChange(ValueChange.create("name", "full_name"))), input);

            assertEquals(Arrays.asList("id", "full_name", "cdc_create_time", "cdc_update_time", "is_delete"), fieldNames(result));
        }

        @Test
        @DisplayName("U5 JS 删除字段、转换类型、设置主键及索引在 DDL 后保持")
        void testJsRemoveConvertAndPrimaryKeyKept() throws Exception {
            Field id = field("id", "BIGINT");
            id.setPrimaryKey(true);
            id.setPrimaryKeyPosition(1);
            Field code = field("code", "VARCHAR(10)");
            code.setPrimaryKey(true);
            code.setPrimaryKeyPosition(2);
            Schema previous = schema(id, code, jsField("is_delete", "INT"));
            TableIndex index = new TableIndex();
            index.setIndexName("idx_code");
            TableIndexColumn column = new TableIndexColumn();
            column.setColumnName("code");
            index.setColumns(new ArrayList<>(Collections.singletonList(column)));
            previous.setIndices(new ArrayList<>(Collections.singletonList(index)));
            node.setOutputSchema(Collections.singletonList(previous));
            // 输入仍含 JS 已删除的 secret，id 仍为 INT，code 非主键
            Schema input = schema(field("id", "INT"), field("code", "VARCHAR(10)"), field("secret", "VARCHAR(10)"), field("col1", "VARCHAR(20)"));

            Schema result = merge(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))), input);

            assertEquals(Arrays.asList("id", "code", "is_delete", "col1"), fieldNames(result));
            assertEquals("BIGINT", fieldOf(result, "id").getDataType());
            assertTrue(fieldOf(result, "code").getPrimaryKey());
            assertEquals(1, result.getIndices().size());
            assertEquals("idx_code", result.getIndices().get(0).getIndexName());
        }

        @Test
        @DisplayName("U5b JS 已删除的字段不因属性变更 DDL 而恢复")
        void testAlterOnJsRemovedFieldNotRestored() throws Exception {
            node.setOutputSchema(Collections.singletonList(schema(field("id", "INT"), jsField("is_delete", "INT"))));
            Schema input = schema(field("id", "INT"), field("secret", "VARCHAR(30)"));

            Schema result = merge(table(new TapAlterFieldAttributesEvent().fieldName("secret")
                    .dataType(ValueChange.create("VARCHAR(10)", "VARCHAR(30)"))), input);

            assertEquals(Arrays.asList("id", "is_delete"), fieldNames(result));
        }

        @Test
        @DisplayName("U6 无上次输出模型时与原行为一致使用输入模型")
        void testNoPreviousOutputUsesInput() throws Exception {
            Schema input = schema(field("id", "INT"), field("col1", "VARCHAR(20)"));

            Schema result = merge(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))), input);

            assertSame(input, result);
        }

        @Test
        @DisplayName("U6b 上次输出模型可从任务元数据读取")
        void testPreviousOutputFromMetadata() throws Exception {
            DAGDataServiceImpl service = mock(DAGDataServiceImpl.class);
            MetadataInstancesDto metadata = new MetadataInstancesDto();
            metadata.setOriginalName(RENAMED_TABLE);
            metadata.setFields(previousOutput().getFields());
            when(service.getSchemaByNodeAndTableName(eq("js-node"), eq(RENAMED_TABLE))).thenReturn(metadata);
            node.setService(service);
            Schema input = schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)"));

            Schema result = merge(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))), input);

            assertEquals(Arrays.asList("id", "name", "cdc_create_time", "cdc_update_time", "is_delete", "col1"), fieldNames(result));
        }

        @Test
        @DisplayName("U6c DDL 字段在输入模型中找不到或表不匹配时使用输入模型")
        void testUnmatchedDdlUsesInput() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema input = schema(field("id", "INT"), field("name", "VARCHAR(20)"));
            assertSame(input, merge(table(new TapNewFieldEvent().field(new TapField("not_exists", "VARCHAR(20)"))), input));

            TapNewFieldEvent otherTable = new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"));
            otherTable.setTableId("other_table");
            assertSame(input, merge(otherTable, input));
        }

        @Test
        @DisplayName("U7 可试运行或无 DDL 时保持原行为")
        void testJsResultAvailableKeepsOriginalBehavior() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema input = schema(field("id", "INT"), field("col1", "VARCHAR(20)"));
            List<Schema> jsSchemas = Collections.singletonList(schema(field("id", "INT"), jsField("is_delete", "INT")));
            node.fieldDdlEvent(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))));
            assertSame(jsSchemas, node.mergeSchema(inputs(input), jsSchemas, null));

            ReflectionTestUtils.setField(node, "jsResultUnavailable", false);
            node.fieldDdlEvent(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))));
            assertSame(input, node.mergeSchema(inputs(input), Collections.emptyList(), null).get(0));

            ReflectionTestUtils.setField(node, "jsResultUnavailable", true);
            assertSame(input, node.mergeSchema(inputs(input), Collections.emptyList(), null).get(0));
        }

        @Test
        @DisplayName("U8 连续 DDL 基于上一次推演结果叠加")
        void testConsecutiveDdl() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema first = merge(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))),
                    schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)")));
            node.setOutputSchema(Collections.singletonList(first));

            Schema second = merge(table(new TapNewFieldEvent().field(new TapField("col2", "VARCHAR(20)"))),
                    schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)"), field("col2", "VARCHAR(20)")));

            assertEquals(Arrays.asList("id", "name", "cdc_create_time", "cdc_update_time", "is_delete", "col1", "col2"), fieldNames(second));
        }

        @Test
        @DisplayName("U9 快照清空 outputSchema 后连续 DDL 仍基于上一次 DDL 的输出叠加")
        void testConsecutiveDdlAfterOutputSchemaCleared() throws Exception {
            node.setOutputSchema(Collections.singletonList(previousOutput()));
            Schema first = merge(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))),
                    schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)")));
            ReflectionTestUtils.setField(node, "lastSavedOutputSchema", Collections.singletonList(first));
            // 引擎保存快照时清空同一 DAG 各节点的 outputSchema；元数据中只有任务启动时的模型
            node.setOutputSchema(null);
            DAGDataServiceImpl service = mock(DAGDataServiceImpl.class);
            MetadataInstancesDto startup = new MetadataInstancesDto();
            startup.setOriginalName(RENAMED_TABLE);
            startup.setFields(previousOutput().getFields());
            when(service.getSchemaByNodeAndTableName(eq("js-node"), eq(RENAMED_TABLE))).thenReturn(startup);
            node.setService(service);

            Schema second = merge(table(new TapNewFieldEvent().field(new TapField("col2", "VARCHAR(20)"))),
                    schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)"), field("col2", "VARCHAR(20)")));

            assertEquals(Arrays.asList("id", "name", "cdc_create_time", "cdc_update_time", "is_delete", "col1", "col2"), fieldNames(second));
        }

        @Test
        @DisplayName("U10 类型变更不回退 JS 的类型转换，其它属性按 DDL 更新")
        void testAlterKeepsJsTypeConversion() throws Exception {
            Field id = field("id", "STRING");
            id.setOriginalDataType("INT");
            Field name = field("name", "VARCHAR(20)");
            name.setIsNullable(true);
            node.setOutputSchema(Collections.singletonList(schema(id, name, jsField("is_delete", "INT"))));
            Field inputName = field("name", "VARCHAR(20)");
            inputName.setIsNullable(false);

            Schema typeChanged = merge(table(new TapAlterFieldAttributesEvent().fieldName("id")
                    .dataType(ValueChange.create("INT", "BIGINT"))), schema(field("id", "BIGINT"), inputName));
            assertEquals("STRING", fieldOf(typeChanged, "id").getDataType());

            node.setOutputSchema(Collections.singletonList(typeChanged));
            Schema nullableChanged = merge(table(new TapAlterFieldAttributesEvent().fieldName("name")
                    .nullable(ValueChange.create(true, false))), schema(field("id", "BIGINT"), inputName));
            assertEquals(false, fieldOf(nullableChanged, "name").getIsNullable());
            assertEquals("STRING", fieldOf(nullableChanged, "id").getDataType());
            assertEquals(Arrays.asList("id", "name", "is_delete"), fieldNames(nullableChanged));
        }

        @Test
        @DisplayName("U11 JS 改名的字段在属性变更后不产生重复列")
        void testAlterOnJsRenamedFieldNoDuplicate() throws Exception {
            Field custName = jsField("cust_name", "VARCHAR(20)");
            custName.setOriginalFieldName("name");
            node.setOutputSchema(Collections.singletonList(schema(field("id", "INT"), custName, jsField("is_delete", "INT"))));

            Schema result = merge(table(new TapAlterFieldAttributesEvent().fieldName("name")
                    .dataType(ValueChange.create("VARCHAR(20)", "VARCHAR(30)"))), schema(field("id", "INT"), field("name", "VARCHAR(30)")));

            assertEquals(Arrays.asList("id", "cust_name", "is_delete"), fieldNames(result));
            assertEquals("VARCHAR(30)", fieldOf(result, "cust_name").getDataType());
        }

        @Test
        @DisplayName("U12 字段改名后保留该列索引并更新列名")
        void testRenameKeepsIndex() throws Exception {
            Schema previous = previousOutput();
            TableIndex index = new TableIndex();
            index.setIndexName("idx_name");
            TableIndexColumn column = new TableIndexColumn();
            column.setColumnName("name");
            index.setColumns(new ArrayList<>(Collections.singletonList(column)));
            previous.setIndices(new ArrayList<>(Collections.singletonList(index)));
            node.setOutputSchema(Collections.singletonList(previous));

            Schema result = merge(table(new TapAlterFieldNameEvent().nameChange(ValueChange.create("name", "full_name"))),
                    schema(field("id", "INT"), field("full_name", "VARCHAR(20)")));

            assertEquals(1, result.getIndices().size());
            assertEquals("full_name", result.getIndices().get(0).getColumns().get(0).getColumnName());
        }

        @Test
        @DisplayName("U8b 非 DDL 表同样保留 JS 输出，非字段 DDL 不记录")
        void testOtherTableKeepsJsOutput() throws Exception {
            Schema otherPrevious = schema(field("k", "INT"), jsField("is_delete", "INT"));
            otherPrevious.setName("other");
            otherPrevious.setOriginalName("other");
            otherPrevious.setAncestorsName("other");
            node.setOutputSchema(Arrays.asList(previousOutput(), otherPrevious));
            Schema otherInput = schema(field("k", "INT"));
            otherInput.setName("other");
            otherInput.setOriginalName("other");
            otherInput.setAncestorsName("other");
            node.fieldDdlEvent(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))));

            List<Schema> result = node.mergeSchema(inputs(
                    schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)")), otherInput),
                    Collections.emptyList(), null);

            assertEquals(Arrays.asList("k", "is_delete"), fieldNames(result.get(1)));
            node.fieldDdlEvent(new io.tapdata.entity.event.ddl.table.TapCreateTableEvent());
            assertSame(otherInput, node.mergeSchema(inputs(otherInput), Collections.emptyList(), null).get(0));
        }

        @Test
        @DisplayName("U13 配置 newFieldOrder 后，增量加列 DDL 推演仍将清单新增列按顺序保持在表末尾")
        void testAddColumnDdlKeepsConfiguredNewFieldOrderAtTail() throws Exception {
            MigrateJsProcessorNode jsNode = new MigrateJsProcessorNode();
            jsNode.setId("js-node");
            jsNode.setName("标准JS");
            jsNode.setNewFieldOrder(Arrays.asList("cdc_create_time", "cdc_update_time", "is_delete"));
            ReflectionTestUtils.setField(jsNode, "jsResultUnavailable", true);

            // 上次输出中 JS 新增列是乱序的
            Schema prev = schema(
                    field("id", "INT"),
                    field("name", "VARCHAR(20)"),
                    jsField("cdc_update_time", "DATETIME"),
                    jsField("is_delete", "INT"),
                    jsField("cdc_create_time", "DATETIME"));
            jsNode.setOutputSchema(Collections.singletonList(prev));

            jsNode.fieldDdlEvent(table(new TapNewFieldEvent().field(new TapField("col1", "VARCHAR(20)"))));
            Schema inputAfterDdl = schema(field("id", "INT"), field("name", "VARCHAR(20)"), field("col1", "VARCHAR(20)"));
            List<Schema> merged = jsNode.mergeSchema(inputs(inputAfterDdl), Collections.emptyList(), null);

            assertEquals(
                    Arrays.asList("id", "name", "col1", "cdc_create_time", "cdc_update_time", "is_delete"),
                    fieldNames(merged.get(0)));
            assertEquals(
                    Arrays.asList(1, 2, 3, 4, 5, 6),
                    merged.get(0).getFields().stream().map(Field::getColumnPosition).collect(Collectors.toList()));
        }
    }

    @Nested
    @DisplayName("loadSchema 保留存量索引元数据并禁止部分列缺失的唯一索引裁剪")
    class LoadSchemaIndexPreservationTest {

        @Test
        void preservesOriginalIndexMetadataAndDropsPartiallyRemovedUniqueIndex() {
            ObjectId taskId = new ObjectId();
            DatabaseNode src = new DatabaseNode();
            src.setId("src");
            src.setName("src");
            src.setConnectionId(new ObjectId().toHexString());
            src.setTableNames(Collections.singletonList("orders"));

            MigrateJsProcessorNode jsNode = new MigrateJsProcessorNode();
            jsNode.setId("js");
            jsNode.setName("js");
            jsNode.setScript("function process(r){ return r; }");

            Dag rawDag = new Dag(Collections.singletonList(new Edge("src", "js")), Arrays.asList(src, jsNode));
            DAG dag = DAG.build(rawDag);
            dag.setTaskId(taskId);
            dag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

            Schema sourceSchema = new Schema();
            sourceSchema.setName("orders");
            sourceSchema.setOriginalName("orders");
            sourceSchema.setAncestorsName("orders");
            sourceSchema.setFields(new ArrayList<>(Arrays.asList(
                    schemaField("a", "INT", 1),
                    schemaField("b", "INT", 2),
                    schemaField("c", "VARCHAR(32)", 3)
            )));

            TableIndex intactUnique = buildIndex("uk_a", true, false, "YES", "BTREE", "MYSQL", "{\"desc\":\"uk_a\"}", "a");
            TableIndex partialUnique = buildIndex("uk_ab", true, false, "NO", "BTREE", "MYSQL", "{\"desc\":\"uk_ab\"}", "a", "b");
            TableIndex partialCoreUnique = buildIndex("cuk_bc", false, true, "NO", "HASH", "MYSQL", "{\"desc\":\"cuk_bc\"}", "b", "c");
            TableIndex partialNormal = buildIndex("idx_ab", false, false, "NO", "BTREE", "MYSQL", "{\"desc\":\"idx_ab\"}", "a", "b");
            sourceSchema.setIndices(new ArrayList<>(Arrays.asList(intactUnique, partialUnique, partialCoreUnique, partialNormal)));

            src.setOutputSchema(Collections.singletonList(sourceSchema));

            DAGDataServiceImpl service = mock(DAGDataServiceImpl.class);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(taskId);
            taskDto.setName("t-idx");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            taskDto.setTransformTaskId(new ObjectId().toHexString());
            when(service.getTaskById(taskId.toHexString())).thenReturn(taskDto);
            when(service.getJsResult(eq("js"), anyString(), org.mockito.ArgumentMatchers.any(TaskDto.class)))
                    .thenReturn(Collections.singletonList(new MigrateJsResultVo("REMOVE", "b", null, null)));
            jsNode.setService(service);

            List<Schema> loaded = ReflectionTestUtils.invokeMethod(jsNode, "loadSchema", Collections.emptyList());
            assertNotNull(loaded);
            assertEquals(1, loaded.size());

            Map<String, TableIndex> resultIndices = loaded.get(0).getIndices().stream()
                    .collect(Collectors.toMap(TableIndex::getIndexName, i -> i));
            assertEquals(Arrays.asList("idx_ab", "uk_a"),
                    resultIndices.keySet().stream().sorted().collect(Collectors.toList()));

            TableIndex keptUk = resultIndices.get("uk_a");
            assertEquals("YES", keptUk.getClustered());
            assertEquals("BTREE", keptUk.getIndexType());
            assertEquals("MYSQL", keptUk.getIndexSourceType());
            assertEquals("{\"desc\":\"uk_a\"}", keptUk.getDbIndexDescriptionJson());
            assertEquals(Collections.singletonList("a"),
                    keptUk.getColumns().stream().map(TableIndexColumn::getColumnName).collect(Collectors.toList()));

            TableIndex keptNormal = resultIndices.get("idx_ab");
            assertEquals("NO", keptNormal.getClustered());
            assertEquals("BTREE", keptNormal.getIndexType());
            assertEquals("MYSQL", keptNormal.getIndexSourceType());
            assertEquals("{\"desc\":\"idx_ab\"}", keptNormal.getDbIndexDescriptionJson());
            assertEquals(Collections.singletonList("a"),
                    keptNormal.getColumns().stream().map(TableIndexColumn::getColumnName).collect(Collectors.toList()));

            assertFalse(resultIndices.containsKey("uk_ab"));
            assertFalse(resultIndices.containsKey("cuk_bc"));
        }

        @Test
        void recreatedSameNameIndexDoesNotInheritRemovedIndexMetadata() {
            ObjectId taskId = new ObjectId();
            DatabaseNode src = new DatabaseNode();
            src.setId("src");
            src.setName("src");
            src.setConnectionId(new ObjectId().toHexString());
            src.setTableNames(Collections.singletonList("orders"));

            MigrateJsProcessorNode jsNode = new MigrateJsProcessorNode();
            jsNode.setId("js");
            jsNode.setName("js");
            jsNode.setScript("function process(r){ return r; }");

            Dag rawDag = new Dag(Collections.singletonList(new Edge("src", "js")), Arrays.asList(src, jsNode));
            DAG dag = DAG.build(rawDag);
            dag.setTaskId(taskId);
            dag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

            Schema sourceSchema = new Schema();
            sourceSchema.setName("orders");
            sourceSchema.setOriginalName("orders");
            sourceSchema.setAncestorsName("orders");
            sourceSchema.setFields(new ArrayList<>(Arrays.asList(
                    schemaField("a", "INT", 1),
                    schemaField("b", "INT", 2)
            )));
            TableIndex oldIndex = buildIndex("idx_rebuilt", false, false, "YES", "BTREE", "MYSQL", "{\"old\":true}", "a");
            sourceSchema.setIndices(new ArrayList<>(Collections.singletonList(oldIndex)));
            src.setOutputSchema(Collections.singletonList(sourceSchema));

            io.tapdata.entity.schema.TapIndex removed = new io.tapdata.entity.schema.TapIndex().name("idx_rebuilt");
            io.tapdata.entity.schema.TapIndex added = new io.tapdata.entity.schema.TapIndex().name("idx_rebuilt")
                    .indexField(new io.tapdata.entity.schema.TapIndexField().name("b").fieldAsc(true));

            DAGDataServiceImpl service = mock(DAGDataServiceImpl.class);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(taskId);
            taskDto.setName("t-rebuild-idx");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            taskDto.setTransformTaskId(new ObjectId().toHexString());
            when(service.getTaskById(taskId.toHexString())).thenReturn(taskDto);
            when(service.getJsResult(eq("js"), anyString(), org.mockito.ArgumentMatchers.any(TaskDto.class)))
                    .thenReturn(Arrays.asList(
                            new MigrateJsResultVo("REMOVE_INDEX", null, null, removed),
                            new MigrateJsResultVo("ADD_INDEX", null, null, added)
                    ));
            jsNode.setService(service);

            List<Schema> loaded = ReflectionTestUtils.invokeMethod(jsNode, "loadSchema", Collections.emptyList());
            assertNotNull(loaded);
            assertEquals(1, loaded.get(0).getIndices().size());
            TableIndex rebuilt = loaded.get(0).getIndices().get(0);
            assertEquals("idx_rebuilt", rebuilt.getIndexName());
            assertEquals(Collections.singletonList("b"),
                    rebuilt.getColumns().stream().map(TableIndexColumn::getColumnName).collect(Collectors.toList()));
            assertNull(rebuilt.getClustered());
            assertNull(rebuilt.getIndexType());
            assertNull(rebuilt.getIndexSourceType());
            assertNull(rebuilt.getDbIndexDescriptionJson());
        }

        @Test
        void dropsUniqueAndCoreUniqueIndexReferencingUpstreamSoftDeletedField() {
            ObjectId taskId = new ObjectId();
            DatabaseNode src = new DatabaseNode();
            src.setId("src");
            src.setName("src");
            src.setConnectionId(new ObjectId().toHexString());
            src.setTableNames(Collections.singletonList("orders"));

            MigrateJsProcessorNode jsNode = new MigrateJsProcessorNode();
            jsNode.setId("js");
            jsNode.setName("js");
            jsNode.setScript("function process(r){ return r; }");

            Dag rawDag = new Dag(Collections.singletonList(new Edge("src", "js")), Arrays.asList(src, jsNode));
            DAG dag = DAG.build(rawDag);
            dag.setTaskId(taskId);
            dag.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);

            Field activeA = schemaField("a", "INT", 1);
            Field softDeletedB = schemaField("b", "INT", 2);
            softDeletedB.setDeleted(true);
            Field activeC = schemaField("c", "VARCHAR(32)", 3);

            Schema sourceSchema = new Schema();
            sourceSchema.setName("orders");
            sourceSchema.setOriginalName("orders");
            sourceSchema.setAncestorsName("orders");
            sourceSchema.setFields(new ArrayList<>(Arrays.asList(activeA, softDeletedB, activeC)));

            TableIndex ukRefDeleted = buildIndex("uk_ab", true, false, "NO", "BTREE", "MYSQL", "{\"desc\":\"uk_ab\"}", "a", "b");
            TableIndex cukRefDeleted = buildIndex("cuk_bc", false, true, "NO", "BTREE", "MYSQL", "{\"desc\":\"cuk_bc\"}", "b", "c");
            TableIndex ukActiveOnly = buildIndex("uk_a", true, false, "YES", "BTREE", "MYSQL", "{\"desc\":\"uk_a\"}", "a");
            sourceSchema.setIndices(new ArrayList<>(Arrays.asList(ukRefDeleted, cukRefDeleted, ukActiveOnly)));
            src.setOutputSchema(Collections.singletonList(sourceSchema));

            DAGDataServiceImpl service = mock(DAGDataServiceImpl.class);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(taskId);
            taskDto.setName("t-soft-del");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            taskDto.setTransformTaskId(new ObjectId().toHexString());
            when(service.getTaskById(taskId.toHexString())).thenReturn(taskDto);
            when(service.getJsResult(eq("js"), anyString(), org.mockito.ArgumentMatchers.any(TaskDto.class)))
                    .thenReturn(Collections.singletonList(
                            new MigrateJsResultVo("CREATE", "extra_col", new TapField("extra_col", "VARCHAR(16)").pos(4), null)));
            jsNode.setService(service);

            List<Schema> loaded = ReflectionTestUtils.invokeMethod(jsNode, "loadSchema", Collections.emptyList());
            assertNotNull(loaded);
            Map<String, TableIndex> resultIndices = loaded.get(0).getIndices().stream()
                    .collect(Collectors.toMap(TableIndex::getIndexName, i -> i));
            assertEquals(Collections.singleton("uk_a"), resultIndices.keySet());
            assertEquals("YES", resultIndices.get("uk_a").getClustered());
        }

        private Field schemaField(String name, String dataType, int pos) {
            Field f = new Field();
            f.setFieldName(name);
            f.setOriginalFieldName(name);
            f.setDataType(dataType);
            f.setColumnPosition(pos);
            return f;
        }

        private TableIndex buildIndex(String name, boolean unique, boolean coreUnique,
                                      String clustered, String indexType, String indexSourceType,
                                      String descJson, String... cols) {
            TableIndex idx = new TableIndex();
            idx.setIndexName(name);
            idx.setUnique(unique);
            idx.setCoreUnique(coreUnique);
            idx.setClustered(clustered);
            idx.setIndexType(indexType);
            idx.setIndexSourceType(indexSourceType);
            idx.setDbIndexDescriptionJson(descJson);
            List<TableIndexColumn> list = new ArrayList<>();
            for (String col : cols) {
                TableIndexColumn c = new TableIndexColumn();
                c.setColumnName(col);
                c.setColumnIsAsc(true);
                list.add(c);
            }
            idx.setColumns(list);
            return idx;
        }
    }
}
