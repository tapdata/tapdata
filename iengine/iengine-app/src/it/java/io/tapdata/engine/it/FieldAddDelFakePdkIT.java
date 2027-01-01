package io.tapdata.engine.it;

import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.Job;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.processor.FieldProcessUtil;
import com.tapdata.processor.dataflow.FieldDataFlowProcessor;
import com.tapdata.processor.dataflow.ProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.3（{@code FIELD_ADD_DEL_PROCESSOR}）Fake-PDK 零外库集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.3-01}：{@code deleteAllFields=false} 多字段 {@code REMOVE}（含不存在字段），验证全量与增量
 *       {@code INSERT}/{@code UPDATE}/{@code DELETE} 精准裁剪且幂等无异常；</li>
 *   <li>{@code ENG-09.3-02}：{@code deleteAllFields=true} 搭配 {@code REMOVE(operand="false")} 撤回白名单，
 *       验证全量与增量 {@code before}/{@code after} 均仅保留撤回字段；</li>
 *   <li>{@code ENG-09.3-03}：{@code OP_CREATE} 多类型默认值注入与已有非空字段不被覆盖，并锁定
 *       {@code ENG-09.3-DEF-02}（{@code type=null} NPE 与 {@code mergeSchema} 覆写为 {@code String}）；</li>
 *   <li>{@code ENG-09.3-04}：{@code deleteAllFields=true} 组合撤回旧字段与 {@code OP_CREATE} 新增字段，
 *       并锁定 {@code ENG-09.3-DEF-05}（{@code mergeSchema} L63 误判 {@code operand} 与 {@code fieldDdlEvent} NPE）。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#175}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class FieldAddDelFakePdkIT {

    @Test
    @DisplayName("ENG-09.3-01: deleteAllFields=false 多字段 REMOVE（含不存在字段）全量与增量 I/U/D 精准裁剪")
    void shouldRemoveConfiguredFieldsAndIgnoreMissingFieldsAcrossBatchAndCdc() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fad_remove");
            String table = pair.table();
            registerFourColTable(pair, table);

            pair.source()
                    .seedBatchRow(table, fourColRow(1, "alice", "sec_1", "tmp_1"))
                    .seedBatchRow(table, fourColRow(2, "bob", "sec_2", "tmp_2"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-remove-blacklist",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldAddDel("fad-rm", false, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "secret", "true", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "temp_flag", "true", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "non_existent_col", "true", null)))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fourColFields());

            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            Map<String, Object> r1 = pair.target().targetRow(table, 1);
            assertNotNull(r1);
            assertEquals("alice", r1.get("name"));
            assertFalse(r1.containsKey("secret"), "secret 应被黑名单删除");
            assertFalse(r1.containsKey("temp_flag"), "temp_flag 应被黑名单删除");
            assertFalse(r1.containsKey("non_existent_col"), "不存在字段删除应幂等无残留");

            // CDC INSERT / UPDATE / DELETE
            pair.source()
                    .emitInsert(table, fourColRow(3, "charlie", "sec_3", "tmp_3"))
                    .emitUpdate(table,
                            fourColRow(1, "alice", "sec_1", "tmp_1"),
                            fourColRow(1, "alice_v2", "sec_1_v2", "tmp_1_v2"))
                    .emitDelete(table, fourColRow(2, "bob", "sec_2", "tmp_2"));

            pair.target().awaitTargetRowValue(table, 1, "name", "alice_v2", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(table, 3, "name", "charlie", Duration.ofSeconds(30));
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));

            Map<String, Object> r1After = pair.target().targetRow(table, 1);
            assertNotNull(r1After);
            assertEquals("alice_v2", r1After.get("name"));
            assertFalse(r1After.containsKey("secret"));
            assertFalse(r1After.containsKey("temp_flag"));

            Map<String, Object> r3 = pair.target().targetRow(table, 3);
            assertNotNull(r3);
            assertEquals("charlie", r3.get("name"));
            assertFalse(r3.containsKey("secret"));
            assertFalse(r3.containsKey("temp_flag"));

            assertNull(pair.target().targetRow(table, 2), "CDC DELETE 应删除目标 id=2");
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "删除含不存在字段期间不应产生错误事件");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.3-02: deleteAllFields=true 搭配 REMOVE(operand=false) 撤回白名单裁剪全量与增量 before/after")
    void shouldRetainOnlyRolledBackWhitelistFieldsInBatchAndCdcBeforeAfter() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fad_delall_rb");
            String table = pair.table();
            registerFourColTable(pair, table);

            pair.source()
                    .seedBatchRow(table, fourColRow(1, "alpha", "drop_sec_1", "drop_tmp_1"))
                    .seedBatchRow(table, fourColRow(2, "beta", "drop_sec_2", "drop_tmp_2"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-delall-rollback",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldAddDel("fad-rb", true, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "id", "false", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "name", "false", null)))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fourColFields());

            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            Map<String, Object> r1 = pair.target().targetRow(table, 1);
            assertNotNull(r1);
            assertEquals("alpha", r1.get("name"));
            assertFalse(r1.containsKey("secret"), "deleteAllFields=true 未撤回字段 secret 应被删除");
            assertFalse(r1.containsKey("temp_flag"), "deleteAllFields=true 未撤回字段 temp_flag 应被删除");

            // CDC UPDATE 携带完整 before/after，校验下游收到的 TapUpdateRecordEvent 的 before 与 after 均仅含白名单字段
            pair.source().emitUpdate(table,
                    fourColRow(1, "alpha", "drop_sec_1", "drop_tmp_1"),
                    fourColRow(1, "alpha_v2", "drop_sec_1_v2", "drop_tmp_1_v2"));
            pair.target().awaitTargetRowValue(table, 1, "name", "alpha_v2", Duration.ofSeconds(30));

            TapUpdateRecordEvent updateEvent = pair.target().writtenRecords().stream()
                    .filter(TapUpdateRecordEvent.class::isInstance)
                    .map(TapUpdateRecordEvent.class::cast)
                    .filter(e -> e.getAfter() != null && "1".equals(String.valueOf(e.getAfter().get("id"))))
                    .findFirst()
                    .orElse(null);
            assertNotNull(updateEvent, "下游目标应收到 id=1 的 TapUpdateRecordEvent");
            assertNotNull(updateEvent.getAfter());
            assertEquals("alpha_v2", updateEvent.getAfter().get("name"));
            assertFalse(updateEvent.getAfter().containsKey("secret"), "CDC after 不应包含未撤回字段 secret");
            assertFalse(updateEvent.getAfter().containsKey("temp_flag"), "CDC after 不应包含未撤回字段 temp_flag");

            assertNotNull(updateEvent.getBefore(), "CDC UPDATE 应携带裁剪后的 before");
            assertEquals("alpha", updateEvent.getBefore().get("name"));
            assertFalse(updateEvent.getBefore().containsKey("secret"), "CDC before 不应包含未撤回字段 secret");
            assertFalse(updateEvent.getBefore().containsKey("temp_flag"), "CDC before 不应包含未撤回字段 temp_flag");

            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.3-03: OP_CREATE 多类型默认值注入与非空保留，并锁定 DEF-02（type=null NPE 与 mergeSchema 覆写 String）")
    void shouldInjectMultiTypeDefaultsPreserveExistingAndLockNullTypeDefect() throws Exception {
        // Part A: 真实 Fake-PDK 链路验证 OP_CREATE 7 种类型默认值注入且不覆盖已有非空字段
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fad_create");
            String table = pair.table();
            registerCreateTable(pair, table);

            Map<String, Object> row1 = new LinkedHashMap<>();
            row1.put("id", 1);
            row1.put("name", "existing_alice");
            pair.source().seedBatchRow(table, row1);

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-create-multitype",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldAddDel("fad-create", false, List.of(
                            TaskDtoBuilder.fieldOp("CREATE", "name", null, "String"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_str", null, "String"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_int", null, "Integer"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_long", null, "Long"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_double", null, "Double"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_date", null, "Date"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_map", null, "Map"),
                            TaskDtoBuilder.fieldOp("CREATE", "c_arr", null, "Array")))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, createTableFields());
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));

            Map<String, Object> targetRow = pair.target().targetRow(table, 1);
            assertNotNull(targetRow);
            assertEquals("existing_alice", targetRow.get("name"), "已有非空字段 name 不应被 OP_CREATE 默认值覆盖");
            assertEquals("", targetRow.get("c_str"), "String 默认值应为空字符串");
            assertEquals(0, ((Number) targetRow.get("c_int")).intValue(), "Integer 默认值应为 0");
            assertEquals(0L, ((Number) targetRow.get("c_long")).longValue(), "Long 默认值应为 0L");
            assertEquals(0.0D, ((Number) targetRow.get("c_double")).doubleValue(), 1e-9, "Double 默认值应为 0.0");
            assertNotNull(targetRow.get("c_date"), "Date 默认值应非空");
            assertInstanceOf(Map.class, targetRow.get("c_map"), "Map 默认值应为 Map");
            assertInstanceOf(List.class, targetRow.get("c_arr"), "Array 默认值应为 List");

            // CDC 增量同样注入多类型默认值且保留非空字段
            Map<String, Object> row2 = new LinkedHashMap<>();
            row2.put("id", 2);
            row2.put("name", "existing_cdc");
            pair.source().emitInsert(table, row2);
            pair.target().awaitTargetRowValue(table, 2, "name", "existing_cdc", Duration.ofSeconds(30));
            Map<String, Object> targetRow2 = pair.target().targetRow(table, 2);
            assertEquals("", targetRow2.get("c_str"));
            assertEquals(0, ((Number) targetRow2.get("c_int")).intValue());
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());

            h.stopCleanly(taskId);
        }

        // Part B: Strict XFAIL 锁定 ENG-09.3-DEF-02（1）FieldProcessUtil.getDefaultValue(null) 未判空直接 switch 抛 NPE
        FieldDataFlowProcessor processor = new FieldDataFlowProcessor(false);
        Stage stage = new Stage();
        FieldProcess createNullType = new FieldProcess();
        createNullType.setField("new_untyped_col");
        createNullType.setOp("CREATE");
        createNullType.setJavaType(null);
        stage.setOperations(new ArrayList<>(List.of(createNullType)));
        processor.initialize(new ProcessorContext(null, null, new Job(), null, null, null, null), stage);

        MessageEntity msg = new MessageEntity();
        msg.setOp("i");
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", 10);
        msg.setAfter(after);

        ItAssertions.expectKnownDefectException(
                "TAP-14147",
                "FieldProcessUtil.java:L330-L332,L360 getDefaultValue(javaType) 未对 null 判空导致 OP_CREATE type=null 抛 NPE",
                NullPointerException.class,
                "",
                () -> processor.process(msg));

        // Part C: Strict XFAIL 锁定 ENG-09.3-DEF-02（2）FieldAddDelProcessorNode.mergeSchema L81-83 硬编码覆写 CREATE 类型为 String
        FieldAddDelProcessorNode node = new FieldAddDelProcessorNode();
        node.setId("fad-schema-type");
        FieldProcessorNode.Operation createIntOp = TaskDtoBuilder.fieldOp("CREATE", "score", null, "Integer");
        createIntOp.setJava_type("Integer");
        node.setOperations(new ArrayList<>(List.of(createIntOp)));

        Schema inputSchema = new Schema();
        inputSchema.setOriginalName("t_create_schema");
        inputSchema.setFields(new ArrayList<>(List.of(TaskFixture.field("id", "INT", "{\"type\":8}", true, 1))));
        Schema merged = node.mergeSchema(List.of(inputSchema), null, new DAG.Options());

        Field scoreField = merged.getFields().stream()
                .filter(f -> "score".equals(f.getFieldName()))
                .findFirst()
                .orElse(null);
        assertNotNull(scoreField, "mergeSchema 应新增 score 字段");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14147",
                "FieldAddDelProcessorNode.java:L81-L83 无条件将 CREATE 的 type/java_type 硬编码覆写为 String",
                "ENG-09.3-DEF-02",
                () -> assertEquals("Integer", scoreField.getJavaType(),
                        "ENG-09.3-DEF-02: OP_CREATE 指定 Integer 时 mergeSchema 应保留 Integer 而非覆写为 String，实际=" + scoreField.getJavaType()));
    }

    @Test
    @DisplayName("ENG-09.3-04: deleteAllFields=true 组合撤回旧字段与 OP_CREATE 新增字段，并锁定 DEF-05（mergeSchema L63 与 fieldDdlEvent NPE）")
    void shouldCombineDeleteAllRollbackWithCreateAndLockSchemaAndDdlDefects() throws Exception {
        // Part A: 运行期组合 deleteAllFields=true + 撤回 id/name + OP_CREATE tag/score
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fad_combo");
            String table = pair.table();
            registerComboTable(pair, table);

            pair.source().seedBatchRow(table, fourColRow(1, "combo_a", "drop_sec", "drop_tmp"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-delall-rollback-create",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldAddDel("fad-combo", true, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "id", "false", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "name", "false", null),
                            TaskDtoBuilder.fieldOp("CREATE", "tag", null, "String"),
                            TaskDtoBuilder.fieldOp("CREATE", "score", null, "Integer")))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, comboTableFields());
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));

            Map<String, Object> r1 = pair.target().targetRow(table, 1);
            assertNotNull(r1);
            assertEquals("combo_a", r1.get("name"));
            assertFalse(r1.containsKey("secret"), "未撤回旧字段 secret 应删除");
            assertFalse(r1.containsKey("temp_flag"), "未撤回旧字段 temp_flag 应删除");
            assertEquals("", r1.get("tag"), "OP_CREATE 新增 String 字段 tag 应注入默认值");
            assertEquals(0, ((Number) r1.get("score")).intValue(), "OP_CREATE 新增 Integer 字段 score 应注入默认值");

            pair.source().emitInsert(table, fourColRow(2, "combo_cdc", "drop_sec_2", "drop_tmp_2"));
            pair.target().awaitTargetRowValue(table, 2, "name", "combo_cdc", Duration.ofSeconds(30));
            Map<String, Object> r2 = pair.target().targetRow(table, 2);
            assertFalse(r2.containsKey("secret"));
            assertEquals("", r2.get("tag"));
            assertEquals(0, ((Number) r2.get("score")).intValue());
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());

            h.stopCleanly(taskId);
        }

        // Part B: Strict XFAIL 锁定 ENG-09.3-DEF-05（1）FieldAddDelProcessorNode.mergeSchema L63 误判 o.getOperand() 而非 o.getOp()
        FieldAddDelProcessorNode nodeForMerge = new FieldAddDelProcessorNode();
        nodeForMerge.setId("fad-merge-l63");
        nodeForMerge.setDeleteAllFields(true);
        // 当某条操作 operand="CREATE"（如 op="CREATE", operand="CREATE", field="created_col"）且不在 rollbackFields 中，
        // L63 `!"CREATE".equals(o.getOperand()) || rollbackFields.contains(o.getField())` 会将其错误过滤掉
        FieldProcessorNode.Operation rbId = TaskDtoBuilder.fieldOp("REMOVE", "id", "false", null);
        FieldProcessorNode.Operation createOpWithOperand = TaskDtoBuilder.fieldOp("CREATE", "created_col", "CREATE", "String");
        nodeForMerge.setOperations(new ArrayList<>(List.of(rbId, createOpWithOperand)));

        Schema inputSchema = new Schema();
        inputSchema.setOriginalName("t_merge_l63");
        inputSchema.setFields(new ArrayList<>(List.of(
                TaskFixture.field("id", "INT", "{\"type\":8}", true, 1),
                TaskFixture.field("drop_col", "STRING", "{\"type\":10}", false, 2))));

        Schema merged = nodeForMerge.mergeSchema(List.of(inputSchema), null, new DAG.Options());
        boolean hasCreatedCol = merged.getFields().stream().anyMatch(f -> "created_col".equals(f.getFieldName()));
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14145",
                "FieldAddDelProcessorNode.java:L63 误写 !\"CREATE\".equals(o.getOperand())（应为 o.getOp()），导致 operand=CREATE 的新增字段被过滤",
                "ENG-09.3-DEF-05",
                () -> assertTrue(hasCreatedCol,
                        "ENG-09.3-DEF-05: mergeSchema 应保留 op=CREATE 的 created_col 字段，实际被 L63 误过滤"));

        // Part C: Strict XFAIL 锁定 ENG-09.3-DEF-05（2）FieldAddDelProcessorNode.fieldDdlEvent L171-177 未判空导致 operations=null 抛 NPE
        FieldAddDelProcessorNode nodeNullOps = new FieldAddDelProcessorNode();
        nodeNullOps.setId("fad-ddl-null-ops");
        nodeNullOps.setDeleteAllFields(true);
        nodeNullOps.setOperations(null);

        ItAssertions.expectKnownDefectException(
                "TAP-14145",
                "FieldAddDelProcessorNode.java:L171-L177 fieldDdlEvent 未对 operations 判空导致 deleteAllFields=true 且 operations=null 时抛 NPE",
                NullPointerException.class,
                "",
                () -> nodeNullOps.fieldDdlEvent(new TapNewFieldEvent()));
    }

    private static void registerFourColTable(EngineFeatureHarness.FakePdkPair pair, String tableName) {
        TapTable t = new TapTable(tableName);
        TapField id = pkIntField("id");
        t.add(id);
        t.add(strField("name"));
        t.add(strField("secret"));
        t.add(strField("temp_flag"));
        pair.source().withTable(t);
        pair.target().withTable(t);
    }

    private static List<Field> fourColFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2),
                TaskFixture.field("secret", "STRING", "{\"type\":10}", false, 3),
                TaskFixture.field("temp_flag", "STRING", "{\"type\":10}", false, 4));
    }

    private static void registerCreateTable(EngineFeatureHarness.FakePdkPair pair, String tableName) {
        TapTable src = new TapTable(tableName);
        src.add(pkIntField("id"));
        src.add(strField("name"));
        pair.source().withTable(src);

        TapTable tgt = new TapTable(tableName);
        tgt.add(pkIntField("id"));
        tgt.add(strField("name"));
        tgt.add(strField("c_str"));
        tgt.add(intField("c_int"));
        tgt.add(intField("c_long"));
        tgt.add(intField("c_double"));
        tgt.add(new TapField("c_date", "DATETIME").tapType(new TapDateTime().fraction(3)).nullable(true));
        tgt.add(new TapField("c_map", "MAP").tapType(new TapMap()).nullable(true));
        tgt.add(new TapField("c_arr", "ARRAY").tapType(new TapArray()).nullable(true));
        pair.target().withTable(tgt);
    }

    private static List<Field> createTableFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2));
    }

    private static void registerComboTable(EngineFeatureHarness.FakePdkPair pair, String tableName) {
        TapTable src = new TapTable(tableName);
        src.add(pkIntField("id"));
        src.add(strField("name"));
        src.add(strField("secret"));
        src.add(strField("temp_flag"));
        pair.source().withTable(src);

        TapTable tgt = new TapTable(tableName);
        tgt.add(pkIntField("id"));
        tgt.add(strField("name"));
        tgt.add(strField("tag"));
        tgt.add(intField("score"));
        pair.target().withTable(tgt);
    }

    private static List<Field> comboTableFields() {
        return fourColFields();
    }

    private static TapField pkIntField(String name) {
        TapField f = new TapField(name, "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        f.setPrimaryKey(true);
        return f;
    }

    private static TapField intField(String name) {
        return new TapField(name, "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .nullable(true);
    }

    private static TapField strField(String name) {
        return new TapField(name, "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
    }

    private static Map<String, Object> fourColRow(int id, String name, String secret, String tempFlag) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        m.put("secret", secret);
        m.put("temp_flag", tempFlag);
        return m;
    }
}
