package io.tapdata.engine.it;

import com.tapdata.entity.FieldProcess;
import com.tapdata.entity.Job;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.processor.FieldProcessUtil;
import com.tapdata.processor.dataflow.FieldDataFlowProcessor;
import com.tapdata.processor.dataflow.ProcessorContext;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.exception.DDLException;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.value.TapStringValue;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorNode;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.4（{@code FIELD_PROCESSOR}）Fake-PDK 零外库集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.4-001}：单节点组合 {@code RENAME}/{@code REMOVE}/{@code CREATE}/{@code CONVERT}
 *       在全量与增量 I/U/D 链路执行并锁定 D1（{@code TAP-14173}）；</li>
 *   <li>{@code ENG-09.4-002}：操作确定性排序（{@code RENAME -> REMOVE -> CONVERT -> CREATE}）、重复执行幂等、
 *       {@code FieldProcessorNode.mergeSchema()} 校验并锁定 D2（{@code TAP-14174}）与 D3（{@code TAP-14175}）；</li>
 *   <li>{@code ENG-09.4-003}：空值、缺失字段与嵌套路径（{@code user.profile.email}）兼容校验并锁定 D4（{@code TAP-14176}）；</li>
 *   <li>{@code ENG-09.4-004}：CDC INSERT/UPDATE/DELETE {@code before}/{@code after} 载荷一致性与
 *       {@code fieldDdlEvent()} / TM {@code FieldEditStrategyImpl} 校验并锁定 D5（{@code TAP-14177}）。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#176}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class FieldProcessorFakePdkIT {

    @Test
    @DisplayName("ENG-09.4-001: 单节点组合 RENAME/REMOVE/CREATE/CONVERT 全量+CDC I/U/D 并锁定 D1 (TAP-14173)")
    void shouldExecuteCompositeRenameRemoveCreateConvertAcrossBatchAndCdc() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fp_comp");
            String table = pair.table();
            registerCompositeTable(pair, table);
            List<Field> fields = compositeFields();

            pair.source()
                    .seedBatchRow(table, compositeRow(1, "alice", "secret_1", 42))
                    .seedBatchRow(table, compositeRow(2, "bob", "secret_2", 99));

            FieldProcessorNode.Operation convertOp = TaskDtoBuilder.fieldOp("CONVERT", "raw_score", "STRING", "String");
            convertOp.setOriginalDataType("INT");
            // D2 (TAP-14174) 会导致带 id 的 CREATE 在 engineTransformSchema(schema==null) 时触发 NPE；
            // 置 id=null 绕过 mergeSchema(L63) 启动崩溃，确保运行期 HazelcastProcessorNode 完整执行四类复合操作（D2 本身在 ENG-09.4-002 严格锁定）
            FieldProcessorNode.Operation createOp = TaskDtoBuilder.fieldOp("CREATE", "extra_tag", null, "String");
            createOp.setId(null);

            List<FieldProcessorNode.Operation> ops = List.of(
                    TaskDtoBuilder.fieldOp("RENAME", "old_name", "display_name", null),
                    TaskDtoBuilder.fieldOp("REMOVE", "drop_col", null, null),
                    createOp,
                    convertOp
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-composite-001",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldEdit("fp-comp", ops)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            // 1. 全量阶段：RENAME / REMOVE / CREATE 均精确落盘
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            Map<String, Object> row1 = pair.target().targetRow(table, 1);
            assertNotNull(row1);
            assertEquals("alice", row1.get("display_name"));
            assertFalse(row1.containsKey("old_name"), "RENAME 后旧字段 old_name 应移除");
            assertFalse(row1.containsKey("drop_col"), "REMOVE 后字段 drop_col 应移除");
            assertTrue(row1.containsKey("extra_tag"), "CREATE 后应生成新字段 extra_tag");
            assertEquals("", row1.get("extra_tag"), "CREATE String 默认值应为空串");

            // 2. 锁定 D1 (TAP-14173): HazelcastProcessorNode.needTransformValue() 遗漏 FIELD_PROCESSOR，
            //    运行期不会解包 TapValue，导致真实 PDK TapStringValue 进入 FieldProcessUtil.convert(INTEGER) 失败
            FieldProcessorNode fpNode = new FieldProcessorNode();
            fpNode.setId("fp-comp");
            fpNode.setName("fp-comp");
            fpNode.setOperations(ops);
            HazelcastProcessorNode fpRuntimeNode = new HazelcastProcessorNode(
                    DataProcessorContext.newBuilder().withNode(fpNode).withTaskDto(task).build());
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14173",
                    "HazelcastProcessorNode.java:L359-L365 needTransformValue() 遗漏 FIELD_PROCESSOR 导致 TapValue 未解包破坏 CONVERT",
                    "TAP-14173",
                    () -> assertTrue(fpRuntimeNode.needTransformValue(),
                            "TAP-14173: FIELD_PROCESSOR 的 HazelcastProcessorNode.needTransformValue() 应返回 true 以解包 TapValue"));
            Map<String, Object> tapValueRecord = new LinkedHashMap<>();
            tapValueRecord.put("raw_score", new TapStringValue("42"));
            ItAssertions.expectKnownDefectException(
                    "TAP-14173",
                    "因 needTransformValue()=false 未解包 TapStringValue，FieldProcessUtil.convert(INTEGER) 无法解析 TapStringValue",
                    Exception.class,
                    "Convert value",
                    () -> FieldProcessUtil.fieldProcess(tapValueRecord,
                            List.of(fieldProcess("CONVERT", "raw_score", "INTEGER", "Integer"))));

            // 3. 增量阶段：CDC INSERT / UPDATE / DELETE
            pair.source()
                    .emitInsert(table, compositeRow(3, "charlie", "secret_3", 100))
                    .emitUpdate(table,
                            compositeRow(1, "alice", "secret_1", 42),
                            compositeRow(1, "alice_v2", "secret_1_v2", 84))
                    .emitDelete(table, compositeRow(2, "bob", "secret_2", 99));

            pair.target().awaitTargetRowValue(table, 3, "display_name", "charlie", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(table, 1, "display_name", "alice_v2", Duration.ofSeconds(30));
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));

            Map<String, Object> row1Updated = pair.target().targetRow(table, 1);
            assertNotNull(row1Updated);
            assertEquals("alice_v2", row1Updated.get("display_name"));
            assertFalse(row1Updated.containsKey("old_name"));
            assertFalse(row1Updated.containsKey("drop_col"));
            assertEquals("", row1Updated.get("extra_tag"));

            Map<String, Object> row3 = pair.target().targetRow(table, 3);
            assertNotNull(row3);
            assertEquals("charlie", row3.get("display_name"));
            assertFalse(row3.containsKey("drop_col"));
            assertEquals("", row3.get("extra_tag"));
            assertNull(pair.target().targetRow(table, 2), "CDC DELETE 行 id=2 应从目标移除");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.4-002: 操作确定性排序、重复执行幂等、mergeSchema 校验并锁定 D2 (TAP-14174) 与 D3 (TAP-14175)")
    void shouldSortOperationsDeterministicallyBeIdempotentAndMergeSchema() throws Exception {
        // 1. 验证 FieldProcessUtil.sortFieldProcess() 确定性排序：RENAME(深层优先) -> REMOVE -> CONVERT -> CREATE(浅层优先)
        List<FieldProcess> shuffled = new ArrayList<>();
        shuffled.add(fieldProcess("CREATE", "a.b.c", null, "String"));
        shuffled.add(fieldProcess("CREATE", "a", null, "Map"));
        shuffled.add(fieldProcess("CONVERT", "score", "STRING", "String"));
        shuffled.add(fieldProcess("REMOVE", "drop_me", null, null));
        shuffled.add(fieldProcess("RENAME", "user", "account", null));
        shuffled.add(fieldProcess("RENAME", "user.profile.email", "contact_email", null));

        FieldProcessUtil.sortFieldProcess(shuffled);
        List<String> actualOrder = shuffled.stream()
                .map(fp -> fp.getOp() + ":" + fp.getField())
                .toList();
        assertEquals(List.of(
                "RENAME:user.profile.email",
                "RENAME:user",
                "REMOVE:drop_me",
                "CONVERT:score",
                "CREATE:a",
                "CREATE:a.b.c"
        ), actualOrder, "sortFieldProcess 必须稳定排序为 RENAME(深->浅) -> REMOVE -> CONVERT -> CREATE(浅->深)");

        // 2. 验证重复执行幂等性（REMOVE + CREATE + CONVERT 重复执行两次输出一致）
        List<FieldProcess> idempotentOps = new ArrayList<>();
        idempotentOps.add(fieldProcess("REMOVE", "obsolete", null, null));
        idempotentOps.add(fieldProcess("CONVERT", "amount", "STRING", "String"));
        idempotentOps.add(fieldProcess("CREATE", "tag", null, "String"));
        FieldProcessUtil.sortFieldProcess(idempotentOps);

        Map<String, Object> rec = new LinkedHashMap<>();
        rec.put("id", 1);
        rec.put("obsolete", "x");
        rec.put("amount", 123);
        FieldProcessUtil.fieldProcess(rec, idempotentOps);
        Map<String, Object> afterFirstPass = new LinkedHashMap<>(rec);
        FieldProcessUtil.fieldProcess(rec, idempotentOps);
        assertEquals(afterFirstPass, rec, "重复执行 REMOVE+CONVERT+CREATE 应保持幂等");
        assertEquals("123", rec.get("amount"));
        assertEquals("", rec.get("tag"));
        assertFalse(rec.containsKey("obsolete"));

        // 3. 验证 FieldProcessorNode.mergeSchema() 正常路径与锁定 D2 (TAP-14174)
        FieldProcessorNode node = new FieldProcessorNode();
        node.setId("fp-merge-node");
        node.setName("fp-merge-node");
        FieldProcessorNode.Operation createOp = TaskDtoBuilder.fieldOp("CREATE", "new_col", null, "String");
        FieldProcessorNode.Operation convertOp = TaskDtoBuilder.fieldOp("CONVERT", "score", "STRING", "String");
        FieldProcessorNode.Operation removeOp = TaskDtoBuilder.fieldOp("REMOVE", "temp_col", null, null);
        FieldProcessorNode.Operation renameOp = TaskDtoBuilder.fieldOp("RENAME", "old_col", "renamed_col", null);
        node.setOperations(List.of(createOp, removeOp, renameOp, convertOp));

        Schema inputSchema = buildTmSchema("t_merge", List.of(
                tmField("id", "INT", "{\"type\":2}"),
                tmField("old_col", "STRING", "{\"type\":10}"),
                tmField("temp_col", "STRING", "{\"type\":10}"),
                tmField("score", "INT", "{\"type\":2}")
        ));
        Schema targetSchema = buildTmSchema("t_merge", List.of());

        Schema merged = node.mergeSchema(List.of(inputSchema), targetSchema, null);
        assertNotNull(merged);
        assertTrue(merged.getFields().stream().anyMatch(f -> "renamed_col".equals(f.getFieldName())));
        assertFalse(merged.getFields().stream().anyMatch(f -> "temp_col".equals(f.getFieldName())));
        Field createdField = merged.getFields().stream()
                .filter(f -> "new_col".equals(f.getFieldName())).findFirst().orElse(null);
        Field convertedField = merged.getFields().stream()
                .filter(f -> "score".equals(f.getFieldName())).findFirst().orElse(null);
        assertNotNull(createdField);
        assertNotNull(convertedField);
        assertEquals("String", convertedField.getDataType());

        // 锁定 D2a (TAP-14174): mergeSchema(inputSchemas, null, null) 在 CREATE 分支解引用 schema.getOriginalName() 抛出 NPE
        ItAssertions.expectKnownDefectException(
                "TAP-14174",
                "FieldProcessorNode.java:L70 mergeSchema() 在 schema==null 时解引用 schema.getOriginalName() 抛出 NPE",
                NullPointerException.class,
                "getOriginalName",
                () -> node.mergeSchema(List.of(inputSchema), null, null));

        // 锁定 D2b (TAP-14174): CREATE 新字段 tapType 为 null 且 CONVERT 未同步更新 tapType / dataTypeTemp
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14174",
                "FieldProcessorNode.java:L70,L82-L88 mergeSchema() CREATE 遗漏 tapType 且 CONVERT 保留陈旧 tapType/dataTypeTemp",
                "TAP-14174",
                () -> {
                    assertNotNull(createdField.getTapType(),
                            "TAP-14174: mergeSchema CREATE 字段应填充有效 tapType");
                    assertFalse("{\"type\":2}".equals(convertedField.getTapType()),
                            "TAP-14174: mergeSchema CONVERT 应更新 tapType 而非保留旧数值类型");
                });

        // 锁定 D2c (TAP-14174): mergeSchema() 按原始列表顺序执行（CREATE 在 REMOVE 之前导致字段被后续 REMOVE 误删，与运行期排序相反）
        FieldProcessorNode orderNode = new FieldProcessorNode();
        orderNode.setId("fp-order-node");
        orderNode.setOperations(List.of(
                TaskDtoBuilder.fieldOp("CREATE", "reborn_col", null, "String"),
                TaskDtoBuilder.fieldOp("REMOVE", "reborn_col", null, null)
        ));
        Schema orderIn = buildTmSchema("t_order", List.of(tmField("reborn_col", "STRING", "{\"type\":10}")));
        Schema orderOut = orderNode.mergeSchema(List.of(orderIn), buildTmSchema("t_order", List.of()), null);
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14174",
                "FieldProcessorNode.java:L62-L89 mergeSchema() 未按运行期 sortFieldProcess 顺序（REMOVE->CREATE）执行",
                "TAP-14174",
                () -> assertTrue(orderOut.getFields().stream().anyMatch(f -> "reborn_col".equals(f.getFieldName())),
                        "TAP-14174: 运行期先 REMOVE 再 CREATE 会保留 reborn_col，mergeSchema 应与其一致"));

        // 4. 锁定 D3 (TAP-14175): FieldProcessUtil.getDefaultValue(null) 在 L360 switch(javaType) 缺判空抛出 NPE
        FieldProcess nullTypeCreate = fieldProcess("CREATE", "null_type_col", null, null);
        Map<String, Object> npeRec = new LinkedHashMap<>();
        npeRec.put("id", 1);
        ItAssertions.expectKnownDefectException(
                "TAP-14175",
                "FieldProcessUtil.java:L358-L360 getDefaultValue() 缺少 javaType 判空保护，type==null 时抛出 NPE",
                NullPointerException.class,
                "String.hashCode()",
                () -> FieldProcessUtil.fieldProcess(npeRec, List.of(nullTypeCreate)));
    }

    @Test
    @DisplayName("ENG-09.4-003: 空值、缺失字段与嵌套路径 (user.profile.email) 兼容并锁定 D4 (TAP-14176)")
    void shouldHandleNullMissingAndNestedPaths() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fp_nested");
            String table = pair.table();
            registerNestedTable(pair, table);
            List<Field> fields = nestedFields();

            Map<String, Object> rowWithNested = new LinkedHashMap<>();
            rowWithNested.put("id", 1);
            rowWithNested.put("nullable_col", null);
            Map<String, Object> profile = new LinkedHashMap<>();
            profile.put("email", "alice@example.com");
            profile.put("drop_nested", "gone");
            Map<String, Object> user = new LinkedHashMap<>();
            user.put("profile", profile);
            rowWithNested.put("user", user);

            Map<String, Object> rowMissingFields = new LinkedHashMap<>();
            rowMissingFields.put("id", 2);
            // 故意省略 nullable_col 与 user 嵌套结构

            pair.source()
                    .seedBatchRow(table, rowWithNested)
                    .seedBatchRow(table, rowMissingFields);

            // 运行期 renameField 约定嵌套 operand 传叶名 "contact_email"；CREATE 置 id=null 绕过 D2 (TAP-14174) 启动期 NPE
            FieldProcessorNode.Operation createFlag = TaskDtoBuilder.fieldOp("CREATE", "default_flag", null, "String");
            createFlag.setId(null);
            List<FieldProcessorNode.Operation> ops = List.of(
                    TaskDtoBuilder.fieldOp("RENAME", "nullable_col", "renamed_nullable", null),
                    TaskDtoBuilder.fieldOp("RENAME", "user.profile.email", "contact_email", null),
                    TaskDtoBuilder.fieldOp("REMOVE", "user.profile.drop_nested", null, null),
                    TaskDtoBuilder.fieldOp("REMOVE", "non_existent_field", null, null),
                    createFlag
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fp-nested-003",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldEdit("fp-nested", ops)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));

            Map<String, Object> targetRow1 = pair.target().targetRow(table, 1);
            assertNotNull(targetRow1);
            assertTrue(targetRow1.containsKey("renamed_nullable"));
            assertNull(targetRow1.get("renamed_nullable"), "null 字段改名后应保持 null 不 NPE");
            assertEquals("", targetRow1.get("default_flag"));
            @SuppressWarnings("unchecked")
            Map<String, Object> targetUser = (Map<String, Object>) targetRow1.get("user");
            assertNotNull(targetUser);
            @SuppressWarnings("unchecked")
            Map<String, Object> targetProfile = (Map<String, Object>) targetUser.get("profile");
            assertNotNull(targetProfile);
            // 因 D1 (TAP-14173) needTransformValue()=false，真实 PDK 链路中 user 保持 TapMapValue，导致运行期无法穿透嵌套路径
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14173",
                    "HazelcastProcessorNode.needTransformValue()=false 导致嵌套 TapMapValue 未解包，嵌套路径 user.profile.email 改名失效",
                    "TAP-14173",
                    () -> assertEquals("alice@example.com", targetProfile.get("contact_email"),
                            "TAP-14173: 真实链路嵌套路径 user.profile.email 应改名为 contact_email，实际 profile=" + targetProfile));

            Map<String, Object> targetRow2 = pair.target().targetRow(table, 2);
            assertNotNull(targetRow2);
            assertFalse(targetRow2.containsKey("renamed_nullable"), "缺失字段不应凭空改名生成");
            assertEquals("", targetRow2.get("default_flag"), "缺失其他字段时 CREATE 仍应正常补齐");

            h.stopCleanly(taskId);
        }

        // 解包后的纯 Map 嵌套路径校验：user.profile.email -> contact_email 与嵌套 REMOVE 正常生效
        Map<String, Object> unwrappedNested = new LinkedHashMap<>();
        Map<String, Object> unwrappedProfile = new LinkedHashMap<>();
        unwrappedProfile.put("email", "alice@example.com");
        unwrappedProfile.put("drop_nested", "gone");
        Map<String, Object> unwrappedUser = new LinkedHashMap<>();
        unwrappedUser.put("profile", unwrappedProfile);
        unwrappedNested.put("user", unwrappedUser);
        FieldProcessUtil.fieldProcess(unwrappedNested, List.of(
                fieldProcess("RENAME", "user.profile.email", "contact_email", null),
                fieldProcess("REMOVE", "user.profile.drop_nested", null, null)
        ));
        assertFalse(unwrappedProfile.containsKey("email"), "解包后嵌套 RENAME 应移除原 user.profile.email");
        assertFalse(unwrappedProfile.containsKey("drop_nested"), "解包后嵌套 REMOVE 应移除 user.profile.drop_nested");
        // FieldProcessUtil.renameField() L298 调用 MapUtilV2.putValueInMap(data, operand, value) 传入未转义 "."，
        // 导致 "user.profile.contact_email" 被扁平化为顶层键而非写回 user.profile
        assertEquals("alice@example.com", unwrappedNested.get("user.profile.contact_email"),
                "实测缺陷表征：renameField 将嵌套路径扁平化写入顶层键 user.profile.contact_email");
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14176",
                "FieldProcessUtil.java:L298 renameField() 调用 MapUtilV2.putValueInMap 未转义 '.' 导致嵌套路径扁平化而非写入 user.profile.contact_email",
                "TAP-14176",
                () -> assertEquals("alice@example.com", unwrappedProfile.get("contact_email"),
                        "TAP-14176: 解包后嵌套路径 user.profile.email 应改名为 user.profile.contact_email，实际 profile=" + unwrappedProfile));

        // 锁定 D4a (TAP-14176): FieldProcessUtil.renameField() 原地改写 Map，导致互换对 [RENAME(a->b), RENAME(b->a)] 覆盖并永久丢失原始 b
        Map<String, Object> swapData = new LinkedHashMap<>();
        swapData.put("a", "orig_A");
        swapData.put("b", "orig_B");
        FieldProcessUtil.fieldProcess(swapData, List.of(
                fieldProcess("RENAME", "a", "b", null),
                fieldProcess("RENAME", "b", "a", null)
        ));
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14176",
                "FieldProcessUtil.java:L294-L298 renameField() 原地改写导致互换对 [a->b, b->a] 覆盖丢失原始 b",
                "TAP-14176",
                () -> {
                    assertEquals("orig_B", swapData.get("a"),
                            "TAP-14176: 互换后 a 应等于原始 orig_B，实际=" + swapData);
                    assertEquals("orig_A", swapData.get("b"),
                            "TAP-14176: 互换后 b 应等于原始 orig_A，实际=" + swapData);
                });

        // 锁定 D4b (TAP-14176): 嵌套路径传入完整目标路径（与 mergeSchema 语义一致）时，renameField() L287-L292 无条件再拼父前缀导致双重嵌套
        Map<String, Object> doublePrefixData = new LinkedHashMap<>();
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("email", "bob@example.com");
        Map<String, Object> u = new LinkedHashMap<>();
        u.put("profile", p);
        doublePrefixData.put("user", u);
        FieldProcessUtil.fieldProcess(doublePrefixData, List.of(
                fieldProcess("RENAME", "user.profile.email", "user.profile.contact_email", null)
        ));
        assertEquals("bob@example.com", doublePrefixData.get("user.profile.user.profile.contact_email"),
                "实测缺陷表征：renameField L287-L292 对完整路径 operand 无条件拼父前缀并落入 user.profile.user.profile.contact_email");
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14176",
                "FieldProcessUtil.java:L287-L292 renameField() 对嵌套路径无条件拼接父前缀导致双重前缀 user.profile.user.profile.contact_email",
                "TAP-14176",
                () -> {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> resUser = (Map<String, Object>) doublePrefixData.get("user");
                    assertNotNull(resUser, "TAP-14176: 完整路径 operand 不应双重拼接前缀并掏空 user，实际=" + doublePrefixData);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> resProfile = (Map<String, Object>) resUser.get("profile");
                    assertNotNull(resProfile, "TAP-14176: 应保留 user.profile 结构");
                    assertEquals("bob@example.com", resProfile.get("contact_email"),
                            "TAP-14176: 完整路径 operand 不应双重拼接前缀，实际 profile=" + resProfile);
                });
    }

    @Test
    @DisplayName("ENG-09.4-004: CDC before/after 载荷一致性及 fieldDdlEvent/FieldEditStrategyImpl 校验并锁定 D5 (TAP-14177)")
    void shouldMaintainCdcBeforeAfterConsistencyAndDdlValidation() throws Exception {
        // 1. 验证 FieldDataFlowProcessor.process() 在 INSERT / UPDATE / DELETE 上对 before 与 after 的完全一致变换
        Stage stage = new Stage();
        stage.setId("fp-cdc-stage");
        stage.setOperations(new ArrayList<>(List.of(
                fieldProcess("RENAME", "old_name", "display_name", null),
                fieldProcess("REMOVE", "drop_col", null, null),
                fieldProcess("CREATE", "audit_tag", null, "String"),
                fieldProcess("CONVERT", "score", "STRING", "String")
        )));
        FieldDataFlowProcessor processor = new FieldDataFlowProcessor();
        Job job = new Job();
        job.setId("job-fp-004");
        processor.initialize(new ProcessorContext(null, null, job, null, null, null, null), stage);

        // 1a. INSERT
        MessageEntity insertMsg = new MessageEntity();
        insertMsg.setOp("i");
        insertMsg.setTableName("t_cdc");
        insertMsg.setAfter(new LinkedHashMap<>(Map.of("id", 1, "old_name", "alice", "drop_col", "x", "score", 10)));
        MessageEntity insertOut = processor.process(insertMsg);
        assertEquals("alice", insertOut.getAfter().get("display_name"));
        assertEquals("10", insertOut.getAfter().get("score"));
        assertEquals("", insertOut.getAfter().get("audit_tag"));
        assertFalse(insertOut.getAfter().containsKey("old_name"));
        assertFalse(insertOut.getAfter().containsKey("drop_col"));

        // 1b. UPDATE: before 与 after 同步按相同操作集变换
        MessageEntity updateMsg = new MessageEntity();
        updateMsg.setOp("u");
        updateMsg.setTableName("t_cdc");
        updateMsg.setBefore(new LinkedHashMap<>(Map.of("id", 1, "old_name", "alice", "drop_col", "x", "score", 10)));
        updateMsg.setAfter(new LinkedHashMap<>(Map.of("id", 1, "old_name", "alice_v2", "drop_col", "y", "score", 20)));
        MessageEntity updateOut = processor.process(updateMsg);
        assertEquals("alice", updateOut.getBefore().get("display_name"), "UPDATE before 应同步改名");
        assertEquals("10", updateOut.getBefore().get("score"), "UPDATE before 应同步类型转换");
        assertEquals("", updateOut.getBefore().get("audit_tag"), "UPDATE before 应同步补齐 CREATE 默认值");
        assertFalse(updateOut.getBefore().containsKey("drop_col"), "UPDATE before 应同步删除 drop_col");
        assertEquals("alice_v2", updateOut.getAfter().get("display_name"), "UPDATE after 应同步改名");
        assertEquals("20", updateOut.getAfter().get("score"), "UPDATE after 应同步类型转换");
        assertFalse(updateOut.getAfter().containsKey("drop_col"), "UPDATE after 应同步删除 drop_col");

        // 1c. DELETE: before 同步变换
        MessageEntity deleteMsg = new MessageEntity();
        deleteMsg.setOp("d");
        deleteMsg.setTableName("t_cdc");
        deleteMsg.setBefore(new LinkedHashMap<>(Map.of("id", 1, "old_name", "alice_v2", "drop_col", "y", "score", 20)));
        MessageEntity deleteOut = processor.process(deleteMsg);
        assertEquals("alice_v2", deleteOut.getBefore().get("display_name"), "DELETE before 应同步改名");
        assertEquals("20", deleteOut.getBefore().get("score"), "DELETE before 应同步类型转换");
        assertFalse(deleteOut.getBefore().containsKey("drop_col"), "DELETE before 应同步删除 drop_col");

        // 2. 验证 Operation.matchPdkFieldEvent() 本身逻辑有效（证明并非未实现，而是被 fieldDdlEvent 遗漏调用）
        FieldProcessorNode.Operation renameOp = TaskDtoBuilder.fieldOp("RENAME", "old_name", "display_name", null);
        TapDropFieldEvent dropEvent = new TapDropFieldEvent();
        dropEvent.setFieldName("old_name");
        assertThrows(DDLException.class, () -> renameOp.matchPdkFieldEvent(dropEvent),
                "Operation.matchPdkFieldEvent 应拦截与 RENAME 源字段冲突的 DROP DDL");

        TapNewFieldEvent dupNewEvent = new TapNewFieldEvent();
        dupNewEvent.setNewFields(List.of(new TapField("display_name", "STRING")));
        assertThrows(DDLException.class, () -> renameOp.matchPdkFieldEvent(dupNewEvent),
                "Operation.matchPdkFieldEvent 应拦截与 RENAME 目标字段重名的 ADD DDL");

        TapAlterFieldNameEvent alterNameEvent = new TapAlterFieldNameEvent();
        alterNameEvent.setNameChange(new ValueChange<>("old_name", "renamed_src"));
        renameOp.matchPdkFieldEvent(alterNameEvent);
        assertEquals("renamed_src", renameOp.getField(), "Operation.matchPdkFieldEvent 应联动更新 RENAME 源字段名");

        // 3. 锁定 D5 (TAP-14177):
        //    (a) FieldProcessorNode.fieldDdlEvent() 为空方法体（L278-L281），从未调用 Operation.matchPdkFieldEvent()
        //    (b) TM FieldEditStrategyImpl（L42-L44）仅过滤 FieldRenameProcessorNode / MigrateFieldRenameProcessorNode，
        //        跳过 FieldProcessorNode 且 L91 误用 anyMatch（应为 noneMatch）
        FieldProcessorNode ddlNode = new FieldProcessorNode();
        ddlNode.setId("fp-ddl-node");
        ddlNode.setName("fp-ddl-node");
        ddlNode.setOperations(List.of(TaskDtoBuilder.fieldOp("RENAME", "old_name", "display_name", null)));
        assertFalse(FieldRenameProcessorNode.class.isInstance(ddlNode),
                "FieldProcessorNode 非 FieldRenameProcessorNode 子类，被 FieldEditStrategyImpl L43 过滤跳过");
        assertFalse(MigrateFieldRenameProcessorNode.class.isInstance(ddlNode),
                "FieldProcessorNode 非 MigrateFieldRenameProcessorNode 子类，被 FieldEditStrategyImpl L43 过滤跳过");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14177",
                "FieldProcessorNode.java:L278-L281 fieldDdlEvent() 为空方法体，未委托 Operation.matchPdkFieldEvent() 拦截冲突 DDL",
                "TAP-14177",
                () -> assertThrows(DDLException.class, () -> ddlNode.fieldDdlEvent(dropEvent),
                        "TAP-14177: FieldProcessorNode.fieldDdlEvent(dropEvent) 应抛出 DDLException"));
    }

    private static FieldProcess fieldProcess(String op, String field, String operand, String javaType) {
        FieldProcess fp = new FieldProcess();
        fp.setOp(op);
        fp.setField(field);
        fp.setOperand(operand != null ? operand : field);
        fp.setJavaType(javaType);
        return fp;
    }

    private static void registerCompositeTable(EngineFeatureHarness.FakePdkPair pair, String table) {
        TapTable t = new TapTable(table);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("old_name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        t.add(new TapField("drop_col", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        t.add(new TapField("raw_score", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .nullable(true));
        pair.source().withTable(t);
        pair.target().withTable(t);
    }

    private static List<Field> compositeFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("old_name", "STRING", "{\"type\":10}", false),
                TaskFixture.field("drop_col", "STRING", "{\"type\":10}", false),
                TaskFixture.field("raw_score", "INT", "{\"type\":8}", false)
        );
    }

    private static Map<String, Object> compositeRow(int id, String oldName, String dropCol, int rawScore) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("old_name", oldName);
        row.put("drop_col", dropCol);
        row.put("raw_score", rawScore);
        return row;
    }

    private static void registerNestedTable(EngineFeatureHarness.FakePdkPair pair, String table) {
        TapTable t = new TapTable(table);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        t.add(id);
        t.add(new TapField("nullable_col", "STRING").tapType(new TapString().bytes(65535L)).nullable(true));
        t.add(new TapField("user", "MAP").tapType(new TapMap()).nullable(true));
        pair.source().withTable(t);
        pair.target().withTable(t);
    }

    private static List<Field> nestedFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true);
        id.setPrimaryKeyPosition(1);
        return List.of(
                id,
                TaskFixture.field("nullable_col", "STRING", "{\"type\":10}", false),
                TaskFixture.field("user", "MAP", "{\"type\":6}", false)
        );
    }

    private static Schema buildTmSchema(String name, List<Field> fields) {
        Schema s = new Schema();
        s.setName(name);
        s.setOriginalName(name);
        s.setFields(new ArrayList<>(fields));
        return s;
    }

    private static Field tmField(String name, String dataType, String tapTypeJson) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setDataTypeTemp(dataType);
        f.setTapType(tapTypeJson);
        return f;
    }
}
