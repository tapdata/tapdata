package com.tapdata.tm.dag;

import com.tapdata.tm.commons.dag.ArrayModel;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataService;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnwindModel;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.AddDateFieldProcessorNode;
import com.tapdata.tm.commons.dag.process.AggregationProcessorNode;
import com.tapdata.tm.commons.dag.process.CacheLookupProcessorNode;
import com.tapdata.tm.commons.dag.process.DateProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldCalcProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldModTypeFilterNode;
import com.tapdata.tm.commons.dag.process.FieldModTypeProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.dag.process.TemporalConversionType;
import com.tapdata.tm.commons.dag.process.UnionProcessorNode;
import com.tapdata.tm.commons.dag.process.UnwindProcessNode;
import com.tapdata.tm.commons.dag.vo.FieldInfo;
import com.tapdata.tm.commons.exception.DDLException;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.Aggregation;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.util.CapitalizedEnum;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.partition.TapPartitionField;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapDate;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.testsupport.annotation.TmL1Lite;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * TM-02.3（tapdata/tapdata-baseit#9，PR 必跑，L1-lite 15 条原子用例：TM-02.3-01 ~ TM-02.3-15）：
 * 覆盖字段增删/改名/改型/类型过滤/计算/DDL 冲突、日期/行过滤/缓存查表透传与 @EqField 等价校验、
 * Join/Union/MergeTable/Unwind/Aggregation 结构化推演引擎核心契约。
 */
@TmL1Lite
@Timeout(30)
@DisplayName("TM-02.3 字段级与结构级加工节点 Schema 推演引擎（L1-lite）")
class ProcessorFieldAndStructuralSchemaIT {

    // ==================== TM-02.3-01 ====================

    @Test
    @DisplayName("TM-02.3-01 FieldAddDelProcessorNode 批量删回滚、增列属性、列序重排与级联清索引")
    void tm02_3_01_fieldAddDelDeleteAllRollbackCreateReorderAndDropIndices() {
        Map<String, Object> nodeConfig = Map.of(
                "id", "add-del-1",
                "type", "field_add_del_processor",
                "name", "AddDel",
                "deleteAllFields", true,
                "operations", List.of(
                        Map.of("id", "op-rollback", "field", "id", "op", "REMOVE", "operand", "false"),
                        Map.of("id", "op-create", "field", "audit_tag", "op", "CREATE"),
                        Map.of("field", "skip_null_id", "op", "CREATE")
                ),
                "fieldsAfter", List.of(
                        Map.of("field_name", "audit_tag", "columnPosition", 1),
                        Map.of("field_name", "id", "columnPosition", 2),
                        Map.of("field_name", "drop_me", "columnPosition", 3)
                ));
        DAG dag = buildDagFromJson(List.of(nodeConfig), List.of());
        FieldAddDelProcessorNode node = assertInstanceOf(FieldAddDelProcessorNode.class, dag.getNode("add-del-1"));

        Schema input = schema("orders",
                field("id", "INT", 1, true),
                field("drop_me", "VARCHAR(32)", 2, false));
        input.setIndices(new ArrayList<>(List.of(
                index("idx_keep", false, "id"),
                index("idx_dropped_col", false, "id", "drop_me"))));

        Schema out = node.mergeSchema(List.of(input), null, new DAG.Options());
        Map<String, Field> byName = fieldMap(out);

        assertAll("FieldAddDel 批量删回滚、新增列强制 String/job_analyze/TapString、重排与清索引",
                () -> assertFalse(byName.get("id").isDeleted(), "REMOVE(operand=false) 回滚列必须保留"),
                () -> assertTrue(byName.get("drop_me").isDeleted(), "非回滚列在 deleteAllFields=true 下必须置 deleted=true"),
                () -> assertNull(byName.get("skip_null_id"), "operation.id==null 必须安全跳过"),
                () -> assertNotNull(byName.get("audit_tag")),
                () -> assertEquals("String", byName.get("audit_tag").getDataType()),
                () -> assertEquals("String", byName.get("audit_tag").getJavaType()),
                () -> assertEquals("job_analyze", byName.get("audit_tag").getSource()),
                () -> assertInstanceOf(TapString.class, parseTapType(byName.get("audit_tag"))),
                () -> assertEquals(List.of("audit_tag", "id", "drop_me"),
                        out.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()),
                        "fieldsAfter 必须按 columnPosition 升序重排"),
                () -> assertEquals(1, out.getIndices().size(), "含已删列 drop_me 的索引必须被自动移除"),
                () -> assertEquals("idx_keep", out.getIndices().get(0).getIndexName())
        );
    }

    // ==================== TM-02.3-02 ====================

    @Test
    @DisplayName("TM-02.3-02 FieldRenameProcessorNode 显式改名优先于 UPPER/LOWER/SNAKE/CAMEL 转换并同步索引与分区列")
    void tm02_3_02_fieldRenameExplicitPriorityCaseTransformAndSyncIndicesPartition() {
        Map<String, List<String>> transformCases = Map.of(
                CapitalizedEnum.UPPER.getValue(), List.of("explicitAlias", "ORDER_AMOUNT", "USER_ID"),
                CapitalizedEnum.LOWER.getValue(), List.of("explicitAlias", "order_amount", "user_id"),
                CapitalizedEnum.SNAKE.getValue(), List.of("explicitAlias", "order_amount", "user_id"),
                CapitalizedEnum.CAMEL.getValue(), List.of("explicitAlias", "orderAmount", "userId")
        );

        for (Map.Entry<String, List<String>> entry : transformCases.entrySet()) {
            String strategy = entry.getKey();
            List<String> expectedNames = entry.getValue();

            FieldRenameProcessorNode node = new FieldRenameProcessorNode();
            node.setId("rename-" + strategy);
            node.setFieldsNameTransform(strategy);
            FieldProcessorNode.Operation renameOp = new FieldProcessorNode.Operation();
            renameOp.setId("op-1");
            renameOp.setOp("RENAME");
            renameOp.setField("keepExact");
            renameOp.setOperand("explicitAlias");
            node.setOperations(List.of(renameOp));

            String rawSecond = CapitalizedEnum.SNAKE.getValue().equals(strategy) ? "orderAmount" : "order_amount";
            String rawThird = CapitalizedEnum.SNAKE.getValue().equals(strategy) ? "userId" : "user_id";
            Schema input = schema("orders",
                    field("keepExact", "VARCHAR(32)", 1, false),
                    field(rawSecond, "DECIMAL(10,2)", 2, false),
                    field(rawThird, "BIGINT", 3, true));
            input.setIndices(new ArrayList<>(List.of(index("idx_mixed", false, "keepExact", rawSecond))));

            TapPartition partition = new TapPartition();
            TapPartitionField pf = new TapPartitionField();
            pf.setName("keepExact");
            partition.setPartitionFields(new ArrayList<>(List.of(pf)));
            input.setPartitionInfo(partition);

            Schema out = node.mergeSchema(List.of(input), null, new DAG.Options());
            List<String> actualNames = out.getFields().stream().map(Field::getFieldName).collect(Collectors.toList());
            List<String> indexCols = out.getIndices().get(0).getColumns().stream()
                    .map(TableIndexColumn::getColumnName).collect(Collectors.toList());

            assertAll("策略 " + strategy + " 显式改名豁免与索引/分区列同步",
                    () -> assertEquals(expectedNames, actualNames, "策略=" + strategy),
                    () -> assertEquals(List.of("explicitAlias", expectedNames.get(1)), indexCols,
                            "索引列必须同步更新且不残留旧名"),
                    () -> assertEquals("explicitAlias", out.getPartitionInfo().getPartitionFields().get(0).getName(),
                            "分区列必须经 PartitionTableFieldRenameOperator 同步改名")
            );
        }
    }

    // ==================== TM-02.3-03 ====================

    @Test
    @DisplayName("TM-02.3-03 FieldModTypeProcessorNode 常规改型、DateOnly/TimeOnly 时区源类型保留与 null id 跳过")
    void tm02_3_03_fieldModTypeStandardConvertAndDateOnlyTimeOnlyPreservation() {
        assertAll("TemporalConversionType#fromKey 边界校验",
                () -> assertEquals(TemporalConversionType.DATE_ONLY, TemporalConversionType.fromKey("DateOnly")),
                () -> assertEquals(TemporalConversionType.TIME_ONLY, TemporalConversionType.fromKey("TimeOnly")),
                () -> assertNull(TemporalConversionType.fromKey("Date")),
                () -> assertNull(TemporalConversionType.fromKey(null))
        );

        FieldModTypeProcessorNode node = new FieldModTypeProcessorNode();
        node.setId("mod-type-1");
        node.setOperations(List.of(
                op("op-str", "CONVERT", "code", "String"),
                op("op-date", "CONVERT", "birth_day", "DateOnly"),
                op("op-time-keep", "CONVERT", "open_time_tz", "TimeOnly"),
                op("op-time-new", "CONVERT", "raw_time_str", "TimeOnly"),
                op(null, "CONVERT", "untouched", "Integer")
        ));

        Field code = field("code", "INT", 1, false);
        code.setDataTypeTemp("INT_TEMP");
        Field birthDay = field("birth_day", "VARCHAR(32)", 2, false);
        birthDay.setDataTypeTemp("TEMP_D");

        Field openTimeTz = field("open_time_tz", "TIME WITH TIME ZONE", 3, false);
        TapTime upstreamTzTime = new TapTime().withTimeZone(true).bytes(8L);
        String upstreamTzJson = JsonUtil.toJsonUseJackson(upstreamTzTime);
        openTimeTz.setTapType(upstreamTzJson);
        openTimeTz.setDataTypeTemp("TIME_TZ_TEMP");

        Field rawTimeStr = field("raw_time_str", "VARCHAR(16)", 4, false);
        rawTimeStr.setTapType(JsonUtil.toJsonUseJackson(new TapString().bytes(16L)));
        Field untouched = field("untouched", "VARCHAR(16)", 5, false);
        untouched.setDataTypeTemp("KEEP_TEMP");

        Schema out = node.mergeSchema(List.of(schema("t", code, birthDay, openTimeTz, rawTimeStr, untouched)),
                null, new DAG.Options());
        Map<String, Field> map = fieldMap(out);

        assertAll("FieldModType 常规改型、DateOnly、TimeOnly 源保留与 null id 跳过",
                () -> assertInstanceOf(TapString.class, parseTapType(map.get("code"))),
                () -> assertNull(map.get("code").getDataTypeTemp(), "CONVERT 后必须清空 dataTypeTemp"),
                () -> assertInstanceOf(TapDate.class, parseTapType(map.get("birth_day"))),
                () -> assertNull(map.get("birth_day").getDataTypeTemp()),
                () -> {
                    TapTime kept = assertInstanceOf(TapTime.class, parseTapType(map.get("open_time_tz")));
                    assertEquals(Boolean.TRUE, kept.getWithTimeZone(), "上游已为 TapTime 时必须原样保留 withTimeZone");
                    assertEquals(8L, kept.getBytes(), "上游已为 TapTime 时必须原样保留精度 bytes");
                },
                () -> {
                    TapTime created = assertInstanceOf(TapTime.class, parseTapType(map.get("raw_time_str")));
                    assertEquals(Boolean.FALSE, created.getWithTimeZone(), "上游非 TapTime 必须构造 withTimeZone=false 的新 TapTime");
                },
                () -> assertEquals("KEEP_TEMP", map.get("untouched").getDataTypeTemp(), "operation.id==null 必须安全跳过")
        );
    }

    // ==================== TM-02.3-04 ====================

    @Test
    @DisplayName("TM-02.3-04 FieldModTypeFilterNode 去括号类型匹配软删与 fieldTypeFilterMap 回填")
    void tm02_3_04_fieldModTypeFilterRemoveBracketsSoftDeleteAndFilterMap() {
        FieldModTypeFilterNode node = new FieldModTypeFilterNode();
        node.setId("type-filter-1");
        node.setFilterTypes(List.of("varchar", "decimal"));

        Schema input = schema("products",
                field("id", "bigint(20)", 1, true),
                field("title", "varchar(255)", 2, false),
                field("price", "decimal(10,2)", 3, false));

        Schema out = node.mergeSchema(List.of(input), null, new DAG.Options());
        Map<String, Field> map = fieldMap(out);
        Map<String, FieldInfo> recorded = node.getFieldTypeFilterMap().get("products");

        assertAll("去括号匹配软删与 fieldTypeFilterMap 回填",
                () -> assertFalse(map.get("id").isDeleted(), "未命中类型 bigint(20) 必须维持 deleted=false"),
                () -> assertTrue(map.get("title").isDeleted(), "varchar(255) 去括号匹配 varchar 必须置 deleted=true"),
                () -> assertTrue(map.get("price").isDeleted(), "decimal(10,2) 去括号匹配 decimal 必须置 deleted=true"),
                () -> assertNotNull(recorded, "fieldTypeFilterMap 必须以表名为 key 回填"),
                () -> assertEquals(2, recorded.size()),
                () -> assertEquals(Boolean.FALSE, recorded.get("title").getIsShow()),
                () -> assertEquals("varchar(255)", recorded.get("title").getType()),
                () -> assertEquals(Boolean.FALSE, recorded.get("price").getIsShow()),
                () -> assertEquals("decimal(10,2)", recorded.get("price").getType()),
                () -> assertNull(recorded.get("id"))
        );
    }

    // ==================== TM-02.3-05 ====================

    @Test
    @DisplayName("TM-02.3-05 FieldCalcProcessorNode 与 FieldProcessorNode 通用四操作链式推演并跳过 null id")
    void tm02_3_05_fieldCalcAndFieldProcessorFourOperationsChainAndNullIdSkip() {
        FieldCalcProcessorNode node = new FieldCalcProcessorNode();
        node.setId("calc-1");

        FieldProcessorNode.Operation createOp = op("op-create", "CREATE", "total_price", null);
        createOp.setType("DECIMAL(12,2)");
        FieldProcessorNode.Operation removeOp = op("op-remove", "REMOVE", "obsolete_col", null);
        FieldProcessorNode.Operation renameOp = op("op-rename", "RENAME", "raw_name", "display_name");
        FieldProcessorNode.Operation convertOp = op("op-convert", "CONVERT", "amount", null);
        convertOp.setType("BIGINT");
        FieldProcessorNode.Operation nullIdOp = op(null, "REMOVE", "id", null);
        node.setOperations(List.of(createOp, removeOp, renameOp, convertOp, nullIdOp));

        Schema input = schema("orders",
                field("id", "INT", 1, true),
                field("obsolete_col", "VARCHAR(16)", 2, false),
                field("raw_name", "VARCHAR(64)", 3, false),
                field("amount", "INT", 4, false));
        Schema baseSchema = new Schema();
        baseSchema.setName("orders");
        baseSchema.setOriginalName("orders");

        Schema out = node.mergeSchema(List.of(input), baseSchema, new DAG.Options());
        Map<String, Field> map = fieldMap(out);

        assertAll("FieldCalcProcessorNode 复用四操作链式推演",
                () -> assertNotNull(map.get("id"), "id==null 的 REMOVE 操作必须被跳过"),
                () -> assertNotNull(map.get("total_price"), "CREATE 必须追加新列"),
                () -> assertEquals("DECIMAL(12,2)", map.get("total_price").getDataType()),
                () -> assertNull(map.get("obsolete_col"), "REMOVE 必须从字段列表物理移除"),
                () -> assertNull(map.get("raw_name")),
                () -> assertNotNull(map.get("display_name")),
                () -> assertEquals("display_name", map.get("display_name").getOriginalFieldName(),
                        "RENAME 必须同步更新 fieldName 与 originalFieldName"),
                () -> assertEquals("BIGINT", map.get("amount").getDataType(), "CONVERT 必须覆写 dataType")
        );
    }

    // ==================== TM-02.3-06 ====================

    @Test
    @DisplayName("TM-02.3-06 FieldProcessorNode 字段级 DDL 冲突拒收、改名事件自动跟随与表名隔离")
    void tm02_3_06_fieldProcessorDdlConflictRejectionAndRenameFollow() throws Exception {
        // 1. FieldAddDelProcessorNode: CREATE 与 TapNewFieldEvent 冲突 / REMOVE 与 TapDropFieldEvent 冲突 / TapAlterFieldNameEvent 跟随 / 异表忽略
        FieldAddDelProcessorNode addDel = new FieldAddDelProcessorNode();
        FieldProcessorNode.Operation createOp = op("c1", "CREATE", "calc_col", null);
        createOp.setTableName("orders");
        FieldProcessorNode.Operation removeOp = op("r1", "REMOVE", "old_col", "true");
        removeOp.setTableName("orders");
        addDel.setOperations(List.of(createOp, removeOp));

        TapNewFieldEvent dupCreateDdl = new TapNewFieldEvent().field(new TapField("calc_col", "VARCHAR(32)"));
        dupCreateDdl.setTableId("orders");
        DDLException exCreate = assertThrows(DDLException.class, () -> addDel.fieldDdlEvent(dupCreateDdl));
        assertEquals("ddl add field name repeat", exCreate.getMessage());

        TapDropFieldEvent conflictDropRemove = new TapDropFieldEvent().fieldName("old_col");
        conflictDropRemove.setTableId("orders");
        DDLException exDropRemove = assertThrows(DDLException.class, () -> addDel.fieldDdlEvent(conflictDropRemove));
        assertEquals("ddl drop field with drop op field", exDropRemove.getMessage());

        // 表名不匹配直接忽略
        TapDropFieldEvent otherTableDrop = new TapDropFieldEvent().fieldName("old_col");
        otherTableDrop.setTableId("other_table");
        assertDoesNotThrow(() -> addDel.fieldDdlEvent(otherTableDrop));

        // 改名事件自动将 REMOVE.field 从 old_col 更新为 renamed_col
        TapAlterFieldNameEvent alterRemoveName = new TapAlterFieldNameEvent();
        alterRemoveName.setTableId("orders");
        alterRemoveName.setNameChange(new ValueChange<>("old_col", "renamed_col"));
        addDel.fieldDdlEvent(alterRemoveName);
        assertEquals("renamed_col", removeOp.getField(), "TapAlterFieldNameEvent 必须自动跟进 REMOVE.field");

        // 2. FieldRenameProcessorNode: RENAME.operand 与 TapNewFieldEvent 冲突 / RENAME.field 与 TapDropFieldEvent 冲突 / 改名事件跟随
        FieldRenameProcessorNode renameNode = new FieldRenameProcessorNode();
        FieldProcessorNode.Operation renameOp = op("rn1", "RENAME", "src_col", "tgt_alias");
        renameOp.setTableName("orders");
        renameNode.setOperations(List.of(renameOp));

        TapNewFieldEvent conflictRenameNew = new TapNewFieldEvent().field(new TapField("tgt_alias", "VARCHAR(32)"));
        conflictRenameNew.setTableId("orders");
        DDLException exRenameNew = assertThrows(DDLException.class, () -> renameNode.fieldDdlEvent(conflictRenameNew));
        assertEquals("ddl add field name repeat", exRenameNew.getMessage());

        TapDropFieldEvent conflictRenameDrop = new TapDropFieldEvent().fieldName("src_col");
        conflictRenameDrop.setTableId("orders");
        DDLException exRenameDrop = assertThrows(DDLException.class, () -> renameNode.fieldDdlEvent(conflictRenameDrop));
        assertEquals("ddl drop field with drop op field", exRenameDrop.getMessage());

        TapAlterFieldNameEvent alterRenameField = new TapAlterFieldNameEvent();
        alterRenameField.setTableId("orders");
        alterRenameField.setNameChange(new ValueChange<>("src_col", "src_col_v2"));
        renameNode.fieldDdlEvent(alterRenameField);
        assertEquals("src_col_v2", renameOp.getField(), "TapAlterFieldNameEvent 必须自动跟进 RENAME.field");
    }

    // ==================== TM-02.3-07 ====================

    @Test
    @DisplayName("TM-02.3-07 AddDateFieldProcessorNode 新增日期列幂等去重与空名保护")
    void tm02_3_07_addDateFieldIdempotentDedupAndBlankNameGuard() {
        // 1. 新列名 -> 追加 Date/job_analyze 与 calTapType("Date")
        AddDateFieldProcessorNode node = new AddDateFieldProcessorNode();
        node.setId("add-date-1");
        node.setDateFieldName("etl_load_time");

        Schema input1 = schema("orders", field("id", "INT", 1, true));
        Schema out1 = node.mergeSchema(List.of(input1), null, new DAG.Options());
        assertEquals(2, out1.getFields().size());
        Field added = fieldMap(out1).get("etl_load_time");
        assertAll("新增日期列属性校验",
                () -> assertNotNull(added),
                () -> assertEquals("Date", added.getDataType()),
                () -> assertEquals("job_analyze", added.getSource()),
                () -> assertEquals(FieldModTypeProcessorNode.calTapType("Date"), added.getTapType())
        );

        // 2. 输入已存在同名列 -> 幂等不重复追加
        Schema inputDup = schema("orders",
                field("id", "INT", 1, true),
                field("etl_load_time", "DATETIME", 2, false));
        Schema outDup = node.mergeSchema(List.of(inputDup), null, new DAG.Options());
        assertEquals(2, outDup.getFields().size(), "输入已存在同名列时绝不重复追加");

        // 3. dateFieldName 为空白或 null -> 不追加
        for (String blank : Arrays.asList(null, "", "   ")) {
            AddDateFieldProcessorNode blankNode = new AddDateFieldProcessorNode();
            blankNode.setId("add-date-blank");
            blankNode.setDateFieldName(blank);
            Schema outBlank = blankNode.mergeSchema(List.of(schema("orders", field("id", "INT", 1, true))),
                    null, new DAG.Options());
            assertEquals(1, outBlank.getFields().size(), "空白 dateFieldName 不得追加字段");
        }
    }

    // ==================== TM-02.3-08 ====================

    @Test
    @DisplayName("TM-02.3-08 Date/RowFilter/CacheLookup 模型无损透传与 @EqField 等价校验（锁定 DateProcessorNode 缺陷）")
    void tm02_3_08_dateRowFilterCacheLookupPassThroughAndEqFieldEquals() {
        // 1. 三类节点无损透传字段、主键与索引
        DateProcessorNode dateNode = new DateProcessorNode();
        dateNode.setId("date-1");
        RowFilterProcessorNode filterNode = new RowFilterProcessorNode();
        filterNode.setId("filter-1");
        CacheLookupProcessorNode cacheNode = new CacheLookupProcessorNode();
        cacheNode.setId("cache-1");

        for (Node<Schema> processor : List.of(dateNode, filterNode, cacheNode)) {
            Schema in = schema("orders",
                    field("id", "BIGINT", 1, true),
                    field("created_at", "DATETIME", 2, false));
            in.setIndices(new ArrayList<>(List.of(index("idx_created", false, "created_at"))));

            Schema out = processor.mergeSchema(List.of(in), null, new DAG.Options());
            assertAll(processor.getClass().getSimpleName() + " 无损透传",
                    () -> assertEquals(List.of("id", "created_at"),
                            out.getFields().stream().map(Field::getFieldName).collect(Collectors.toList())),
                    () -> assertTrue(Boolean.TRUE.equals(fieldMap(out).get("id").getPrimaryKey())),
                    () -> assertEquals(1, out.getIndices().size()),
                    () -> assertEquals("idx_created", out.getIndices().get(0).getIndexName())
            );
        }

        // 2. RowFilterProcessorNode @EqField 校验
        RowFilterProcessorNode rf1 = new RowFilterProcessorNode();
        rf1.setId("rf");
        rf1.setAction("retain");
        rf1.setExpression("record.status == 1");
        RowFilterProcessorNode rfSame = new RowFilterProcessorNode();
        rfSame.setId("rf");
        rfSame.setAction("retain");
        rfSame.setExpression("record.status == 1");
        RowFilterProcessorNode rfDiff = new RowFilterProcessorNode();
        rfDiff.setId("rf");
        rfDiff.setAction("discard");
        rfDiff.setExpression("record.status == 1");
        assertEquals(rf1, rfSame);
        assertNotEquals(rf1, rfDiff, "修改 RowFilterProcessorNode @EqField(action) 时 equals 必须返回 false");

        // 3. CacheLookupProcessorNode @EqField 校验
        CacheLookupProcessorNode.JoinSettings js1 = new CacheLookupProcessorNode.JoinSettings();
        js1.setCacheKey("k1");
        js1.setSourceKey("s1");
        CacheLookupProcessorNode cl1 = new CacheLookupProcessorNode();
        cl1.setId("cl");
        cl1.setCacheId("c-1");
        cl1.setJoinKey("id");
        cl1.setJoinSettings(List.of(js1));
        cl1.setScript("return r;");
        CacheLookupProcessorNode clSame = new CacheLookupProcessorNode();
        clSame.setId("cl");
        clSame.setCacheId("c-1");
        clSame.setJoinKey("id");
        clSame.setJoinSettings(List.of(js1));
        clSame.setScript("return r;");
        CacheLookupProcessorNode clDiff = new CacheLookupProcessorNode();
        clDiff.setId("cl");
        clDiff.setCacheId("c-2");
        clDiff.setJoinKey("id");
        clDiff.setJoinSettings(List.of(js1));
        clDiff.setScript("return r;");
        assertEquals(cl1, clSame);
        assertNotEquals(cl1, clDiff, "修改 CacheLookupProcessorNode @EqField(cacheId) 时 equals 必须返回 false");

        // 4. DateProcessorNode @EqField 校验：覆写 equals 覆盖子类及父类 @EqField
        DateProcessorNode d1 = new DateProcessorNode();
        d1.setId("dp");
        d1.setDataTypes(List.of("DATETIME"));
        d1.setAdd(true);
        d1.setHours(8);
        DateProcessorNode dSame = new DateProcessorNode();
        dSame.setId("dp");
        dSame.setDataTypes(List.of("DATETIME"));
        dSame.setAdd(true);
        dSame.setHours(8);
        DateProcessorNode d2 = new DateProcessorNode();
        d2.setId("dp");
        d2.setDataTypes(List.of("TIMESTAMP"));
        d2.setAdd(false);
        d2.setHours(-4);
        DateProcessorNode dDiffId = new DateProcessorNode();
        dDiffId.setId("dp-other");
        dDiffId.setDataTypes(List.of("DATETIME"));
        dDiffId.setAdd(true);
        dDiffId.setHours(8);

        assertEquals(d1, dSame, "DateProcessorNode 所有 @EqField 相同且 id 一致时 equals 必须返回 true");
        assertFalse(d1.equals(d2),
                "修改 DateProcessorNode @EqField 后 equals 必须返回 false");
        assertFalse(d1.equals(dDiffId),
                "修改 DateProcessorNode 父类 Element.id(@EqField) 后 equals 必须返回 false");
    }

    // ==================== TM-02.3-09 ====================

    @Test
    @DisplayName("TM-02.3-09 JoinProcessorNode 非内嵌模式剥离主键、右表置可空、联合唯一索引合成与缺前驱回退")
    void tm02_3_09_joinNonEmbeddedStripPkNullableRightAndCompositeUniqueIndex() {
        // 1. 常规非内嵌 LEFT JOIN：左表有主键 id + 已删列 deleted_col；右表无主键但有唯一索引 (id, tenant_id)
        TableNode left = tableNode("left-n", "orders");
        Field leftDeleted = field("deleted_col", "VARCHAR(16)", 3, false);
        leftDeleted.setDeleted(true);
        Schema leftSchema = schema("orders",
                field("id", "BIGINT", 1, true),
                field("order_no", "VARCHAR(32)", 2, false),
                leftDeleted);
        left.setOutputSchema(leftSchema);

        TableNode right = tableNode("right-n", "customers");
        Field rightId = field("id", "BIGINT", 1, false);
        rightId.setIsNullable(false);
        Field rightTenant = field("tenant_id", "VARCHAR(32)", 2, false);
        rightTenant.setIsNullable(false);
        Schema rightSchema = schema("customers", rightId, rightTenant);
        rightSchema.setIndices(new ArrayList<>(List.of(index("uk_cust", true, "id", "tenant_id"))));
        right.setOutputSchema(rightSchema);

        JoinProcessorNode join = new JoinProcessorNode();
        join.setId("join-1");
        join.setJoinType(JoinProcessorNode.JOIN_TYPE_LEFT);
        join.setEmbeddedMode(false);
        join.setLeftNodeId("left-n");
        join.setRightNodeId("right-n");

        buildDag(List.of(left, right, join), List.of(new Edge("left-n", "join-1"), new Edge("right-n", "join-1")));
        Schema merged = join.mergeSchema(List.of(leftSchema, rightSchema), null, new DAG.Options());

        assertAll("Join 非内嵌模式剥离主键、剔除 deleted、右表可空、合成联合唯一索引且去重同名列",
                () -> assertTrue(merged.getFields().stream().noneMatch(f -> "deleted_col".equals(f.getFieldName())),
                        "deleted=true 字段必须剔除"),
                () -> assertTrue(merged.getFields().stream().noneMatch(f -> Boolean.TRUE.equals(f.getPrimaryKey())),
                        "左右表 primaryKey 必须全部剥离"),
                () -> assertTrue(merged.getFields().stream()
                                .filter(f -> "tenant_id".equals(f.getFieldName()))
                                .allMatch(f -> Boolean.TRUE.equals(f.getIsNullable())),
                        "右表字段必须全部置 isNullable=true"),
                () -> assertEquals(1, merged.getIndices().size(), "应合成为单一联合唯一索引"),
                () -> {
                    TableIndex composite = merged.getIndices().get(0);
                    assertTrue(composite.isUnique());
                    assertEquals("unique_index_id_uk_cust", composite.getIndexName());
                    assertEquals(List.of("id", "tenant_id"),
                            composite.getColumns().stream().map(TableIndexColumn::getColumnName).collect(Collectors.toList()),
                            "联合唯一索引列名应去重同名 id");
                }
        );

        // 2. 缺 leftNodeId/rightNodeId 或前驱缺失时安全回退 super.mergeSchema
        JoinProcessorNode missingIdsJoin = new JoinProcessorNode();
        missingIdsJoin.setId("join-fallback");
        Schema fallbackIn = schema("orders", field("id", "INT", 1, true));
        Schema fallbackOut = missingIdsJoin.mergeSchema(List.of(fallbackIn), null, new DAG.Options());
        assertEquals(List.of("id"), fallbackOut.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()));
    }

    // ==================== TM-02.3-10 ====================

    @Test
    @DisplayName("TM-02.3-10 JoinProcessorNode RIGHT JOIN 基表翻转与内嵌模式 Array/Map/空路径嵌套")
    void tm02_3_10_joinRightJoinFlipAndEmbeddedArrayMapNesting() {
        // 1. RIGHT JOIN + embeddedMode=true + format=object + 自定义 path="order_info"
        TableNode left = tableNode("l-r", "orders");
        left.setOutputSchema(schema("orders", field("order_id", "BIGINT", 1, true), field("amount", "INT", 2, false)));
        TableNode right = tableNode("r-r", "customers");
        right.setOutputSchema(schema("customers", field("cust_id", "BIGINT", 1, true), field("name", "VARCHAR(32)", 2, false)));

        JoinProcessorNode rightEmbedObj = new JoinProcessorNode();
        rightEmbedObj.setId("join-right-obj");
        rightEmbedObj.setJoinType(JoinProcessorNode.JOIN_TYPE_RIGHT);
        rightEmbedObj.setEmbeddedMode(true);
        JoinProcessorNode.EmbeddedSetting objSetting = new JoinProcessorNode.EmbeddedSetting();
        objSetting.setPath("order_info");
        objSetting.setFormat("object");
        rightEmbedObj.setEmbeddedSetting(objSetting);
        rightEmbedObj.setLeftNodeId("l-r");
        rightEmbedObj.setRightNodeId("r-r");

        buildDag(List.of(left, right, rightEmbedObj),
                List.of(new Edge("l-r", "join-right-obj"), new Edge("r-r", "join-right-obj")));
        Schema outObj = rightEmbedObj.mergeSchema(List.of(), null, new DAG.Options());

        assertAll("RIGHT JOIN 基表翻转为右表 customers 且内嵌 Map 路径为 order_info.*",
                () -> assertEquals("customers", outObj.getOriginalName(), "RIGHT JOIN 必须以右表为 baseSchema"),
                () -> assertEquals(List.of("order_id"), rightEmbedObj.getLeftPrimaryKeys()),
                () -> assertEquals(List.of("cust_id"), rightEmbedObj.getRightPrimaryKeys()),
                () -> assertEquals("Map", fieldMap(outObj).get("order_info").getDataType()),
                () -> assertEquals("order_info.order_id", fieldMap(outObj).get("order_id").getOriginalFieldName()),
                () -> assertEquals("order_info.amount", fieldMap(outObj).get("amount").getOriginalFieldName())
        );

        // 2. embeddedMode=true 且 embeddedSetting=null 或 path 为空 -> 默认 Array 且路径回落附表 originalName
        TableNode left2 = tableNode("l-a", "orders");
        left2.setOutputSchema(schema("orders", field("order_id", "BIGINT", 1, true)));
        TableNode right2 = tableNode("r-a", "order_items");
        right2.setOutputSchema(schema("order_items", field("item_id", "BIGINT", 1, true)));

        JoinProcessorNode embedArray = new JoinProcessorNode();
        embedArray.setId("join-arr");
        embedArray.setJoinType(JoinProcessorNode.JOIN_TYPE_LEFT);
        embedArray.setEmbeddedMode(true);
        embedArray.setEmbeddedSetting(null);
        embedArray.setLeftNodeId("l-a");
        embedArray.setRightNodeId("r-a");

        buildDag(List.of(left2, right2, embedArray),
                List.of(new Edge("l-a", "join-arr"), new Edge("r-a", "join-arr")));
        Schema outArr = embedArray.mergeSchema(List.of(), null, new DAG.Options());
        assertAll("embeddedSetting=null 生成 Array 且 path 回落附表名 order_items",
                () -> assertEquals("Array", fieldMap(outArr).get("order_items").getDataType()),
                () -> assertEquals("order_items.item_id", fieldMap(outArr).get("item_id").getOriginalFieldName())
        );
    }

    // ==================== TM-02.3-11 ====================

    @Test
    @DisplayName("TM-02.3-11 UnionProcessorNode 2 参宽化合并与 3 参未覆写回退父类缺陷锁定")
    void tm02_3_11_unionTwoArgWideningAndThreeArgMissingOverrideDefect() {
        UnionProcessorNode unionNode = new UnionProcessorNode();
        unionNode.setId("union-1");

        // 1. 直接调用 2 参 mergeSchema：异构宽化、同构取大、忽略大小写、可空/主键不一致与剔除唯一索引
        Schema s1 = buildUnionSchema1();
        Schema s2 = buildUnionSchema2();

        Schema twoArgMerged = unionNode.mergeSchema(List.of(s1, s2), null);
        Map<String, Field> map = fieldMap(twoArgMerged);

        assertAll("UnionProcessorNode 2 参宽化合并完整契约",
                () -> {
                    // mixed_col: TapNumber vs TapString -> 宽化为 TapString(Long.MAX_VALUE)
                    TapString widened = assertInstanceOf(TapString.class, parseTapType(map.get("mixed_col")));
                    assertEquals(Long.MAX_VALUE, widened.getBytes());
                },
                () -> {
                    // note: TapString(50) vs TapString(200) -> 取较大 bytes=200
                    TapString larger = assertInstanceOf(TapString.class, parseTapType(map.get("note")));
                    assertEquals(200L, larger.getBytes());
                },
                () -> {
                    // id: 表1 pk=true/notNull，表2 pk=false/nullable -> 清主键且置 isNullable=true
                    assertFalse(Boolean.TRUE.equals(map.get("id").getPrimaryKey()));
                    assertNull(map.get("id").getPrimaryKeyPosition());
                    assertTrue(Boolean.TRUE.equals(map.get("id").getIsNullable()));
                },
                () -> {
                    // only_in_s1 与 only_in_s2 缺失另一侧均置 isNullable=true
                    assertTrue(Boolean.TRUE.equals(map.get("only_in_s1").getIsNullable()));
                    assertTrue(Boolean.TRUE.equals(map.get("only_in_s2").getIsNullable()));
                },
                () -> {
                    // 剔除所有唯一索引，合并保留非唯一索引
                    List<String> idxNames = twoArgMerged.getIndices().stream()
                            .map(TableIndex::getIndexName).collect(Collectors.toList());
                    assertTrue(twoArgMerged.getIndices().stream().noneMatch(TableIndex::isUnique),
                            "唯一索引必须全部剔除");
                    assertEquals(List.of("idx_normal_1", "idx_normal_2"), idxNames);
                }
        );

        // 2. 对照验证 3 参 mergeSchema(inputs, schema, options) 与 2 参一致，执行 Union 异构宽化并剔除唯一索引
        Schema threeArgMerged = unionNode.mergeSchema(List.of(buildUnionSchema1(), buildUnionSchema2()), null, new DAG.Options());
        Map<String, Field> threeArgMap = fieldMap(threeArgMerged);

        assertAll("3 参 mergeSchema 必须执行 Union 异构宽化并剔除唯一索引",
                () -> assertInstanceOf(TapString.class, parseTapType(threeArgMap.get("mixed_col"))),
                () -> assertTrue(threeArgMerged.getIndices().stream().noneMatch(TableIndex::isUnique)));

        // 3. 一侧缺 tapType 时安全降级不抛 NPE 并保留有效类型与合并可空性/主键
        Schema missingLeft = buildUnionSchema1();
        missingLeft.getFields().stream().filter(f -> "note".equals(f.getFieldName())).findFirst().orElseThrow().setTapType(null);
        Schema mergedWithMissingTapType = unionNode.mergeSchema(List.of(missingLeft, buildUnionSchema2()), null, new DAG.Options());
        Map<String, Field> missingMap = fieldMap(mergedWithMissingTapType);
        TapString preserved = assertInstanceOf(TapString.class, parseTapType(missingMap.get("note")));
        assertEquals(200L, preserved.getBytes());
    }

    // ==================== TM-02.3-12 ====================

    @Test
    @DisplayName("TM-02.3-12 MergeTableNode 递归主从合并、Array/Map 父列生成、非首主表主键剥离与 nodeId 回落")
    void tm02_3_12_mergeTableRecursiveMergeArrayMapAndFirstPrimaryTableOnly() {
        // 构造主表 orders + 扁平合并从表 order_ext（无 targetPath，主键须剥离）+ 递归子表 items(updateIntoArray->Array) + 孙表 meta(updateOrInsert->Map)
        Schema mainSchema = schema("orders", field("id", "BIGINT", 1, true), field("code", "VARCHAR(32)", 2, false));
        mainSchema.setQualifiedName("qn-orders");
        mainSchema.setNodeId("n-orders");

        Schema flatSubSchema = schema("order_ext", field("ext_id", "BIGINT", 1, true), field("remark", "VARCHAR(64)", 2, false));
        flatSubSchema.setQualifiedName("qn-ext");
        flatSubSchema.setNodeId("n-ext");

        Schema arrayChildSchema = schema("order_items", field("item_id", "BIGINT", 1, true), field("qty", "INT", 2, false));
        arrayChildSchema.setQualifiedName("qn-items");
        arrayChildSchema.setNodeId("n-items");

        Schema mapGrandChildSchema = schema("item_meta", field("meta_id", "BIGINT", 1, true), field("tag", "VARCHAR(16)", 2, false));
        mapGrandChildSchema.setQualifiedName("qn-meta");
        mapGrandChildSchema.setNodeId("n-meta");

        MergeTableProperties grandChildProp = new MergeTableProperties();
        grandChildProp.setId("n-meta");
        grandChildProp.setTargetPath("items.meta");
        grandChildProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);

        MergeTableProperties childProp = new MergeTableProperties();
        childProp.setId("n-items");
        childProp.setTargetPath("items");
        childProp.setMergeType(MergeTableProperties.MergeType.updateIntoArray);
        childProp.setChildren(List.of(grandChildProp));

        MergeTableProperties mainProp = new MergeTableProperties();
        mainProp.setId("n-orders");
        mainProp.setMergeType(MergeTableProperties.MergeType.updateOrInsert);
        mainProp.setChildren(List.of(childProp));

        MergeTableProperties flatProp = new MergeTableProperties();
        flatProp.setId("n-ext");
        flatProp.setMergeType(MergeTableProperties.MergeType.updateWrite);

        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-1");
        mergeNode.setMergeProperties(List.of(mainProp, flatProp));
        mergeNode.setService(mock(DAGDataService.class));
        // DAG 中不含这些 TableNode，使 getQualifiedNameByNodeId 返回 null，从而测试按 nodeId 回落查找
        mergeNode.setDag(buildDag(List.of(mergeNode), List.of()));

        Schema out = mergeNode.mergeSchema(
                List.of(mainSchema, flatSubSchema, arrayChildSchema, mapGrandChildSchema),
                null, new DAG.Options());
        Map<String, Field> map = fieldMap(out);

        assertAll("MergeTableNode 递归合并、Array/Map 生成、仅保留首主表主键与 nodeId 回落",
                () -> assertTrue(Boolean.TRUE.equals(map.get("id").getPrimaryKey()), "首主表 orders 主键必须保留"),
                () -> assertFalse(Boolean.TRUE.equals(map.get("ext_id").getPrimaryKey()), "非首主表 order_ext 主键必须剥离"),
                () -> assertEquals(0, map.get("ext_id").getPrimaryKeyPosition()),
                () -> assertNotNull(map.get("items"), "updateIntoArray 子表必须生成 Array 父列"),
                () -> assertEquals("Array", map.get("items").getDataType()),
                () -> assertInstanceOf(TapArray.class, parseTapType(map.get("items"))),
                () -> assertNotNull(map.get("items.item_id")),
                () -> assertFalse(Boolean.TRUE.equals(map.get("items.item_id").getPrimaryKey()), "子表列主键必须清零"),
                () -> assertNotNull(map.get("items.meta"), "非 updateIntoArray 孙表必须生成 Map 父列"),
                () -> assertEquals("Map", map.get("items.meta").getDataType()),
                () -> assertInstanceOf(TapMap.class, parseTapType(map.get("items.meta"))),
                () -> assertNotNull(map.get("items.meta.tag")),
                () -> assertFalse(Boolean.TRUE.equals(map.get("items.meta.meta_id").getPrimaryKey()))
        );
    }

    // ==================== TM-02.3-13 ====================

    @Test
    @DisplayName("TM-02.3-13 MergeTableNode#validate 嵌套目标路径层级深度校验（<=1 点放行，>=2 点拦截）")
    void tm02_3_13_mergeTableValidateTargetPathNestingDepth() {
        MergeTableNode validNode = new MergeTableNode();
        MergeTableProperties rootOk = new MergeTableProperties();
        rootOk.setTargetPath("orders");
        MergeTableProperties childOk = new MergeTableProperties();
        childOk.setTargetPath("orders.items");
        rootOk.setChildren(List.of(childOk));
        validNode.setMergeProperties(List.of(rootOk));
        assertTrue(validNode.validate(), "不含点与 1 个点（a / a.b）必须返回 true");

        // 顶层含 2 个点 -> false
        MergeTableNode topTooDeep = new MergeTableNode();
        MergeTableProperties badTop = new MergeTableProperties();
        badTop.setTargetPath("a.b.c");
        topTooDeep.setMergeProperties(List.of(badTop));
        assertFalse(topTooDeep.validate(), "顶层 targetPath 含 >=2 个点必须返回 false");

        // 深层 children 含 2 个点 -> false
        MergeTableNode nestedTooDeep = new MergeTableNode();
        MergeTableProperties okParent = new MergeTableProperties();
        okParent.setTargetPath("a.b");
        MergeTableProperties badChild = new MergeTableProperties();
        badChild.setTargetPath("x.y.z");
        okParent.setChildren(List.of(badChild));
        nestedTooDeep.setMergeProperties(List.of(okParent));
        assertFalse(nestedTooDeep.validate(), "任意层级 children.targetPath 含 >=2 个点必须返回 false");
    }

    // ==================== TM-02.3-14 ====================

    @Test
    @DisplayName("TM-02.3-14 UnwindProcessNode EMBEDDED/FLATTEN(OBJECT/MIXED/BASIC) 矩阵、数组索引列与 $ 路径剥离")
    void tm02_3_14_unwindEmbeddedFlattenMatrixArrayIndexAndDollarPath() {
        // 1. getPath 剥离前导 $（纯 $ 原样返回）
        UnwindProcessNode pathNode = new UnwindProcessNode();
        pathNode.setPath("$items");
        assertEquals("items", pathNode.getPath());
        pathNode.setPath("$");
        assertEquals("$", pathNode.getPath());

        // 2. EMBEDDED 模式：移除 items 及 items.* 子列，生成 Map 父列 + Long 数组索引列
        UnwindProcessNode embedded = new UnwindProcessNode();
        embedded.setId("uw-emb");
        embedded.setPath("items");
        embedded.setUnwindModel(UnwindModel.EMBEDDED);
        embedded.setIncludeArrayIndex("item_idx");
        Schema outEmb = embedded.mergeSchema(List.of(unwindInputSchema()), null, new DAG.Options());
        Map<String, Field> embMap = fieldMap(outEmb);
        assertAll("EMBEDDED 删子列并生成 Map 父列与 Long 索引列",
                () -> assertNotNull(embMap.get("items")),
                () -> assertEquals("Map", embMap.get("items").getDataType()),
                () -> assertNull(embMap.get("items.sku")),
                () -> assertNotNull(embMap.get("item_idx")),
                () -> assertEquals("Long", embMap.get("item_idx").getDataType())
        );

        // 3. FLATTEN + OBJECT：点号替换为 joiner("-") 且不生成 String 父列
        UnwindProcessNode flatObj = new UnwindProcessNode();
        flatObj.setId("uw-obj");
        flatObj.setPath("items");
        flatObj.setUnwindModel(UnwindModel.FLATTEN);
        flatObj.setArrayModel(ArrayModel.OBJECT);
        flatObj.setJoiner("__");
        Schema outObj = flatObj.mergeSchema(List.of(unwindInputSchema()), null, new DAG.Options());
        Map<String, Field> objMap = fieldMap(outObj);
        assertAll("FLATTEN+OBJECT 展平子列且不生成 String 父列",
                () -> assertNull(objMap.get("items")),
                () -> assertNotNull(objMap.get("items__sku")),
                () -> assertNotNull(objMap.get("items__qty"))
        );

        // 4. FLATTEN + MIXED：展平子列并保留 String 父列
        UnwindProcessNode flatMixed = new UnwindProcessNode();
        flatMixed.setId("uw-mix");
        flatMixed.setPath("items");
        flatMixed.setUnwindModel(UnwindModel.FLATTEN);
        flatMixed.setArrayModel(ArrayModel.MIX);
        flatMixed.setJoiner("_");
        Schema outMixed = flatMixed.mergeSchema(List.of(unwindInputSchema()), null, new DAG.Options());
        Map<String, Field> mixedMap = fieldMap(outMixed);
        assertAll("FLATTEN+MIXED 同时保留展平子列与 String 父列",
                () -> assertEquals("String", mixedMap.get("items").getDataType()),
                () -> assertNotNull(mixedMap.get("items_sku"))
        );

        // 5. FLATTEN + BASIC：不改子列名，仅生成 String 父列
        UnwindProcessNode flatBasic = new UnwindProcessNode();
        flatBasic.setId("uw-basic");
        flatBasic.setPath("items");
        flatBasic.setUnwindModel(UnwindModel.FLATTEN);
        flatBasic.setArrayModel(ArrayModel.BASIC);
        Schema outBasic = flatBasic.mergeSchema(List.of(unwindInputSchema()), null, new DAG.Options());
        Map<String, Field> basicMap = fieldMap(outBasic);
        assertAll("FLATTEN+BASIC 不改子列仅生成 String 父列",
                () -> assertEquals("String", basicMap.get("items").getDataType()),
                () -> assertNotNull(basicMap.get("items.sku"))
        );

        // 6. 输入不含 path 时原样透传
        UnwindProcessNode missPath = new UnwindProcessNode();
        missPath.setPath("non_existent");
        Schema outMiss = missPath.mergeSchema(List.of(unwindInputSchema()), null, new DAG.Options());
        assertEquals(List.of("id", "items", "items.sku", "items.qty"),
                outMiss.getFields().stream().map(Field::getFieldName).collect(Collectors.toList()));
    }

    // ==================== TM-02.3-15 ====================

    @Test
    @DisplayName("TM-02.3-15 AggregationProcessorNode 点分分组祖先保留、唯一索引构建、聚合输出列与 DDL 联动")
    void tm02_3_15_aggregationGroupByAncestorsUniqueIndexAndDdlPrimaryKeys() throws Exception {
        AggregationProcessorNode aggNode = new AggregationProcessorNode();
        aggNode.setId("agg-1");
        aggNode.setPrimaryKeys(new ArrayList<>(List.of("category")));

        Aggregation agg = new Aggregation();
        agg.setAggFunction("SUM");
        agg.setGroupByExpression(List.of("user.profile.city", "category"));
        aggNode.setAggregations(List.of(agg));

        Schema input = schema("events",
                field("user", "Map", 1, false),
                field("user.profile", "Map", 2, false),
                field("user.profile.city", "VARCHAR(64)", 3, false),
                field("category", "VARCHAR(32)", 4, false),
                field("unselected_payload", "TEXT", 5, false));

        Schema out = aggNode.mergeSchema(List.of(input), null, new DAG.Options());
        Map<String, Field> map = fieldMap(out);

        assertAll("点分祖先列与分组列置 unique=true、剔除非分组列、生成唯一索引与 String(100) 聚合列",
                () -> assertNotNull(map.get("user")),
                () -> assertTrue(map.get("user").isUnique()),
                () -> assertNotNull(map.get("user.profile")),
                () -> assertTrue(map.get("user.profile").isUnique()),
                () -> assertNotNull(map.get("user.profile.city")),
                () -> assertTrue(map.get("user.profile.city").isUnique()),
                () -> assertNotNull(map.get("category")),
                () -> assertTrue(map.get("category").isUnique()),
                () -> assertNull(map.get("unselected_payload"), "非分组列必须剔除"),
                () -> assertNotNull(map.get("SUM")),
                () -> assertEquals("String", map.get("SUM").getDataType()),
                () -> assertEquals(100, map.get("SUM").getColumnSize()),
                () -> assertEquals(1, out.getIndices().size()),
                () -> assertEquals("index_user.profile.city_category", out.getIndices().get(0).getIndexName()),
                () -> assertTrue(out.getIndices().get(0).isUnique())
        );

        // 空 inputSchemas 安全回退 super.mergeSchema
        Schema emptyFallback = new Schema();
        emptyFallback.setName("fallback_agg");
        assertEquals("fallback_agg", aggNode.mergeSchema(List.of(), emptyFallback, new DAG.Options()).getName());

        // fieldDdlEvent 联动 primaryKeys：改名跟进，删列抛 DDLException
        TapAlterFieldNameEvent renamePk = new TapAlterFieldNameEvent();
        renamePk.setNameChange(new ValueChange<>("category", "category_v2"));
        aggNode.fieldDdlEvent(renamePk);
        assertEquals(List.of("category_v2"), aggNode.getPrimaryKeys());

        TapDropFieldEvent dropPk = new TapDropFieldEvent().fieldName("category_v2");
        assertThrows(DDLException.class, () -> aggNode.fieldDdlEvent(dropPk));
    }

    private static Schema buildUnionSchema1() {
        Field id = field("id", "BIGINT", 1, true);
        id.setIsNullable(false);
        id.setTapType(JsonUtil.toJsonUseJackson(new TapNumber().bit(64)));

        Field mixed = field("mixed_col", "INT", 2, false);
        mixed.setIsNullable(false);
        mixed.setTapType(JsonUtil.toJsonUseJackson(new TapNumber().bit(32)));

        Field note = field("note", "VARCHAR(50)", 3, false);
        note.setIsNullable(false);
        note.setTapType(JsonUtil.toJsonUseJackson(new TapString().bytes(50L)));

        Field only1 = field("only_in_s1", "VARCHAR(20)", 4, false);
        only1.setIsNullable(false);
        only1.setTapType(JsonUtil.toJsonUseJackson(new TapString().bytes(20L)));

        Schema s1 = schema("t1", id, mixed, note, only1);
        s1.setIndices(new ArrayList<>(List.of(
                index("uk_1", true, "id"),
                index("idx_normal_1", false, "note"))));
        return s1;
    }

    private static Schema buildUnionSchema2() {
        Field id = field("ID", "BIGINT", 1, false);
        id.setIsNullable(true);
        id.setTapType(JsonUtil.toJsonUseJackson(new TapNumber().bit(64)));

        Field mixed = field("MIXED_COL", "VARCHAR(32)", 2, false);
        mixed.setIsNullable(false);
        mixed.setTapType(JsonUtil.toJsonUseJackson(new TapString().bytes(32L)));

        Field note = field("NOTE", "VARCHAR(200)", 3, false);
        note.setIsNullable(false);
        note.setTapType(JsonUtil.toJsonUseJackson(new TapString().bytes(200L)));

        Field only2 = field("only_in_s2", "VARCHAR(20)", 4, false);
        only2.setIsNullable(false);
        only2.setTapType(JsonUtil.toJsonUseJackson(new TapString().bytes(20L)));

        Schema s2 = schema("t2", id, mixed, note, only2);
        s2.setIndices(new ArrayList<>(List.of(
                index("uk_2", true, "ID"),
                index("idx_normal_2", false, "NOTE"))));
        return s2;
    }

    private static Schema unwindInputSchema() {
        return schema("orders",
                field("id", "BIGINT", 1, true),
                field("items", "Array", 2, false),
                field("items.sku", "VARCHAR(32)", 3, false),
                field("items.qty", "INT", 4, false));
    }

    private static FieldProcessorNode.Operation op(String id, String opType, String field, String operand) {
        FieldProcessorNode.Operation o = new FieldProcessorNode.Operation();
        o.setId(id);
        o.setOp(opType);
        o.setField(field);
        o.setOperand(operand);
        return o;
    }

    private static Schema schema(String name, Field... fields) {
        Schema s = new Schema();
        s.setName(name);
        s.setOriginalName(name);
        s.setAncestorsName(name);
        List<Field> list = new ArrayList<>();
        for (Field f : fields) {
            f.setTableName(name);
            list.add(f);
        }
        s.setFields(list);
        return s;
    }

    private static Field field(String name, String dataType, int pos, boolean pk) {
        Field f = new Field();
        f.setId("f-" + name + "-" + pos);
        f.setFieldName(name);
        f.setOriginalFieldName(name);
        f.setDataType(dataType);
        f.setColumnPosition(pos);
        f.setPrimaryKey(pk);
        f.setPrimaryKeyPosition(pk ? 1 : 0);
        return f;
    }

    private static TableIndex index(String name, boolean unique, String... columns) {
        TableIndex idx = new TableIndex();
        idx.setIndexName(name);
        idx.setUnique(unique);
        List<TableIndexColumn> cols = new ArrayList<>();
        for (int i = 0; i < columns.length; i++) {
            TableIndexColumn c = new TableIndexColumn();
            c.setColumnName(columns[i]);
            c.setColumnPosition(i + 1);
            cols.add(c);
        }
        idx.setColumns(cols);
        return idx;
    }

    private static TableNode tableNode(String id, String tableName) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setTableName(tableName);
        return node;
    }

    private static DAG buildDag(List<Node> nodes, List<Edge> edges) {
        Dag raw = new Dag();
        raw.setNodes(nodes);
        raw.setEdges(edges);
        return DAG.build(raw);
    }

    private static DAG buildDagFromJson(List<Map<String, Object>> nodes, List<Map<String, Object>> edges) {
        String json = JsonUtil.toJsonUseJackson(Map.of("nodes", nodes, "edges", edges));
        return DAG.build(JsonUtil.parseJsonUseJackson(json, Dag.class));
    }

    private static Map<String, Field> fieldMap(Schema schema) {
        return schema.getFields().stream()
                .collect(Collectors.toMap(Field::getFieldName, Function.identity(), (a, b) -> a));
    }

    private static TapType parseTapType(Field field) {
        return JsonUtil.parseJsonUseJackson(field.getTapType(), TapType.class);
    }
}
