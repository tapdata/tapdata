package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TransformToTapValueResult;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.process.FieldCalcProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorNode;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.6（{@code FIELD_CALC_PROCESSOR}）MongoDB 副本集集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.6-007}：全量+增量多 BSON 类型（{@code Int32}/{@code Int64}/{@code Double}/{@code Decimal128}/{@code Boolean}/{@code String}）计算与保真，锁定 {@code TAP-14168}；</li>
 *   <li>{@code ENG-09.6-008}：异构文档（含 {@code null} 与缺失字段）覆写原列与新增计算列，并联动 {@code mergeSchema} 锁定 {@code TAP-14171}；</li>
 *   <li>{@code ENG-09.6-009}：MongoDB Change Stream {@code insertOne}/{@code updateOne}（结合自定义 JS 函数翻转条件分支）/{@code deleteOne} 端到端验证；</li>
 *   <li>{@code ENG-09.6-010}：MongoDB 嵌套子文档（{@code profile.full_name}）、数组（{@code items}）计算与运行期错误隔离，锁定 {@code TAP-14169}、{@code TAP-14143} 与 {@code TAP-14170}。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#178}.</p>
 */
class FieldCalcProcessorMongoIT {

    @Test
    @DisplayName("ENG-09.6-007: MongoDB 全量与增量多 BSON 类型计算保真并锁定 TAP-14168")
    void shouldPreserveMultiTypeBsonFidelityAcrossBatchAndCdc() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fc_mongo_types");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 1)
                    .append("i32", 10)
                    .append("i64", 10000000000L)
                    .append("dbl", 2.5d)
                    .append("dec", new Decimal128(new BigDecimal("19.95")))
                    .append("flag", true)
                    .append("label", "batch"));

            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s-sum", "calc_sum", "record.i32 + 5"),
                    script("s-dbl", "calc_dbl", "record.dbl * 4"),
                    script("s-bool", "calc_flag", "record.flag === true ? 'YES' : 'NO'"),
                    script("s-str", "calc_label", "'TAG_' + record.label")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-mongo-types",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldCalc("fc-mongo-types", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, multiTypeMongoFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 1L, Duration.ofSeconds(45));

            Document doc1 = pair.targetMongo().findFirstByField(col, "_id", 1);
            assertNotNull(doc1);
            // 未经脚本改动的原生 BSON 字段应保真同步
            assertEquals(10, ((Number) doc1.get("i32")).intValue());
            assertEquals(10000000000L, ((Number) doc1.get("i64")).longValue());
            assertEquals(2.5d, ((Number) doc1.get("dbl")).doubleValue(), 0.0001);
            assertEquals(Boolean.TRUE, doc1.get("flag"));
            assertEquals("batch", doc1.getString("label"));

            // 增量写入多类型文档
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 2)
                    .append("i32", 20)
                    .append("i64", 20000000000L)
                    .append("dbl", 1.5d)
                    .append("dec", new Decimal128(new BigDecimal("99.99")))
                    .append("flag", false)
                    .append("label", "cdc"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(col, "_id", 2) != null,
                    "增量多类型文档 _id=2 应落入目标集合");
            Document doc2 = pair.targetMongo().findFirstByField(col, "_id", 2);

            // 验证全量与增量多 BSON 类型计算结果准确
            assertEquals(15, asInt(doc1.get("calc_sum")), "doc1 calc_sum 应为 15");
            assertEquals(10.0d, asDouble(doc1.get("calc_dbl")), 0.001, "doc1 calc_dbl 应为 10.0");
            assertEquals("YES", doc1.get("calc_flag"), "doc1 calc_flag 应为 YES");
            assertEquals("TAG_batch", doc1.get("calc_label"), "doc1 calc_label 应为 TAG_batch");
            assertNotNull(doc1.get("dec"), "doc1 Decimal128 字段 dec 应保真存在");

            assertEquals(25, asInt(doc2.get("calc_sum")), "doc2 calc_sum 应为 25");
            assertEquals(6.0d, asDouble(doc2.get("calc_dbl")), 0.001, "doc2 calc_dbl 应为 6.0");
            assertEquals("NO", doc2.get("calc_flag"), "doc2 calc_flag 应为 NO");
            assertEquals("TAG_cdc", doc2.get("calc_label"), "doc2 calc_label 应为 TAG_cdc");
            assertNotNull(doc2.get("dec"), "doc2 Decimal128 字段 dec 应保真存在");

            // 锁定 TAP-14168：HazelcastProcessorNode.needTransformValue() 漏掉 FIELD_CALC_PROCESSOR，
            // 且 handleTransformToTapValueResult 忽略 scripts 目标列。
            FieldCalcProcessorNode calcNode = new FieldCalcProcessorNode();
            calcNode.setId("fc-mongo-types");
            calcNode.setName("fc-mongo-types");
            calcNode.setScripts(scripts);

            HazelcastProcessorNode procNode = Mockito.mock(HazelcastProcessorNode.class, Mockito.CALLS_REAL_METHODS);
            Mockito.doReturn(calcNode).when(procNode).getNode();

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14168",
                    "HazelcastProcessorNode.java:L360-L365 needTransformValue() 对 FIELD_CALC_PROCESSOR 返回 false",
                    "TAP-14168",
                    () -> assertTrue(procNode.needTransformValue(),
                            "TAP-14168: FIELD_CALC_PROCESSOR 应要求解码 TapValue (needTransformValue() == true)"));

            TransformToTapValueResult codecResult = TransformToTapValueResult.create();
            codecResult.afterTransformedToTapValueFieldNames(new HashSet<>(Set.of("i32", "dbl", "flag", "label")));
            TapdataEvent tapEvent = new TapdataEvent();
            tapEvent.setTapEvent(TapInsertRecordEvent.create().table(col).after(new LinkedHashMap<>(Map.of(
                    "i32", 10, "calc_sum", 15, "calc_label", "TAG_batch"))));
            tapEvent.setTransformToTapValueResult(codecResult);
            ReflectionTestUtils.invokeMethod(procNode, "handleTransformToTapValueResult", tapEvent);

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14168",
                    "HazelcastProcessorNode.java:L496-L540 handleTransformToTapValueResult 仅检查 operations 而忽略 scripts",
                    "TAP-14168",
                    () -> assertTrue(codecResult.getAfterTransformedToTapValueFieldNames().contains("calc_sum"),
                            "TAP-14168: handleTransformToTapValueResult 应将 scripts 目标列 'calc_sum' 纳入输出编解码字段集合"));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.6-008: MongoDB 异构文档覆写原列与新增计算列并锁定 mergeSchema 缺陷 TAP-14171")
    void shouldOverwriteAndCreateCalculatedColumnsAcrossHeterogeneousDocs() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fc_mongo_hetero");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertMany(List.of(
                    new Document("_id", 1).append("status", "ACTIVE").append("note", "ok"),
                    new Document("_id", 2).append("status", null).append("note", null),
                    new Document("_id", 3) // 缺失 status 与 note
            ));

            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s-ovw", "status", "record.status == null ? 'UNKNOWN' : 'HAS_STATUS'"),
                    script("s-new", "calc_origin", "record.note == null ? 'NO_NOTE' : 'HAS_NOTE'")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-mongo-hetero",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldCalc("fc-mongo-hetero", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, heteroMongoFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 3L, Duration.ofSeconds(45));

            Document d1 = pair.targetMongo().findFirstByField(col, "_id", 1);
            Document d2 = pair.targetMongo().findFirstByField(col, "_id", 2);
            Document d3 = pair.targetMongo().findFirstByField(col, "_id", 3);

            // 覆写原列 status 与新增列 calc_origin 在全量异构文档上生效
            assertEquals("HAS_STATUS", d1.getString("status"));
            assertEquals("HAS_NOTE", d1.getString("calc_origin"));
            assertEquals("UNKNOWN", d2.getString("status"));
            assertEquals("NO_NOTE", d2.getString("calc_origin"));
            assertEquals("UNKNOWN", d3.getString("status"));
            assertEquals("NO_NOTE", d3.getString("calc_origin"));

            // 联动校验 FieldCalcProcessorNode.mergeSchema 输出 Schema 缺失新增计算列 calc_origin（TAP-14171）
            FieldCalcProcessorNode calcNode = new FieldCalcProcessorNode();
            calcNode.setId("fc-mongo-hetero");
            calcNode.setName("fc-mongo-hetero");
            calcNode.setScripts(scripts);

            Schema inputSchema = new Schema();
            inputSchema.setName(col);
            inputSchema.setOriginalName(col);
            inputSchema.setFields(new ArrayList<>(heteroMongoFields()));

            Schema merged = calcNode.mergeSchema(List.of(inputSchema), inputSchema, new DAG.Options());
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14171",
                    "FieldCalcProcessorNode.java:L21-L57 未重写 mergeSchema 且父类忽略 scripts，导致新增列 calc_origin 缺失于输出 Schema",
                    "TAP-14171",
                    () -> assertTrue(
                            merged.getFields().stream().anyMatch(f -> "calc_origin".equals(f.getFieldName())),
                            "TAP-14171: mergeSchema 输出 Schema 应包含新增计算列 calc_origin"));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.6-009: MongoDB Change Stream insertOne/updateOne(自定义 JS 函数翻转分支)/deleteOne 端到端验证")
    void shouldProcessMongoChangeStreamInsertUpdateAndDeleteWithCustomJsFunctions() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // 预置自定义 JavaScriptFunctions：按是否存在 vip 标记翻转分支
            Map<String, Object> classifyFn = new LinkedHashMap<>();
            classifyFn.put("function_name", "classifyBadge");
            classifyFn.put("parameters", "hasPromo");
            classifyFn.put("function_body", "{ return hasPromo ? 'PROMO_TIER' : 'STD_TIER'; }");
            classifyFn.put("type", "custom");

            String fnResp = JsonUtil.toJsonUseJackson(Map.of("code", "ok", "data", List.of(classifyFn)));
            h.tm().registerCustomEndpoint("GET", ConnectorConstant.JAVASCRIPT_FUNCTION_COLLECTION,
                    (method, resource, query, body) -> fnResp.getBytes(StandardCharsets.UTF_8));

            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fc_mongo_cdc");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 1).append("promo", null));

            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s-tier", "badge", "classifyBadge(record.promo != null)")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-mongo-cdc",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldCalc("fc-mongo-cdc", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, cdcMongoFields());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 1L, Duration.ofSeconds(45));
            assertEquals("STD_TIER", pair.targetMongo().findFirstByField(col, "_id", 1).getString("badge"));

            // 1. Change Stream insertOne
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 2).append("promo", null));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> pair.targetMongo().findFirstByField(col, "_id", 2) != null,
                    "Change Stream insertOne _id=2 应落入目标");
            assertEquals("STD_TIER", pair.targetMongo().findFirstByField(col, "_id", 2).getString("badge"));

            // 2. Change Stream updateOne：将 _id=2 的 promo 从 null 更新为非空，翻转自定义函数分支至 PROMO_TIER
            pair.sourceMongo().collection(col).updateOne(Filters.eq("_id", 2), Updates.set("promo", "VIP2026"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                Document d = pair.targetMongo().findFirstByField(col, "_id", 2);
                return d != null && "PROMO_TIER".equals(d.getString("badge"));
            }, "Change Stream updateOne 后 _id=2 的 badge 应由 STD_TIER 翻转为 PROMO_TIER");

            // 3. Change Stream deleteOne：删除 _id=1，并通过哨兵 _id=3 确认事件流收敛
            pair.sourceMongo().collection(col).deleteOne(Filters.eq("_id", 1));
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 3).append("promo", "NEW"));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () ->
                    pair.targetMongo().findFirstByField(col, "_id", 3) != null
                            && pair.targetMongo().findFirstByField(col, "_id", 1) == null,
                    "Change Stream deleteOne 应删除目标 _id=1 且哨兵 _id=3 到达");
            assertEquals("PROMO_TIER", pair.targetMongo().findFirstByField(col, "_id", 3).getString("badge"));
            assertEquals(2L, pair.targetMongo().count(col), "目标集合应精确剩余 _id=2,3 共 2 条文档");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.6-010: MongoDB 嵌套子文档、数组计算与运行期错误隔离并锁定 TAP-14143/TAP-14170/TAP-14169")
    void shouldHandleNestedSubdocArrayAndErrorIsolationOnMongo() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            // Part A: 嵌套子文档 profile.full_name 与数组 items 计算
            EngineFeatureHarness.DbPair nestedPair = h.mongoToMongo("fc_mongo_nested");
            String nestedCol = nestedPair.table();

            nestedPair.sourceMongo().collection(nestedCol).insertOne(new Document("_id", 1)
                    .append("profile", new Document("tier", "gold"))
                    .append("items", List.of(10, 20)));

            List<FieldProcessorNode.Script> nestedScripts = List.of(
                    script("s-nested", "profile.full_name", "'GOLD_USER'"),
                    script("s-items", "items_tag", "Array.isArray(record.items) ? 'ARR' : 'NON_ARR'")
            );

            TaskDto nestedTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-mongo-nested",
                            nestedPair.sourceSpec().id, nestedCol,
                            nestedPair.targetSpec().id, nestedCol)
                    .addFieldCalc("fc-mongo-nested", nestedScripts)
                    .build();

            String nestedTaskId = h.prepareAndStartCdc(nestedPair, nestedTask, nestedMongoFields());
            EngineFeatureHarness.awaitMongoCount(nestedPair.targetMongo(), nestedCol, 1L, Duration.ofSeconds(45));

            Document nestedDoc = nestedPair.targetMongo().findFirstByField(nestedCol, "_id", 1);
            assertNotNull(nestedDoc);

            // 锁定 TAP-14143：MapUtilV2.putValueInMap 传入未转义 "." 导致 profile.full_name 扁平化为顶层键
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14143",
                    "MapUtilV2.java:L177-L202 putValueInMap 未转义 '.' 导致 MongoDB 嵌套字段 profile.full_name 扁平化写入顶层键",
                    "TAP-14143",
                    () -> {
                        Document outProfile = nestedDoc.get("profile", Document.class);
                        assertNotNull(outProfile, "TAP-14143: profile 子文档应存在");
                        assertEquals("GOLD_USER", outProfile.getString("full_name"),
                                "TAP-14143: profile.full_name 应写入 profile 子文档内，实际 doc=" + nestedDoc.toJson());
                        assertFalse(nestedDoc.containsKey("profile.full_name"),
                                "TAP-14143: 不应在顶层生成扁平键 'profile.full_name'");
                    });

            // 锁定 TAP-14170（DEF-03）：数组字段在未解包/TapList 场景下无法逐元素正确求值
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14170",
                    "FieldDataFlowProcessor.java:L272-L289 TapList 忽略元素 o 且未解包 TapArrayValue 导致 Array.isArray(record.items) 在 MongoDB 链路返回 false",
                    "TAP-14170",
                    () -> assertEquals("ARR", nestedDoc.getString("items_tag"),
                            "TAP-14170: items 数组在脚本中应被识别为 Array 并计算为 ARR，实际=" + nestedDoc.get("items_tag")));

            h.stopCleanly(nestedTaskId);

            // Part B: 运行期错误隔离（锁定 TAP-14169：异常后脏 batch 泄漏写入目标 MongoDB）
            EngineFeatureHarness.DbPair errPair = h.mongoToMongo("fc_mongo_err");
            String errCol = errPair.table();
            errPair.sourceMongo().collection(errCol).insertOne(new Document("_id", 1).append("status", "BOOM"));

            TaskDto errTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-mongo-err",
                            errPair.sourceSpec().id, errCol,
                            errPair.targetSpec().id, errCol)
                    .addFieldCalc("fc-mongo-err", List.of(script("s-err", "bad_calc", "nonExistentMongoVar + 1")))
                    .build();
            errTask.setRetryIntervalSecond(1L);
            errTask.setMaxRetryTimeMinute(1L);

            TaskFixture.prepareCustom(
                    h.runtime(), errTask, List.of(errPair.sourceSpec(), errPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(errCol, heteroMongoFields()))));
            String errTaskId = h.runtime().submitTask(errTask);
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                    () -> !h.tm().getErrorEvents(errTaskId).isEmpty(),
                    "表达式运行期 ReferenceError 应向 MockTM 上报 errorEvents");
            String errText = String.valueOf(h.tm().getErrorEvents(errTaskId));
            assertTrue(errText.contains("Invoke function process error") || errText.contains("nonExistentMongoVar"),
                    "errorEvents 应包含表达式运行期错误信息，实际=" + errText);
            assertEquals(0L, errPair.targetMongo().count(errCol),
                    "表达式运行期报错中止任务后目标 MongoDB 不应写入未计算脏文档");
            h.stopCleanly(errTaskId);
        }
    }

    private static void requireMongoGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge/MongoDB",
                "FieldCalcProcessorMongoIT 需要 DBForge 或本地 Docker MongoDB 副本集环境");
        RealConnectorGate.require("mongodb");
    }

    private static FieldProcessorNode.Script script(String id, String field, String expr) {
        FieldProcessorNode.Script s = new FieldProcessorNode.Script();
        s.setId(id);
        s.setField(field);
        s.setScript(expr);
        s.setScriptType("js");
        return s;
    }

    private static List<Field> multiTypeMongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field i32 = TaskFixture.field("i32", "INT32", "{\"type\":8}", false, 2);
        Field i64 = TaskFixture.field("i64", "INT64", "{\"type\":8}", false, 3);
        Field dbl = TaskFixture.field("dbl", "DOUBLE", "{\"type\":8}", false, 4);
        Field dec = TaskFixture.field("dec", "DECIMAL128", "{\"type\":8}", false, 5);
        Field flag = TaskFixture.field("flag", "BOOLEAN", "{\"type\":2}", false, 6);
        Field label = TaskFixture.field("label", "STRING", "{\"type\":10}", false, 7);
        return List.of(id, i32, i64, dbl, dec, flag, label);
    }

    private static List<Field> heteroMongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field status = TaskFixture.field("status", "STRING", "{\"type\":10}", false, 2);
        Field note = TaskFixture.field("note", "STRING", "{\"type\":10}", false, 3);
        return List.of(id, status, note);
    }

    private static List<Field> cdcMongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field promo = TaskFixture.field("promo", "STRING", "{\"type\":10}", false, 2);
        return List.of(id, promo);
    }

    private static List<Field> nestedMongoFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field profile = TaskFixture.field("profile", "DOCUMENT", "{\"type\":7}", false, 2);
        Field items = TaskFixture.field("items", "ARRAY", "{\"type\":0}", false, 3);
        return List.of(id, profile, items);
    }

    private static int asInt(Object v) {
        assertNotNull(v, "整数结果不应为 null");
        if (v instanceof Number n) {
            return n.intValue();
        }
        return Integer.parseInt(String.valueOf(v));
    }

    private static double asDouble(Object v) {
        assertNotNull(v, "浮点结果不应为 null");
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        return Double.parseDouble(String.valueOf(v));
    }
}
