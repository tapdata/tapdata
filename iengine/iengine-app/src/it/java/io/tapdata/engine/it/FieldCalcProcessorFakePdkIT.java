package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.constant.TapList;
import com.tapdata.entity.FieldScript;
import com.tapdata.entity.JavaScriptFunctions;
import com.tapdata.entity.Job;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TransformToTapValueResult;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.processor.dataflow.FieldDataFlowProcessor;
import com.tapdata.processor.dataflow.ProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.process.FieldCalcProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorNode;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.6（{@code FIELD_CALC_PROCESSOR}）Fake-PDK 零外库集成测试（6 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09.6-001}：算术、字符串拼接与三元条件求值（覆盖原列覆写与新增列），并锁定 {@code TAP-14168}；</li>
 *   <li>{@code ENG-09.6-002}：种子用例 {@code ENG-09-06} 空值、缺失字段与空字符串安全求值不触发 NPE；</li>
 *   <li>{@code ENG-09.6-003}：调用自定义 {@code JavaScriptFunctions} 与内置工具函数（{@code MD5}、{@code DateUtil}）；</li>
 *   <li>{@code ENG-09.6-004}：全量与 CDC {@code INSERT}/{@code UPDATE}（含 before/after）/{@code DELETE} 多脚本顺序依赖链；</li>
 *   <li>{@code ENG-09.6-005}：JS 语法错误与运行期异常（{@code ReferenceError}/{@code TypeError}）隔离，锁定 {@code TAP-14169}；</li>
 *   <li>{@code ENG-09.6-006}：嵌套路径（{@code profile.full_name}）、{@code TapList} 数组元素计算与 {@code mergeSchema} 输出 Schema 校验，
 *       锁定 {@code TAP-14143}、{@code TAP-14170} 与 {@code TAP-14171}。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#178}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class FieldCalcProcessorFakePdkIT {

    @Test
    @DisplayName("ENG-09.6-001: 算术、字符串拼接与三元条件求值（覆写原列与新增列）并锁定 TAP-14168")
    void shouldEvaluateArithmeticConcatAndTernaryWithOverwriteAndNewColumn() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fc_arith");
            String table = pair.table();
            registerOrderTable(pair, table);
            List<Field> fields = orderTableFields();

            pair.source()
                    .seedBatchRow(table, orderRow(1, "alice", 120, 3))
                    .seedBatchRow(table, orderRow(2, "bob", 40, 2));

            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s-total", "total", "record.price * record.qty"),
                    script("s-tier", "tier", "record.price >= 100 ? 'HIGH' : 'LOW'"),
                    script("s-overwrite", "name", "'USER_' + record.name")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-arith-ternary",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldCalc("fc-arith", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));

            Map<String, Object> row1 = pair.target().targetRow(table, 1);
            Map<String, Object> row2 = pair.target().targetRow(table, 2);
            assertNotNull(row1);
            assertNotNull(row2);
            assertEquals(360, asInt(row1.get("total")), "row1 total 应为 120 * 3 = 360");
            assertEquals("HIGH", row1.get("tier"), "row1 tier 应为 HIGH");
            assertEquals("USER_alice", row1.get("name"), "row1 覆写 name 应为 USER_alice");
            assertEquals(80, asInt(row2.get("total")), "row2 total 应为 40 * 2 = 80");
            assertEquals("LOW", row2.get("tier"), "row2 tier 应为 LOW");
            assertEquals("USER_bob", row2.get("name"), "row2 覆写 name 应为 USER_bob");

            h.stopCleanly(taskId);
        }

        // 同时直接校验 HazelcastProcessorNode.needTransformValue 与 handleTransformToTapValueResult 契约
        FieldCalcProcessorNode calcNode = new FieldCalcProcessorNode();
        calcNode.setId("fc-node");
        calcNode.setName("fc-node");
        calcNode.setScripts(List.of(script("s-total", "total", "record.price * record.qty")));

        HazelcastProcessorNode procNode = Mockito.mock(HazelcastProcessorNode.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(calcNode).when(procNode).getNode();

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14168",
                "HazelcastProcessorNode.java:L360-L365 needTransformValue() 对 FIELD_CALC_PROCESSOR 返回 false",
                "TAP-14168",
                () -> assertTrue(procNode.needTransformValue(),
                        "TAP-14168: FIELD_CALC_PROCESSOR 应要求解码 TapValue (needTransformValue() == true)"));

        TransformToTapValueResult codecResult = TransformToTapValueResult.create();
        codecResult.afterTransformedToTapValueFieldNames(new HashSet<>(Set.of("price", "qty")));
        TapdataEvent event = new TapdataEvent();
        event.setTapEvent(TapInsertRecordEvent.create().table("t_order").after(new LinkedHashMap<>(Map.of("price", 10, "qty", 2, "total", 20))));
        event.setTransformToTapValueResult(codecResult);
        ReflectionTestUtils.invokeMethod(procNode, "handleTransformToTapValueResult", event);

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14168",
                "HazelcastProcessorNode.java:L496-L540 handleTransformToTapValueResult 仅检查 operations 而忽略 scripts",
                "TAP-14168",
                () -> assertTrue(codecResult.getAfterTransformedToTapValueFieldNames().contains("total"),
                        "TAP-14168: handleTransformToTapValueResult 应将 scripts 目标列 'total' 纳入输出编解码字段集合"));

        // 对照验证：解包后的纯 Java Map 经 FieldDataFlowProcessor 执行算术、拼接、三元、覆写原列与新增列完全正确
        FieldDataFlowProcessor direct = initDirectProcessor(List.of(
                fieldScript("total", "record.price * record.qty"),
                fieldScript("tier", "record.price >= 100 ? 'HIGH' : 'LOW'"),
                fieldScript("name", "'USER_' + record.name")
        ), Collections.emptyList(), null);
        MessageEntity msg = insertMessage("t_order", orderRow(1, "alice", 120, 3));
        MessageEntity out = direct.process(msg);
        assertEquals(360, asInt(out.getAfter().get("total")));
        assertEquals("HIGH", out.getAfter().get("tier"));
        assertEquals("USER_alice", out.getAfter().get("name"));
    }

    @Test
    @DisplayName("ENG-09.6-002: 种子用例 ENG-09-06 null 字段、缺失字段与空字符串安全求值不 NPE")
    void shouldHandleNullMissingFieldsAndEmptyStringsSafelyWithoutNpe() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fc_null_safe");
            String table = pair.table();
            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);

            Map<String, Object> rNull = new LinkedHashMap<>();
            rNull.put("id", 1);
            rNull.put("name", null);

            Map<String, Object> rEmpty = new LinkedHashMap<>();
            rEmpty.put("id", 2);
            rEmpty.put("name", "");

            Map<String, Object> rMissing = new LinkedHashMap<>();
            rMissing.put("id", 3);

            pair.source()
                    .seedBatchRow(table, rNull)
                    .seedBatchRow(table, rEmpty)
                    .seedBatchRow(table, rMissing);

            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s-null", "null_flag", "record.name == null ? 'IS_NULL' : 'NON_NULL'"),
                    script("s-missing", "missing_flag", "record.non_existent_col == null ? 'ABSENT' : 'PRESENT'"),
                    script("s-fallback", "safe_label", "(record.name == null || record.name === '') ? 'DEFAULT' : 'VAL'")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-null-safe",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldCalc("fc-null", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 3, Duration.ofSeconds(30));

            Map<String, Object> out1 = pair.target().targetRow(table, 1);
            Map<String, Object> out2 = pair.target().targetRow(table, 2);
            Map<String, Object> out3 = pair.target().targetRow(table, 3);
            assertEquals("IS_NULL", out1.get("null_flag"), "显式 null 字段应安全求值为 IS_NULL");
            assertEquals("ABSENT", out1.get("missing_flag"), "缺失字段应安全求值为 ABSENT");
            assertEquals("DEFAULT", out1.get("safe_label"), "显式 null 字段应回落 DEFAULT");
            assertEquals("IS_NULL", out3.get("null_flag"), "缺失 name 字段应安全求值为 IS_NULL");
            assertEquals("ABSENT", out3.get("missing_flag"), "缺失字段在缺失行应求值为 ABSENT");
            assertEquals("DEFAULT", out3.get("safe_label"), "缺失 name 字段应回落 DEFAULT");

            // CDC 增量写入 null 与缺失字段同样不 NPE
            Map<String, Object> cdcNull = new LinkedHashMap<>();
            cdcNull.put("id", 4);
            cdcNull.put("name", null);
            pair.source().emitInsert(table, cdcNull);
            pair.target().awaitTargetRowValue(table, 4, "null_flag", "IS_NULL", Duration.ofSeconds(30));
            assertEquals("ABSENT", pair.target().targetRow(table, 4).get("missing_flag"));

            assertEquals("DEFAULT", out2.get("safe_label"), "空字符串 '' 经三元判空应回落 DEFAULT");

            h.stopCleanly(taskId);
        }

        // 解包后空字符串安全求值对照
        FieldDataFlowProcessor direct = initDirectProcessor(List.of(
                fieldScript("safe_label", "(record.name == null || record.name === '') ? 'DEFAULT' : 'VAL'")
        ), Collections.emptyList(), null);
        MessageEntity emptyMsg = insertMessage("t_null", new LinkedHashMap<>(Map.of("id", 2, "name", "")));
        assertEquals("DEFAULT", direct.process(emptyMsg).getAfter().get("safe_label"));
    }

    @Test
    @DisplayName("ENG-09.6-003: 调用自定义 JavaScriptFunctions 与内置函数 MD5/DateUtil")
    void shouldInvokeCustomJavaScriptFunctionsAndBuiltInHelpers() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            // 通过 MockTM 注册自定义 JavaScriptFunctions（引擎在 HazelcastProcessorNode.initDataFlowProcessor 拉取）
            Map<String, Object> customFn1 = new LinkedHashMap<>();
            customFn1.put("function_name", "customPrefix");
            customFn1.put("parameters", "v");
            customFn1.put("function_body", "{ return 'FN_' + v; }");
            customFn1.put("type", "custom");

            Map<String, Object> customFn2 = new LinkedHashMap<>();
            customFn2.put("function_name", "calcWithTax");
            customFn2.put("parameters", "amount, rate");
            customFn2.put("function_body", "{ return amount * (1 + rate); }");
            customFn2.put("type", "custom");

            String fnResp = JsonUtil.toJsonUseJackson(Map.of("code", "ok", "data", List.of(customFn1, customFn2)));
            h.tm().registerCustomEndpoint("GET", ConnectorConstant.JAVASCRIPT_FUNCTION_COLLECTION,
                    (method, resource, query, body) -> fnResp.getBytes(StandardCharsets.UTF_8));

            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fc_custom_fn");
            String table = pair.table();
            registerOrderTable(pair, table);
            List<Field> fields = orderTableFields();

            pair.source().seedBatchRow(table, orderRow(1, "alpha", 200, 1));

            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s-md5", "md5_val", "MD5('tapdata')"),
                    script("s-date", "parsed_year", "DateUtil.parse('2026-06-15 10:20:30').getYear() + 1900"),
                    script("s-fn-str", "custom_tag", "customPrefix('ok')"),
                    script("s-fn-num", "taxed_price", "calcWithTax(record.price, 0.1)")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-custom-fn",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldCalc("fc-fn", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));

            Map<String, Object> out = pair.target().targetRow(table, 1);
            assertNotNull(out);
            assertEquals("FN_ok", out.get("custom_tag"), "自定义 JS 函数 customPrefix 应通过 MockTM 加载并正确执行");
            assertNotNull(out.get("md5_val"), "内置 MD5 函数应返回非空哈希");
            assertEquals(32, String.valueOf(out.get("md5_val")).length(), "内置 MD5 应返回 32 位十六进制摘要");
            assertEquals(2026, asInt(out.get("parsed_year")), "内置 DateUtil.parse 应正确解析年份 2026");
            assertEquals(220.0, asDouble(out.get("taxed_price")), 0.01, "自定义 JS 函数 calcWithTax(200, 0.1) 应返回 220.0");

            h.stopCleanly(taskId);
        }

        // 对照验证：解包后的数值传入自定义 JavaScriptFunctions 精确计算
        JavaScriptFunctions fn = new JavaScriptFunctions();
        fn.setFunction_name("calcWithTax");
        fn.setParameters("amount, rate");
        fn.setFunction_body("{ return amount * (1 + rate); }");
        fn.setType("custom");
        FieldDataFlowProcessor direct = initDirectProcessor(
                List.of(fieldScript("taxed_price", "calcWithTax(record.price, 0.1)")),
                List.of(fn), null);
        MessageEntity out = direct.process(insertMessage("t_order", orderRow(1, "alpha", 200, 1)));
        assertEquals(220.0, asDouble(out.getAfter().get("taxed_price")), 0.01);
    }

    @Test
    @DisplayName("ENG-09.6-004: 全量与 CDC INSERT/UPDATE(含 before/after)/DELETE 多脚本顺序依赖链")
    void shouldPropagateOrderedScriptChainsAcrossBatchAndCdcIud() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fc_cdc_chain");
            String table = pair.table();
            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);

            pair.source().seedBatchRow(table, row(1, "init"));

            // 顺序依赖链：s1 写入 step1，s2 读取 record.step1 拼接生成 step2
            List<FieldProcessorNode.Script> scripts = List.of(
                    script("s1", "step1", "'S1_' + (record.name == null ? 'NONE' : 'SET')"),
                    script("s2", "step2", "record.step1 + '_S2'")
            );

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-cdc-chain",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldCalc("fc-chain", scripts)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, fields);
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));
            assertEquals("S1_SET", pair.target().targetRow(table, 1).get("step1"));
            assertEquals("S1_SET_S2", pair.target().targetRow(table, 1).get("step2"));

            // 1. CDC INSERT
            pair.source().emitInsert(table, row(2, null));
            pair.target().awaitTargetRowValue(table, 2, "step2", "S1_NONE_S2", Duration.ofSeconds(30));
            assertEquals("S1_NONE", pair.target().targetRow(table, 2).get("step1"));

            // 2. CDC UPDATE (before + after)
            pair.source().emitUpdate(table, row(2, null), row(2, "updated"));
            pair.target().awaitTargetRowValue(table, 2, "step2", "S1_SET_S2", Duration.ofSeconds(30));
            assertEquals("S1_SET", pair.target().targetRow(table, 2).get("step1"));

            // 3. CDC DELETE
            pair.source().emitDelete(table, row(1, "init"));
            pair.source().emitInsert(table, row(3, "sentinel"));
            pair.target().awaitTargetRowValue(table, 3, "step2", "S1_SET_S2", Duration.ofSeconds(30));
            assertNull(pair.target().targetRow(table, 1), "CDC DELETE 应从目标移除 id=1");
            assertEquals(2L, pair.target().targetRowCount(table), "目标应精确剩余 id=2,3 共 2 行");

            h.stopCleanly(taskId);
        }

        // 同时直接校验 UPDATE 事件的 before 与 after 均经过顺序脚本链计算
        FieldDataFlowProcessor direct = initDirectProcessor(List.of(
                fieldScript("step1", "record.price * 2"),
                fieldScript("step2", "record.step1 + 5")
        ), Collections.emptyList(), null);
        MessageEntity updateMsg = new MessageEntity();
        updateMsg.setOp(ConnectorConstant.MESSAGE_OPERATION_UPDATE);
        updateMsg.setTableName("t_order");
        updateMsg.setBefore(orderRow(10, "old", 10, 1));
        updateMsg.setAfter(orderRow(10, "new", 25, 1));
        MessageEntity processed = direct.process(updateMsg);
        assertEquals(20, asInt(processed.getBefore().get("step1")));
        assertEquals(25, asInt(processed.getBefore().get("step2")));
        assertEquals(50, asInt(processed.getAfter().get("step1")));
        assertEquals(55, asInt(processed.getAfter().get("step2")));
    }

    @Test
    @DisplayName("ENG-09.6-005: JS 语法错与运行期异常隔离，锁定脏 batch 下游泄漏与未预编译缺陷 TAP-14169")
    void shouldIsolateJsSyntaxAndRuntimeErrorsWithoutDirtyBatchLeak() throws Exception {
        // Part A: 锁定 FieldDataFlowProcessor.initialize 未预编译脚本（语法错延迟至首条记录才暴露）
        AtomicReference<Throwable> syntaxError = new AtomicReference<>();
        FieldDataFlowProcessor syntaxProcessor = initDirectProcessor(
                List.of(fieldScript("bad_col", "record.price + * 1")),
                Collections.emptyList(),
                syntaxError);
        // 语法错误脚本已在 initialize 中静默通过而未 fail-fast
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14169",
                "FieldDataFlowProcessor.java:L90-L138 initialize 未预编译 fieldScripts，非法语法脚本未能快速失败",
                "TAP-14169",
                () -> {
                    // 若修复为 initialize 阶段预编译，则上述 initDirectProcessor 已抛异常或此处直接标记失败
                    throw new AssertionError("TAP-14169: initialize 阶段未预编译含语法错误的 fieldScripts，未实现 fail-fast");
                });

        // 触发首条记录时编译报错：process(batch) 捕获异常调用 jobError 后仅 break，仍将未计算脏 batch 返回下游
        List<MessageEntity> syntaxBatch = new ArrayList<>();
        syntaxBatch.add(insertMessage("t_err", orderRow(1, "a", 10, 1)));
        syntaxBatch.add(insertMessage("t_err", orderRow(2, "b", 20, 1)));
        List<MessageEntity> returnedSyntaxBatch = syntaxProcessor.process(syntaxBatch);
        assertNotNull(syntaxError.get(), "语法错误应触发 jobError 回调");
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14169",
                "FieldDataFlowProcessor.java:L298-L314 捕获语法错误后仅 break，仍将未计算脏 batch 返回下游",
                "TAP-14169",
                () -> assertTrue(returnedSyntaxBatch == null || returnedSyntaxBatch.isEmpty(),
                        "TAP-14169: 语法异常后不应向调用方返回含未计算脏记录的 batch，实际大小=" + returnedSyntaxBatch.size()));

        // Part B: 运行期 ReferenceError 与 TypeError 同样导致脏 batch 泄漏
        for (Map.Entry<String, String> errCase : Map.of(
                "ReferenceError", "nonExistentGlobalVar + 1",
                "TypeError", "record.null_obj.deepProp"
        ).entrySet()) {
            AtomicReference<Throwable> rtError = new AtomicReference<>();
            FieldDataFlowProcessor rtProcessor = initDirectProcessor(
                    List.of(fieldScript("calc_out", errCase.getValue())),
                    Collections.emptyList(),
                    rtError);

            Map<String, Object> badRec = new LinkedHashMap<>();
            badRec.put("id", 100);
            badRec.put("null_obj", null);
            List<MessageEntity> rtBatch = new ArrayList<>();
            rtBatch.add(insertMessage("t_rt_err", badRec));
            rtBatch.add(insertMessage("t_rt_err", new LinkedHashMap<>(Map.of("id", 101))));

            List<MessageEntity> returnedRtBatch = rtProcessor.process(rtBatch);
            assertNotNull(rtError.get(), errCase.getKey() + " 应触发 jobError 回调");
            assertNull(returnedRtBatch.get(0).getAfter().get("calc_out"),
                    errCase.getKey() + " 失败记录未产出 calc_out，处于未计算脏态");

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14169",
                    "FieldDataFlowProcessor.java:L298-L314 捕获运行期 " + errCase.getKey() + " 后仍返回脏 batch 泄漏下游",
                    "TAP-14169",
                    () -> assertTrue(returnedRtBatch.isEmpty(),
                            "TAP-14169: 运行期 " + errCase.getKey() + " 后不应向下游返回未计算脏记录 batch，实际大小=" + returnedRtBatch.size()));
        }

        // Part C: 真实 Engine Fake-PDK 运行期异常端到端验证脏记录是否泄漏到目标
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("fc_err_leak");
            String table = pair.table();
            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            pair.source().seedBatchRow(table, row(1, "boom"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fc-runtime-err",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addFieldCalc("fc-err", List.of(script("s-err", "calc_err", "undefinedSymbolRef + 1")))
                    .build();
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);

            TaskFixture.prepareCustom(
                    h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, fields))));
            String taskId = h.runtime().submitTask(task);
            h.runtime().awaitTaskStatus(taskId, 45, TaskDto.STATUS_ERROR, TaskDto.STATUS_STOP, "stopped");
            assertEquals(0L, pair.target().targetRowCount(table),
                    "表达式运行期报错中止任务后目标表不应写入未计算脏记录");
        }
    }

    @Test
    @DisplayName("ENG-09.6-006: 嵌套路径、TapList 数组元素计算与 mergeSchema 输出 Schema 校验并锁定 TAP-14143/TAP-14170/TAP-14171")
    void shouldHandleNestedPathTapListAndOutputSchemaPropagation() throws Exception {
        // Part A: 嵌套路径 profile.full_name 写回扁平化（复用既有缺陷单 TAP-14143）
        FieldDataFlowProcessor nestedProc = initDirectProcessor(
                List.of(fieldScript("profile.full_name", "record.first + '_' + record.last")),
                Collections.emptyList(),
                null);
        Map<String, Object> nestedRec = new LinkedHashMap<>();
        nestedRec.put("id", 1);
        nestedRec.put("first", "Ada");
        nestedRec.put("last", "Lovelace");
        Map<String, Object> profile = new LinkedHashMap<>();
        profile.put("tier", "vip");
        nestedRec.put("profile", profile);

        MessageEntity nestedOut = nestedProc.process(insertMessage("t_nested", nestedRec));
        Map<String, Object> afterNested = nestedOut.getAfter();
        ItAssertions.expectKnownDefectAssertion(
                "TAP-14143",
                "MapUtilV2.java:L177-L202 putValueInMap 传入未转义 '.' 执行 key.split('.') 导致嵌套路径 profile.full_name 扁平化为顶层字面量键",
                "TAP-14143",
                () -> {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> outProfile = (Map<String, Object>) afterNested.get("profile");
                    assertNotNull(outProfile, "TAP-14143: profile 嵌套对象应保留");
                    assertEquals("Ada_Lovelace", outProfile.get("full_name"),
                            "TAP-14143: 嵌套字段 profile.full_name 应写入 profile 子对象而非顶层扁平键，实际 keys=" + afterNested.keySet());
                    assertFalse(afterNested.containsKey("profile.full_name"),
                            "TAP-14143: 顶层 Map 不应出现带点扁平键 'profile.full_name'");
                });

        // Part B: TapList 数组逐元素计算忽略元素值 o（锁定 TAP-14170）
        // 当 originRecord 包含对象数组 items:[{price:10},{price:20}] 且脚本目标为 items.price 时，
        // MapUtilV2.getValueByKeyV2 返回 TapList，进入 FieldDataFlowProcessor.java:L272-L289 分支；
        // 但 lambda o -> ScriptUtil.invokeScript(..., finalMessage, ...) 完全忽略元素值 o，导致逐元素计算失效。
        FieldDataFlowProcessor listProc = initDirectProcessor(
                List.of(fieldScript("items.price", "record.price * 2")),
                Collections.emptyList(),
                null);
        Map<String, Object> listRec = new LinkedHashMap<>();
        listRec.put("id", 2);
        List<Map<String, Object>> items = new ArrayList<>();
        items.add(new LinkedHashMap<>(Map.of("sku", "A", "price", 10)));
        items.add(new LinkedHashMap<>(Map.of("sku", "B", "price", 20)));
        listRec.put("items", items);

        MessageEntity listOut = listProc.process(insertMessage("t_list", listRec));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> outItems = (List<Map<String, Object>>) listOut.getAfter().get("items");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14170",
                "FieldDataFlowProcessor.java:L272-L289 TapList 分支 lambda 忽略数组元素 o 反复对整条 finalMessage 求值",
                "TAP-14170",
                () -> {
                    assertNotNull(outItems, "TAP-14170: items 数组应保留");
                    assertEquals(2, outItems.size());
                    assertEquals(20, asInt(outItems.get(0).get("price")),
                            "TAP-14170: items[0].price 应按元素 o=10 计算为 20，实际=" + outItems.get(0).get("price"));
                    assertEquals(40, asInt(outItems.get(1).get("price")),
                            "TAP-14170: items[1].price 应按元素 o=20 计算为 40，实际=" + outItems.get(1).get("price"));
                });

        // Part C: FieldCalcProcessorNode.mergeSchema 忽略 scripts 致新增计算列缺失于输出 Schema（锁定 TAP-14171）
        FieldCalcProcessorNode calcNode = new FieldCalcProcessorNode();
        calcNode.setId("fc-schema");
        calcNode.setName("fc-schema");
        calcNode.setScripts(List.of(
                script("s-new", "computed_total", "record.price * record.qty"),
                script("s-ovw", "price", "record.price + 1")
        ));

        Schema inputSchema = new Schema();
        inputSchema.setName("orders");
        inputSchema.setOriginalName("orders");
        Field idField = new Field();
        idField.setFieldName("id");
        idField.setOriginalFieldName("id");
        idField.setDataType("INT32");
        Field priceField = new Field();
        priceField.setFieldName("price");
        priceField.setOriginalFieldName("price");
        priceField.setDataType("INT32");
        Field qtyField = new Field();
        qtyField.setFieldName("qty");
        qtyField.setOriginalFieldName("qty");
        qtyField.setDataType("INT32");
        inputSchema.setFields(new ArrayList<>(List.of(idField, priceField, qtyField)));

        Schema outputSchema = calcNode.mergeSchema(List.of(inputSchema), inputSchema, new DAG.Options());
        assertNotNull(outputSchema);
        assertTrue(outputSchema.getFields().stream().anyMatch(f -> "price".equals(f.getFieldName())),
                "原有字段 price 应保留在输出 Schema 中");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14171",
                "FieldCalcProcessorNode.java:L21-L57 未重写 mergeSchema 且父类 FieldProcessorNode.java:L58-L92 仅遍历 operations 忽略 scripts",
                "TAP-14171",
                () -> assertTrue(
                        outputSchema.getFields().stream().anyMatch(f -> "computed_total".equals(f.getFieldName())),
                        "TAP-14171: mergeSchema 输出 Schema 应包含通过 scripts 新增的计算列 'computed_total'"));
    }

    private static FieldProcessorNode.Script script(String id, String field, String expr) {
        FieldProcessorNode.Script s = new FieldProcessorNode.Script();
        s.setId(id);
        s.setField(field);
        s.setScript(expr);
        s.setScriptType("js");
        return s;
    }

    private static FieldScript fieldScript(String field, String expr) {
        FieldScript s = new FieldScript();
        s.setField(field);
        s.setScript(expr);
        s.setScriptType("js");
        return s;
    }

    private static FieldDataFlowProcessor initDirectProcessor(
            List<FieldScript> scripts,
            List<JavaScriptFunctions> functions,
            AtomicReference<Throwable> errorSink) throws Exception {
        FieldDataFlowProcessor processor = new FieldDataFlowProcessor();
        Stage stage = new Stage();
        stage.setOperations(new ArrayList<>());
        stage.setScripts(new ArrayList<>(scripts));

        Job job = new Job();
        job.setStatus(ConnectorConstant.RUNNING);
        job.setStopOnError(true);
        if (errorSink != null) {
            job.setJobErrorNotifier((err, msg) -> errorSink.set(err));
        }

        ProcessorContext ctx = new ProcessorContext(null, null, job, null, functions, null, null);
        processor.initialize(ctx, stage);
        return processor;
    }

    private static MessageEntity insertMessage(String table, Map<String, Object> after) {
        MessageEntity msg = new MessageEntity();
        msg.setOp(ConnectorConstant.MESSAGE_OPERATION_INSERT);
        msg.setTableName(table);
        msg.setAfter(after);
        return msg;
    }

    private static void registerOrderTable(EngineFeatureHarness.FakePdkPair pair, String tableName) {
        TapTable table = new TapTable(tableName);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().maxValue(BigDecimal.valueOf(Integer.MAX_VALUE))
                        .minValue(BigDecimal.valueOf(Integer.MIN_VALUE)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        TapField name = new TapField("name", "VARCHAR").tapType(new TapString().bytes(255L)).nullable(true);
        TapField price = new TapField("price", "INT")
                .tapType(new TapNumber().maxValue(BigDecimal.valueOf(Integer.MAX_VALUE))
                        .minValue(BigDecimal.valueOf(Integer.MIN_VALUE)))
                .nullable(true);
        TapField qty = new TapField("qty", "INT")
                .tapType(new TapNumber().maxValue(BigDecimal.valueOf(Integer.MAX_VALUE))
                        .minValue(BigDecimal.valueOf(Integer.MIN_VALUE)))
                .nullable(true);
        table.add(id);
        table.add(name);
        table.add(price);
        table.add(qty);
        pair.source().withTable(table);
        pair.target().withTable(table);
    }

    private static List<Field> orderTableFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "VARCHAR", "{\"type\":10}", false, 2);
        Field price = TaskFixture.field("price", "INT", "{\"type\":8}", false, 3);
        Field qty = TaskFixture.field("qty", "INT", "{\"type\":8}", false, 4);
        return List.of(id, name, price, qty);
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static Map<String, Object> orderRow(int id, String name, int price, int qty) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        m.put("price", price);
        m.put("qty", qty);
        return m;
    }

    private static int asInt(Object v) {
        assertNotNull(v, "数值不应为 null");
        if (v instanceof Number n) {
            return n.intValue();
        }
        return Integer.parseInt(String.valueOf(v));
    }

    private static double asDouble(Object v) {
        assertNotNull(v, "浮点数值不应为 null");
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        return Double.parseDouble(String.valueOf(v));
    }
}
