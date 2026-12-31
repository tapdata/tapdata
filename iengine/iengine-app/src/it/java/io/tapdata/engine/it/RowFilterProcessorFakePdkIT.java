package io.tapdata.engine.it;

import com.tapdata.entity.Job;
import com.tapdata.entity.MessageEntity;
import com.tapdata.entity.dataflow.Stage;
import com.tapdata.processor.constant.JSEngineEnum;
import com.tapdata.processor.dataflow.ProcessorContext;
import com.tapdata.processor.dataflow.RowFilterProcessor;
import com.tapdata.processor.error.RowFilterProcessorExCode_24;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.util.PdkUtil;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.10（{@code ROW_FILTER_PROCESSOR}）Fake-PDK 零外库集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09-03}：{@code retain} / {@code discard} 双模式精确过滤及模型外字段与 {@code null} 安全评估不 NPE；</li>
 *   <li>{@code ENG-09-10-02}：单条件与复合 JS 表达式组合过滤在全量及增量插入链路保持一致；</li>
 *   <li>{@code ENG-09-10-03}：CDC 更新跨过滤边界转删除/插入语义校验并锁定 {@code HazelcastProcessorNode} 克隆类型缺陷；</li>
 *   <li>{@code ENG-09-10-04}：CDC 过滤转 {@code COMMIT_OFFSET} 推进 {@code streamOffset}，并锁定 {@code referenceTime==null}
 *       跳过位点及非法 {@code action} / 运行期 JS 异常回退原消息缺陷。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#182}.</p>
 */
@Tag("engine-l1-lite")
@EngineFakePdk
class RowFilterProcessorFakePdkIT {

    @Test
    @DisplayName("ENG-09-03: retain/discard 双模式精确过滤及模型外字段与 null 安全评估不 NPE")
    void shouldFilterRetainDiscardAndHandleNullOrMissingFields() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            // 1. retain 模式：允许模型外字段 (record.non_existent_col) 与 null 字段安全求值不 NPE
            EngineFeatureHarness.FakePdkPair retainPair = h.fakePdkToFakePdk("rf_retain");
            String retainTable = retainPair.table();
            retainPair.source()
                    .seedBatchRow(retainTable, row(1, "keep_alice"))
                    .seedBatchRow(retainTable, row(2, null))
                    .seedBatchRow(retainTable, row(3, "drop_bob"));

            TaskDto retainTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-retain-null",
                            retainPair.sourceSpec().id, retainTable,
                            retainPair.targetSpec().id, retainTable)
                    .addRowFilter("rf-retain", "retain",
                            "record.non_existent_col == null && record.name != null && record.name.indexOf('keep_') === 0")
                    .build();

            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String retainTaskId = h.prepareAndStartCdc(retainPair, retainTask, fields);

            retainPair.target().awaitTargetRowCount(retainTable, 1, Duration.ofSeconds(30));
            assertEquals("keep_alice", retainPair.target().targetRow(retainTable, 1).get("name"));
            assertNull(retainPair.target().targetRow(retainTable, 2), "name=null 应安全求值为 false 并滤除");
            assertNull(retainPair.target().targetRow(retainTable, 3), "不匹配前缀的记录应滤除");

            // CDC 写入 null、模型外字段与匹配哨兵行，验证不 NPE 且精准路由
            retainPair.source()
                    .emitInsert(retainTable, row(4, null))
                    .emitInsert(retainTable, row(5, "keep_cdc"));
            retainPair.target().awaitTargetRowValue(retainTable, 5, "name", "keep_cdc", Duration.ofSeconds(30));
            assertEquals(2L, retainPair.target().targetRowCount(retainTable), "retain 模式目标应精确保留 2 行");
            assertNull(retainPair.target().targetRow(retainTable, 4));
            h.stopCleanly(retainTaskId);

            // 2. discard 模式：命中条件丢弃，未命中（含 null 与模型外字段安全评估）保留
            EngineFeatureHarness.FakePdkPair discardPair = h.fakePdkToFakePdk("rf_discard");
            String discardTable = discardPair.table();
            discardPair.source()
                    .seedBatchRow(discardTable, row(10, "drop_me"))
                    .seedBatchRow(discardTable, row(11, null))
                    .seedBatchRow(discardTable, row(12, "keep_me"));

            TaskDto discardTask = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-discard-null",
                            discardPair.sourceSpec().id, discardTable,
                            discardPair.targetSpec().id, discardTable)
                    .addRowFilter("rf-discard", "discard",
                            "record.missing_flag === 'YES' || record.name === 'drop_me'")
                    .build();

            String discardTaskId = h.prepareAndStartCdc(discardPair, discardTask, fields);

            discardPair.target().awaitTargetRowCount(discardTable, 2, Duration.ofSeconds(30));
            assertNull(discardPair.target().targetRow(discardTable, 10), "discard 命中行 id=10 应丢弃");
            assertNotNull(discardPair.target().targetRow(discardTable, 11), "name=null 未命中 discard 应保留");
            assertNull(discardPair.target().targetRow(discardTable, 11).get("name"));
            assertEquals("keep_me", discardPair.target().targetRow(discardTable, 12).get("name"));

            discardPair.source()
                    .emitInsert(discardTable, row(13, "drop_me"))
                    .emitInsert(discardTable, row(14, "keep_cdc"));
            discardPair.target().awaitTargetRowValue(discardTable, 14, "name", "keep_cdc", Duration.ofSeconds(30));
            assertEquals(3L, discardPair.target().targetRowCount(discardTable), "discard 模式目标应精确保留 3 行");
            assertNull(discardPair.target().targetRow(discardTable, 13));
            h.stopCleanly(discardTaskId);
        }
    }

    @Test
    @DisplayName("ENG-09-10-02: 单条件与复合 JS 表达式组合过滤在全量及增量插入链路保持一致")
    void shouldEvaluateCompoundJsExpressionsAcrossBatchAndCdcInsert() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("rf_compound");
            String table = pair.table();
            registerRichTable(pair, table);
            List<Field> richFields = richTableFields();

            pair.source()
                    .seedBatchRow(table, richRow(1, "vip_a", "ACTIVE", 50))
                    .seedBatchRow(table, richRow(2, "std_b", "ACTIVE", 200))
                    .seedBatchRow(table, richRow(3, "std_c", "ACTIVE", 80))
                    .seedBatchRow(table, richRow(4, "vip_d", "DISABLED", 500));

            // 复合表达式：非 DISABLED 且 (amount >= 100 || name 以 vip_ 开头)
            String expr = "record.status !== 'DISABLED' && (record.amount >= 100 || (record.name != null && record.name.startsWith('vip_')))";
            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-compound-expr",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addRowFilter("rf-compound", "retain", expr)
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, richFields);

            // 全量应保留 id=1 (vip_a + ACTIVE) 与 id=2 (amount=200 + ACTIVE)，滤除 id=3 与 id=4
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            assertEquals("vip_a", pair.target().targetRow(table, 1).get("name"));
            assertEquals("std_b", pair.target().targetRow(table, 2).get("name"));
            assertNull(pair.target().targetRow(table, 3));
            assertNull(pair.target().targetRow(table, 4));

            // 增量插入同样组合，验证全量与增量求值语义 100% 一致
            pair.source()
                    .emitInsert(table, richRow(5, "std_drop", "ACTIVE", 99))
                    .emitInsert(table, richRow(6, "vip_disabled", "DISABLED", 999))
                    .emitInsert(table, richRow(7, "std_pass", "ACTIVE", 100))
                    .emitInsert(table, richRow(8, "vip_pass", "PENDING", 10));

            pair.target().awaitTargetRowValue(table, 7, "name", "std_pass", Duration.ofSeconds(30));
            pair.target().awaitTargetRowValue(table, 8, "name", "vip_pass", Duration.ofSeconds(30));
            assertEquals(4L, pair.target().targetRowCount(table), "复合表达式全量+增量应精确保留 4 行 (1,2,7,8)");
            assertNull(pair.target().targetRow(table, 5));
            assertNull(pair.target().targetRow(table, 6));

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09-10-03: CDC 更新跨过滤边界转为删除与插入语义校验并锁定 HazelcastProcessorNode 克隆类型缺陷")
    void shouldConvertCdcUpdateAcrossFilterBoundaryToDeleteAndInsert() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("rf_upd_boundary");
            String table = pair.table();
            registerRichTable(pair, table);
            List<Field> richFields = richTableFields();

            // 初始：id=1 满足(amount=200)、id=2 不满足(amount=50)、id=3 满足(amount=300)
            pair.source()
                    .seedBatchRow(table, richRow(1, "row1", "ACTIVE", 200))
                    .seedBatchRow(table, richRow(2, "row2", "ACTIVE", 50))
                    .seedBatchRow(table, richRow(3, "row3", "ACTIVE", 300));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-update-boundary",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addRowFilter("rf-upd", "retain", "record.amount >= 100")
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, richFields);

            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            assertNotNull(pair.target().targetRow(table, 1));
            assertNull(pair.target().targetRow(table, 2));
            assertNotNull(pair.target().targetRow(table, 3));

            // 1. 边界内更新（before 满足 & after 满足）正常更新目标行
            pair.source().emitUpdate(table,
                    richRow(3, "row3", "ACTIVE", 300),
                    richRow(3, "row3_updated", "ACTIVE", 350));
            pair.target().awaitTargetRowValue(table, 3, "name", "row3_updated", Duration.ofSeconds(30));

            // 2. 边界外更新（before 不满足 & after 不满足）保持过滤，不落目标
            pair.source().emitUpdate(table,
                    richRow(99, "out_v1", "ACTIVE", 10),
                    richRow(99, "out_v2", "ACTIVE", 20));

            // 3. 跨边界更新 A：id=1 从满足(200) -> 不满足(10)，预期转 TapDeleteRecordEvent 删除目标存量行 id=1
            pair.source().emitUpdate(table,
                    richRow(1, "row1", "ACTIVE", 200),
                    richRow(1, "row1_drop", "ACTIVE", 10));

            // 4. 跨边界更新 B：id=2 从不满足(50) -> 满足(250)，预期转 TapInsertRecordEvent 写入目标行 id=2
            pair.source().emitUpdate(table,
                    richRow(2, "row2", "ACTIVE", 50),
                    richRow(2, "row2_enter", "ACTIVE", 250));

            // 5. 末尾哨兵行 id=4 确保上述全部 CDC 事件均已流过 RowFilter 与目标写节点
            pair.source().emitInsert(table, richRow(4, "sentinel", "ACTIVE", 500));
            pair.target().awaitTargetRowValue(table, 4, "name", "sentinel", Duration.ofSeconds(30));
            assertNull(pair.target().targetRow(table, 99), "边界外更新 id=99 不应落入目标");

            // 锁定已证实生产缺陷：HazelcastProcessorNode.java:L142-L151 始终 cloneTapRecordEvent(TapUpdateRecordEvent)，
            // 忽略 processedMessage.getOp() ("d"/"i")，导致 id=1 下游收到 after=null 的 TapUpdateRecordEvent 而未被删除，
            // 且 id=2 下游收到 TapUpdateRecordEvent 而非 TapInsertRecordEvent。
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#182/ENG-DEF-RF-01",
                    "HazelcastProcessorNode.java:L142-L151 忽略 processedMessage.getOp() 导致更新跨边界转 TapDeleteRecordEvent/TapInsertRecordEvent 失效",
                    "ENG-DEF-RF-01",
                    () -> {
                        assertNull(pair.target().targetRow(table, 1),
                                "ENG-DEF-RF-01: id=1 更新后不再满足过滤条件，应被转为 TapDeleteRecordEvent 删除目标存量行");
                        boolean sawDeleteForId1 = pair.target().writtenRecords().stream()
                                .filter(TapDeleteRecordEvent.class::isInstance)
                                .map(TapDeleteRecordEvent.class::cast)
                                .anyMatch(e -> e.getBefore() != null && "1".equals(String.valueOf(e.getBefore().get("id"))));
                        assertTrue(sawDeleteForId1,
                                "ENG-DEF-RF-01: 下游目标应收到针对 id=1 的 TapDeleteRecordEvent");
                        boolean sawInsertForId2 = pair.target().writtenRecords().stream()
                                .filter(TapInsertRecordEvent.class::isInstance)
                                .map(TapInsertRecordEvent.class::cast)
                                .anyMatch(e -> e.getAfter() != null && "2".equals(String.valueOf(e.getAfter().get("id"))));
                        assertTrue(sawInsertForId2,
                                "ENG-DEF-RF-01: 下游目标应收到针对 id=2 的 TapInsertRecordEvent");
                    });

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09-10-04: CDC 过滤转 COMMIT_OFFSET 推进 streamOffset 并锁定 referenceTime 为空与非法表达式缺陷")
    void shouldAdvanceOffsetOnCommitOffsetAndLockNullReferenceTimeAndInvalidExprDefects() throws Exception {
        // Part A: 真实引擎验证 COMMIT_OFFSET 推进 streamOffset 与 referenceTime == null 跳过位点缺陷
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("rf_offset");
            String table = pair.table();

            pair.source().seedBatchRow(table, row(1, "pass_init"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-rf-commit-offset",
                            pair.sourceSpec().id, table,
                            pair.targetSpec().id, table)
                    .addRowFilter("rf-offset", "retain", "record.name != null && record.name.startsWith('pass_')")
                    .build();

            List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
            String taskId = h.prepareAndStartCdc(pair, task, fields);

            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));

            // 先发一条正常通过的 CDC 事件，建立基线 streamOffset (seq=1)
            pair.source().emitInsert(table, row(2, "pass_baseline"));
            pair.target().awaitTargetRowValue(table, 2, "name", "pass_baseline", Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> extractMaxStreamSeq(h.tm().getSyncProgressHistory(taskId)) >= 1L,
                    "基线 CDC 事件后 syncProgress.streamOffset.seq 应达到 >= 1");
            long baselineSeq = extractMaxStreamSeq(h.tm().getSyncProgressHistory(taskId));

            // 1. 连续注入 3 条被过滤的 CDC 事件（referenceTime != null），目标行不变
            // 实测证实生产缺陷：HazelcastProcessorNode.java:L132-L141 仅对原 TapdataEvent 调用 setTapEvent(new HeartbeatEvent())
            // 而未构造 TapdataHeartbeatEvent，导致 HazelcastTargetPdkBaseNode.java:L1415/L1549 走 else 分支打印
            // "Tap event type does not supported: class io.tapdata.entity.event.control.HeartbeatEvent, will ignore it" 并跳过推进 streamOffset。
            pair.source()
                    .emitInsert(table, row(101, "drop_1"))
                    .emitInsert(table, row(102, "drop_2"))
                    .emitInsert(table, row(103, "drop_3"));

            long expectedAfterFiltered = baselineSeq + 3L;
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#182/ENG-DEF-RF-02",
                    "HazelcastProcessorNode.java:L132-L141 将 COMMIT_OFFSET 仅 setTapEvent(HeartbeatEvent) 未构造 TapdataHeartbeatEvent，下游 HazelcastTargetPdkBaseNode:L1415/L1549 忽略并跳过推进 streamOffset",
                    "ENG-DEF-RF-02",
                    () -> ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(200),
                            () -> extractMaxStreamSeq(h.tm().getSyncProgressHistory(taskId)) >= expectedAfterFiltered,
                            "ENG-DEF-RF-02: 连续 3 条被过滤 CDC 事件经 COMMIT_OFFSET 后 streamOffset.seq 应推进至 >= " + expectedAfterFiltered
                                    + "，当前=" + extractMaxStreamSeq(h.tm().getSyncProgressHistory(taskId))));
            assertEquals(2L, pair.target().targetRowCount(table), "被过滤事件不应写入目标表");

            // 对照验证：发一条后续正常通过事件，证明链路存活且正常事件恢复推进 streamOffset 至 seq >= baselineSeq + 4 (1 baseline + 3 filtered + 1 pass = 5)
            pair.source().emitInsert(table, row(3, "pass_after_filtered"));
            pair.target().awaitTargetRowValue(table, 3, "name", "pass_after_filtered", Duration.ofSeconds(30));
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> extractMaxStreamSeq(h.tm().getSyncProgressHistory(taskId)) >= baselineSeq + 4L,
                    "后续正常事件应恢复推进 streamOffset 至 >= " + (baselineSeq + 4L));

            h.stopCleanly(taskId);
        }

        // Part A2: 锁定 HazelcastProcessorNode.java:L137-L139 在 referenceTime == null 时直接 continue 跳过 COMMIT_OFFSET 转 HeartbeatEvent
        RowFilterProcessor filterForNullRef = new RowFilterProcessor();
        Stage nullRefStage = new Stage();
        nullRefStage.setAction("retain");
        nullRefStage.setExpression("record.name === 'pass'");
        nullRefStage.setJsEngineName(JSEngineEnum.GRAALVM_JS.getEngineName());
        filterForNullRef.initialize(new ProcessorContext(null, null, new Job(), null, null, null, null), nullRefStage);

        io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorNode procNode =
                org.mockito.Mockito.mock(
                        io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorNode.class,
                        org.mockito.Mockito.CALLS_REAL_METHODS);
        org.springframework.test.util.ReflectionTestUtils.setField(procNode, "dataFlowProcessor", filterForNullRef);

        TapInsertRecordEvent nullRefEvent = TapInsertRecordEvent.create()
                .table("t_null_ref")
                .after(row(104, "drop_null_ref_time"));
        nullRefEvent.setReferenceTime(null);
        com.tapdata.entity.TapdataEvent nullRefTapdataEvent = new com.tapdata.entity.TapdataEvent();
        nullRefTapdataEvent.setTapEvent(nullRefEvent);
        nullRefTapdataEvent.setStreamOffset(Map.of("seq", 99L));

        AtomicReference<com.tapdata.entity.TapdataEvent> emittedNullRef = new AtomicReference<>();
        java.util.function.BiConsumer<com.tapdata.entity.TapdataEvent, io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorBaseNode.ProcessResult> captureConsumer =
                (ev, res) -> emittedNullRef.set(ev);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(procNode, "tryProcess", nullRefTapdataEvent, captureConsumer);

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#182/ENG-DEF-RF-02",
                "HazelcastProcessorNode.java:L137-L139 在 tapRecordEvent.getReferenceTime()==null 时直接 continue 跳过 COMMIT_OFFSET 转 HeartbeatEvent",
                "ENG-DEF-RF-02",
                () -> assertNotNull(emittedNullRef.get(),
                        "ENG-DEF-RF-02: referenceTime==null 但携带 streamOffset 的过滤事件仍应发出位点推进事件，实际被 L137-L139 跳过"));

        // Part B: 锁定 RowFilterProcessor.java:L57 非法 action 打印 null 缺陷
        RowFilterProcessor invalidActionProcessor = new RowFilterProcessor();
        Stage badActionStage = new Stage();
        badActionStage.setAction("invalid_mode");
        badActionStage.setExpression("record.id > 0");
        badActionStage.setJsEngineName(JSEngineEnum.GRAALVM_JS.getEngineName());
        ProcessorContext minimalCtx = new ProcessorContext(null, null, new Job(), null, null, null, null);
        RuntimeException actionEx = assertThrows(RuntimeException.class,
                () -> invalidActionProcessor.initialize(minimalCtx, badActionStage));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#182/ENG-DEF-RF-03",
                "RowFilterProcessor.java:L57 非法 action 报错格式化了 null 变量 action 而非 stage.getAction()",
                "ENG-DEF-RF-03",
                () -> assertTrue(actionEx.getMessage() != null && actionEx.getMessage().contains("invalid_mode"),
                        "ENG-DEF-RF-03: 报错信息应包含非法 action 值 'invalid_mode'，实际=" + actionEx.getMessage()));

        // Part C: 锁定 RowFilterProcessor.java:L135-L142 捕获 JS 运行期异常调用 jobError 后仍返回原消息缺陷
        RowFilterProcessor jsErrorProcessor = new RowFilterProcessor();
        Stage jsErrorStage = new Stage();
        jsErrorStage.setAction("retain");
        jsErrorStage.setExpression("record.nested.missingProp > 0");
        jsErrorStage.setJsEngineName(JSEngineEnum.GRAALVM_JS.getEngineName());
        AtomicReference<Throwable> notifiedError = new AtomicReference<>();
        Job errorJob = new Job();
        errorJob.setStatus(com.tapdata.constant.ConnectorConstant.RUNNING);
        errorJob.setStopOnError(true);
        errorJob.setJobErrorNotifier((err, msg) -> notifiedError.set(err));
        ProcessorContext jsErrorCtx = new ProcessorContext(null, null, errorJob, null, null, null, null);
        jsErrorProcessor.initialize(jsErrorCtx, jsErrorStage);

        MessageEntity badMsg = new MessageEntity();
        badMsg.setOp("i");
        Map<String, Object> badAfter = new LinkedHashMap<>();
        badAfter.put("id", 500);
        badAfter.put("nested", null);
        badMsg.setAfter(badAfter);

        MessageEntity returned = jsErrorProcessor.process(badMsg);
        assertNotNull(notifiedError.get(), "JS 求值异常时应通过 jobErrorNotifier 上报错误");
        assertTrue(notifiedError.get() instanceof TapCodeException,
                "上报错误应为 TapCodeException，实际=" + notifiedError.get());
        assertEquals(RowFilterProcessorExCode_24.JAVA_SCRIPT_ERROR,
                ((TapCodeException) notifiedError.get()).getCode(),
                "上报错误码应为 RowFilterProcessorExCode_24.JAVA_SCRIPT_ERROR");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#182/ENG-DEF-RF-04",
                "RowFilterProcessor.java:L135-L142 捕获 JS 异常调用 jobError 后仍返回未过滤的原始 message",
                "ENG-DEF-RF-04",
                () -> assertNull(returned,
                        "ENG-DEF-RF-04: JS 表达式求值失败时不应将原始未过滤消息放行给下游，实际返回=" + returned));
    }

    private static void registerRichTable(EngineFeatureHarness.FakePdkPair pair, String tableName) {
        TapTable t = new TapTable(tableName);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        TapField name = new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
        TapField status = new TapField("status", "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
        TapField amount = new TapField("amount", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(-2147483648L))
                        .maxValue(BigDecimal.valueOf(2147483647L)))
                .nullable(true);
        t.add(id);
        t.add(name);
        t.add(status);
        t.add(amount);
        pair.source().withTable(t);
        pair.target().withTable(t);
    }

    private static List<Field> richTableFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field status = TaskFixture.field("status", "STRING", "{\"type\":10}", false, 3);
        Field amount = TaskFixture.field("amount", "INT", "{\"type\":8}", false, 4);
        return List.of(id, name, status, amount);
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static Map<String, Object> richRow(int id, String name, String status, Integer amount) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        m.put("status", status);
        m.put("amount", amount);
        return m;
    }

    private static long extractMaxStreamSeq(List<Map<String, Object>> history) {
        long max = 0L;
        if (history == null) {
            return max;
        }
        for (Map<String, Object> snapshot : history) {
            max = Math.max(max, findSeqRecursive(snapshot));
        }
        return max;
    }

    private static long findSeqRecursive(Object node) {
        if (node instanceof Map<?, ?> map) {
            long max = 0L;
            Object seq = map.get("seq");
            if (seq instanceof Number n) {
                max = Math.max(max, n.longValue());
            }
            for (Map.Entry<?, ?> e : map.entrySet()) {
                Object val = e.getValue();
                if (val instanceof Map<?, ?> || val instanceof List<?>) {
                    max = Math.max(max, findSeqRecursive(val));
                } else if (val instanceof String s) {
                    String trimmed = s.trim();
                    if (trimmed.startsWith(PdkUtil.ENCODE_PREFIX)) {
                        try {
                            String raw = StringUtils.removeStart(trimmed, PdkUtil.ENCODE_PREFIX).replace("\r\n", "");
                            Object decoded = InstanceFactory.instance(ObjectSerializable.class)
                                    .toObject(Base64.decodeBase64(raw));
                            max = Math.max(max, findSeqRecursive(decoded));
                        } catch (Exception ignored) {
                            // ignore non-decodable strings
                        }
                    } else if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
                        try {
                            Map<?, ?> parsed = JsonUtil.parseJsonUseJackson(trimmed, Map.class);
                            max = Math.max(max, findSeqRecursive(parsed));
                        } catch (Exception ignored) {
                            if (trimmed.contains("\"seq\"")) {
                                max = Math.max(max, parseSeqFromJsonString(trimmed));
                            }
                        }
                    } else if (trimmed.contains("\"seq\"")) {
                        max = Math.max(max, parseSeqFromJsonString(trimmed));
                    }
                }
            }
            return max;
        }
        if (node instanceof List<?> list) {
            long max = 0L;
            for (Object item : list) {
                max = Math.max(max, findSeqRecursive(item));
            }
            return max;
        }
        return 0L;
    }

    private static long parseSeqFromJsonString(String s) {
        int idx = s.indexOf("\"seq\"");
        if (idx < 0) {
            return 0L;
        }
        int colon = s.indexOf(':', idx);
        if (colon < 0) {
            return 0L;
        }
        int start = colon + 1;
        while (start < s.length() && !Character.isDigit(s.charAt(start))) {
            start++;
        }
        int end = start;
        while (end < s.length() && Character.isDigit(s.charAt(end))) {
            end++;
        }
        if (end > start) {
            try {
                return Long.parseLong(s.substring(start, end));
            } catch (NumberFormatException ignored) {
                return 0L;
            }
        }
        return 0L;
    }
}
