package io.tapdata.engine.it;

import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TapdataHeartbeatEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.customsql.CustomSqlAspectTask;
import io.tapdata.customsql.util.DateTimeUtil;
import io.tapdata.customsql.util.NumberUtil;
import io.tapdata.customsql.util.StringUtil;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@EngineFakePdk
@Tag("engine-l1-lite")
@DisplayName("ENG-03.5 增量流条件过滤与事件语义转换（Fake-PDK 零外库）")
class CustomSqlFilterFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-03.5-01 CustomSqlAspectTask 启用门控（仅 TableNode + isFilter=true + 非空 conditions 生效）")
    void eng03_5_01_shouldGateCustomSqlAspectByTableNodeIsFilterAndConditions() {
        CustomSqlAspectTask aspectTask = new CustomSqlAspectTask();

        // 1. DatabaseNode 不注册流式过滤消费器
        StreamReadFuncAspect dbAspect = startAspectForNode(new com.tapdata.tm.commons.dag.nodes.DatabaseNode());
        aspectTask.handleStreamReadFunc(dbAspect);
        assertTrue(dbAspect.getStreamingProcessCompleteConsumers() == null
                || dbAspect.getStreamingProcessCompleteConsumers().isEmpty(),
                "DatabaseNode 不应注册 streamingProcessCompleteConsumers");

        // 2. TableNode 但 isFilter=false 不注册
        TableNode disabledTable = new TableNode();
        disabledTable.setIsFilter(false);
        disabledTable.setConditions(List.of(op("score", 60, QueryOperator.GTE)));
        StreamReadFuncAspect disabledAspect = startAspectForNode(disabledTable);
        aspectTask.handleStreamReadFunc(disabledAspect);
        assertTrue(disabledAspect.getStreamingProcessCompleteConsumers() == null
                || disabledAspect.getStreamingProcessCompleteConsumers().isEmpty(),
                "isFilter=false 时不应注册流式过滤消费器");

        // 3. TableNode + isFilter=true 但 conditions 为空不注册
        TableNode emptyCondTable = new TableNode();
        emptyCondTable.setIsFilter(true);
        emptyCondTable.setConditions(Collections.emptyList());
        StreamReadFuncAspect emptyCondAspect = startAspectForNode(emptyCondTable);
        aspectTask.handleStreamReadFunc(emptyCondAspect);
        assertTrue(emptyCondAspect.getStreamingProcessCompleteConsumers() == null
                || emptyCondAspect.getStreamingProcessCompleteConsumers().isEmpty(),
                "conditions 为空时不应注册流式过滤消费器");

        // 4. 真引擎对照：isFilter=false 全放行 vs isFilter=true + 非空 conditions 拦截未命中记录
        EngineFeatureHarness.FakePdkPair passPair = harness.fakePdkToFakePdk("csf01_off");
        String passTable = passPair.table();
        configureScoreTable(passPair, passTable);
        TaskDto offTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-01-off",
                passPair.sourceSpec().id, passTable,
                passPair.targetSpec().id, passTable,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(offTask, false, List.of(op("score", 60, QueryOperator.GTE)));
        String offTaskId = harness.prepareAndStartCdc(passPair, offTask, scoreFields());
        try {
            passPair.source()
                    .emitInsert(passTable, scoreRow(1, 20, "low"))
                    .emitInsert(passTable, scoreRow(2, 80, "high"));
            passPair.target().awaitTargetRowCount(passTable, 2, Duration.ofSeconds(30));
            assertEquals(20, ((Number) passPair.target().targetRow(passTable, 1).get("score")).intValue());
        } finally {
            harness.stopCleanly(offTaskId);
        }

        EngineFeatureHarness.FakePdkPair onPair = harness.fakePdkToFakePdk("csf01_on");
        String onTable = onPair.table();
        configureScoreTable(onPair, onTable);
        TaskDto onTask = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-01-on",
                onPair.sourceSpec().id, onTable,
                onPair.targetSpec().id, onTable,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(onTask, true, List.of(op("score", 60, QueryOperator.GTE)));
        String onTaskId = harness.prepareAndStartCdc(onPair, onTask, scoreFields());
        try {
            onPair.source()
                    .emitInsert(onTable, scoreRow(1, 20, "low"))
                    .emitInsert(onTable, scoreRow(2, 80, "high"));
            onPair.target().awaitTargetRowValue(onTable, 2, "status", "high", Duration.ofSeconds(30));
            assertNull(onPair.target().targetRow(onTable, 1), "开启过滤后 score=20 应被拦截");
            assertEquals(1L, onPair.target().targetRowCount(onTable));
        } finally {
            harness.stopCleanly(onTaskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-02 INSERT 与 DELETE 多条件 AND 过滤与 before/after 正确取源")
    void eng03_5_02_shouldFilterInsertAndDeleteWithMultiConditionAndLogic() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf02_and");
        String table = pair.table();
        configureScoreTable(pair, table);
        pair.source()
                .seedBatchRow(table, scoreRow(10, 25, "active"))
                .seedBatchRow(table, scoreRow(11, 30, "active"));

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-02-and",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(
                op("score", 18, QueryOperator.GT),
                op("status", "active", 5)));

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));

            pair.source()
                    .emitInsert(table, scoreRow(1, 22, "active"))
                    .emitInsert(table, scoreRow(2, 22, "inactive"))
                    .emitInsert(table, scoreRow(3, 15, "active"))
                    .emitInsert(table, scoreRow(4, 10, "inactive"))
                    .emitDelete(table, scoreRow(10, 25, "active"))
                    .emitDelete(table, scoreRow(11, 10, "inactive"))
                    .emitInsert(table, scoreRow(99, 50, "active"));

            pair.target().awaitTargetRowValue(table, 99, "status", "active", Duration.ofSeconds(30));
            assertNotNull(pair.target().targetRow(table, 1), "双条件均满足的 INSERT 应放行");
            assertNull(pair.target().targetRow(table, 2), "status 不满足的 INSERT 应被过滤");
            assertNull(pair.target().targetRow(table, 3), "score 不满足的 INSERT 应被过滤");
            assertNull(pair.target().targetRow(table, 4), "双条件均不满足的 INSERT 应被过滤");
            assertNull(pair.target().targetRow(table, 10), "before 满足条件的 DELETE 应放行删除目标行");
            assertNotNull(pair.target().targetRow(table, 11), "before 不满足条件的 DELETE 应被拦截保留目标行");
            assertEquals(3L, pair.target().targetRowCount(table));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-03 UPDATE（含 before）完整四象限事件语义转换矩阵（T→T/F→F/F→T 转 I/T→F 转 D）")
    void eng03_5_03_shouldTransformUpdateWithBeforeAcrossFourQuadrants() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf03_quad");
        String table = pair.table();
        configureScoreTable(pair, table);
        pair.source()
                .seedBatchRow(table, scoreRow(1, 70, "ok"))
                .seedBatchRow(table, scoreRow(4, 80, "ok"));

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-03-quad",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 60, QueryOperator.GTE)));

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            int baselineWrites = pair.target().writtenRecords().size();

            pair.source()
                    .emitUpdate(table, scoreRow(1, 70, "ok"), scoreRow(1, 80, "tt"))
                    .emitUpdate(table, scoreRow(2, 40, "low"), scoreRow(2, 50, "ff"))
                    .emitUpdate(table, scoreRow(3, 50, "low"), scoreRow(3, 75, "ft"))
                    .emitUpdate(table, scoreRow(4, 80, "ok"), scoreRow(4, 30, "tf"))
                    .emitInsert(table, scoreRow(99, 99, "sentinel"));

            pair.target().awaitTargetRowValue(table, 99, "status", "sentinel", Duration.ofSeconds(30));

            assertEquals(80, ((Number) pair.target().targetRow(table, 1).get("score")).intValue());
            assertNull(pair.target().targetRow(table, 2), "F→F 应被过滤剔除");
            assertEquals(75, ((Number) pair.target().targetRow(table, 3).get("score")).intValue());
            assertNull(pair.target().targetRow(table, 4), "T→F 应转为 DELETE 清理目标行");

            List<TapRecordEvent> cdcWrites = pair.target().writtenRecords().subList(baselineWrites, pair.target().writtenRecords().size());
            TapRecordEvent ev1 = findLastEventForId(cdcWrites, 1);
            TapRecordEvent ev2 = findLastEventForId(cdcWrites, 2);
            TapRecordEvent ev3 = findLastEventForId(cdcWrites, 3);
            TapRecordEvent ev4 = findLastEventForId(cdcWrites, 4);

            assertInstanceOf(TapUpdateRecordEvent.class, ev1, "T→T 应保持 TapUpdateRecordEvent");
            assertNull(ev2, "F→F 不应下发任何写事件");
            assertInstanceOf(TapInsertRecordEvent.class, ev3, "F→T 应经 toInsertEvent 转为 TapInsertRecordEvent");
            assertEquals(table, ev3.getTableId());
            assertNotNull(ev3.getReferenceTime());
            assertInstanceOf(TapDeleteRecordEvent.class, ev4, "T→F 应经 toDeleteEvent 转为 TapDeleteRecordEvent");
            assertEquals(80, ((Number) ((TapDeleteRecordEvent) ev4).getBefore().get("score")).intValue(),
                    "T→F 转 DELETE 应保留原 before");
            assertEquals(table, ev4.getTableId());
            assertNotNull(ev4.getReferenceTime());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-04 UPDATE（无 before）强制语义转换（命中转 INSERT、未命中转 DELETE 并以 after 填 before）")
    void eng03_5_04_shouldTransformUpdateWithoutBeforeToInsertOrDelete() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf04_nobefore");
        String table = pair.table();
        configureScoreTable(pair, table);
        pair.source()
                .seedBatchRow(table, scoreRow(1, 75, "init"))
                .seedBatchRow(table, scoreRow(3, 85, "init"));

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-04-nobefore",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 60, QueryOperator.GTE)));

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            pair.target().awaitTargetRowCount(table, 2, Duration.ofSeconds(30));
            int baselineWrites = pair.target().writtenRecords().size();

            pair.source()
                    .emitUpdate(table, null, scoreRow(2, 90, "hit_null_before"))
                    .emitUpdate(table, null, scoreRow(1, 20, "miss_null_before"))
                    .emitUpdate(table, Collections.emptyMap(), scoreRow(3, 15, "miss_empty_before"))
                    .emitInsert(table, scoreRow(99, 99, "sentinel"));

            pair.target().awaitTargetRowValue(table, 99, "status", "sentinel", Duration.ofSeconds(30));

            assertEquals(90, ((Number) pair.target().targetRow(table, 2).get("score")).intValue());
            assertNull(pair.target().targetRow(table, 1), "before=null 且 after 未命中应转 DELETE 清理目标行 id=1");
            assertNull(pair.target().targetRow(table, 3), "before=emptyMap 且 after 未命中应转 DELETE 清理目标行 id=3");

            List<TapRecordEvent> cdcWrites = pair.target().writtenRecords().subList(baselineWrites, pair.target().writtenRecords().size());
            TapRecordEvent ev2 = findLastEventForId(cdcWrites, 2);
            TapRecordEvent ev1 = findLastEventForId(cdcWrites, 1);
            TapRecordEvent ev3 = findLastEventForId(cdcWrites, 3);

            assertInstanceOf(TapInsertRecordEvent.class, ev2);
            assertInstanceOf(TapDeleteRecordEvent.class, ev1);
            assertEquals(20, ((Number) ((TapDeleteRecordEvent) ev1).getBefore().get("score")).intValue(),
                    "无 before 未命中转 DELETE 应以 after 填充 before");
            assertInstanceOf(TapDeleteRecordEvent.class, ev3);
            assertEquals(15, ((Number) ((TapDeleteRecordEvent) ev3).getBefore().get("score")).intValue());
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-05 NumberUtil 严格小于 LT(<) 三点边界等值放行缺陷回归（9/10/11 对 <10）及五操作符边界校验")
    void eng03_5_05_shouldExposeNumberUtilLtEqualityLeakAndVerifyOtherOperators() {
        // 其余四操作符 GT / GTE / LTE / EQL 数学语义硬断言
        assertFalse(NumberUtil.compare(op("score", 10, QueryOperator.GT), 9));
        assertFalse(NumberUtil.compare(op("score", 10, QueryOperator.GT), 10));
        assertTrue(NumberUtil.compare(op("score", 10, QueryOperator.GT), 11));

        assertFalse(NumberUtil.compare(op("score", 10, QueryOperator.GTE), 9));
        assertTrue(NumberUtil.compare(op("score", 10, QueryOperator.GTE), 10));
        assertTrue(NumberUtil.compare(op("score", 10, QueryOperator.GTE), 11));

        assertTrue(NumberUtil.compare(op("score", 10, QueryOperator.LTE), 9));
        assertTrue(NumberUtil.compare(op("score", 10, QueryOperator.LTE), 10));
        assertFalse(NumberUtil.compare(op("score", 10, QueryOperator.LTE), 11));

        assertFalse(NumberUtil.compare(op("score", 10, 5), 9));
        assertTrue(NumberUtil.compare(op("score", 10, 5), 10));
        assertFalse(NumberUtil.compare(op("score", 10, 5), 11));

        // 真实引擎端到端验证 score < 10 三点边界（9/10/11）
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf05_lt");
        String table = pair.table();
        configureScoreTable(pair, table);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-05-lt",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 10, QueryOperator.LT)));

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            pair.source()
                    .emitInsert(table, scoreRow(1, 9, "lt9"))
                    .emitInsert(table, scoreRow(2, 10, "eq10"))
                    .emitInsert(table, scoreRow(3, 11, "gt11"))
                    .emitInsert(table, scoreRow(99, 1, "sentinel"));

            pair.target().awaitTargetRowValue(table, 99, "status", "sentinel", Duration.ofSeconds(30));
            assertNotNull(pair.target().targetRow(table, 1), "9 < 10 应放行");
            assertNull(pair.target().targetRow(table, 3), "11 < 10 应被拦截");

            Map<String, Object> eq10Row = pair.target().targetRow(table, 2);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#126/ENG-DEF-57",
                    "NumberUtil:34 compareResult < 1 导致严格小于 < 10 放行等值 10",
                    "score=10",
                    () -> assertNull(eq10Row, "条件 score < 10 严禁放行等值 score=10，实际落库=" + eq10Row));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-06 NumberUtil LT(<) 等值跨界 UPDATE（10→11/11→10/9→10 对 <10）I/D 误转回归")
    void eng03_5_06_shouldExposeNumberUtilLtBoundaryCrossingUpdateConversionBug() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf06_lt_upd");
        String table = pair.table();
        configureScoreTable(pair, table);
        pair.source().seedBatchRow(table, scoreRow(1, 9, "init_lt10"));

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-06-lt-upd",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 10, QueryOperator.LT)));

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            pair.target().awaitTargetRowCount(table, 1, Duration.ofSeconds(30));
            int baselineWrites = pair.target().writtenRecords().size();

            pair.source()
                    .emitUpdate(table, scoreRow(2, 10, "b10"), scoreRow(2, 11, "a11"))
                    .emitUpdate(table, scoreRow(3, 11, "b11"), scoreRow(3, 10, "a10"))
                    .emitUpdate(table, scoreRow(1, 9, "b9"), scoreRow(1, 10, "a10"))
                    .emitInsert(table, scoreRow(99, 5, "sentinel"));

            pair.target().awaitTargetRowValue(table, 99, "status", "sentinel", Duration.ofSeconds(30));
            List<TapRecordEvent> cdcWrites = pair.target().writtenRecords().subList(baselineWrites, pair.target().writtenRecords().size());
            TapRecordEvent ev2 = findLastEventForId(cdcWrites, 2);
            Map<String, Object> row3 = pair.target().targetRow(table, 3);
            Map<String, Object> row1 = pair.target().targetRow(table, 1);

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#126/ENG-DEF-57",
                    "NumberUtil:34 等值误判致 <10 跨界 UPDATE（10→11 错转 D、11→10 错转 I、9→10 错保 U）",
                    "跨界",
                    () -> assertAll(
                            () -> assertNull(ev2, "[10→11] 跨界 UPDATE 应为 F→F 丢弃，不应错转 DELETE: " + ev2),
                            () -> assertNull(row3, "[11→10] 跨界 UPDATE 应为 F→F 丢弃，不应错转 INSERT 写脏行: " + row3),
                            () -> assertNull(row1, "[9→10] 跨界 UPDATE 应为 T→F 转 DELETE 删目标行，不应留脏值 10: " + row1)
                    ));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-03.5-07 记录空值字段安全判 false 拦截与真实入口 filterValue==null 触发 NumberUtil:15 NPE")
    void eng03_5_07_shouldBlockNullFieldValueAndExposeFilterValueNullNpe() {
        // 1. 真实引擎端到端：记录字段 score=null 时 CustomSqlAspectTask#compareValue:159 安全拦截判 false 不抛异常
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf07_null");
        String table = pair.table();
        configureScoreTable(pair, table);

        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-07-null",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 10, QueryOperator.GT)));

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            pair.source()
                    .emitInsert(table, scoreRow(1, null, "null_score"))
                    .emitInsert(table, scoreRow(2, 20, "valid_score"));

            pair.target().awaitTargetRowValue(table, 2, "status", "valid_score", Duration.ofSeconds(30));
            assertNull(pair.target().targetRow(table, 1), "记录条件字段为 null 时应安全过滤拦截");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "记录字段为 null 不应产生任务异常");
        } finally {
            harness.stopCleanly(taskId);
        }

        // 2. 真实入口 CustomSqlAspectTask#compareValue：TableNode.conditions 配置 value==null 且记录字段非空 Number 触发 NumberUtil:15 NPE
        CustomSqlAspectTask aspectTask = new CustomSqlAspectTask();
        TapTable tapTable = buildScoreTapTable("t_null_cond");
        TableNode tableNode = new TableNode();
        tableNode.setIsFilter(true);
        tableNode.setConditions(List.of(op("score", null, 5)));
        TapCodecsFilterManager codecs = TapCodecsFilterManager.create(TapCodecsRegistry.create());
        Map<String, Object> record = scoreRow(1, 10, "non_null");

        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#126/ENG-DEF-59",
                "NumberUtil:15 filterValue==null 在判空前调用 toString() 触发 NPE（注：记录侧 databaseValue==null 已被入口 L159 拦截）",
                NullPointerException.class,
                e -> e.getStackTrace().length > 0 && e.getStackTrace()[0].getClassName().endsWith("NumberUtil"),
                () -> assertFalse(aspectTask.compareValue(record, tapTable.getNameFieldMap(), tableNode, codecs)));
    }

    @Test
    @DisplayName("ENG-03.5-08a StringUtil 字典序与 LT 严格小于等值放行缺陷回归（独立锁 ENG-DEF-58）")
    void eng03_5_08_shouldVerifyStringUtilAndExposeLtEqualityBug() {
        // 1. StringUtil 常规操作符与双 null 比较
        assertTrue(StringUtil.compare(op("code", "b", QueryOperator.GT), "c"));
        assertFalse(StringUtil.compare(op("code", "b", QueryOperator.GT), "b"));
        assertTrue(StringUtil.compare(op("code", "b", QueryOperator.GTE), "b"));
        assertTrue(StringUtil.compare(op("code", "b", QueryOperator.LTE), "b"));
        assertTrue(StringUtil.compare(op("code", "b", 5), "b"));
        assertTrue(StringUtil.compare(op("code", null, 5), null));
        assertFalse(StringUtil.compare(op("code", null, 5), "b"));
        assertTrue(StringUtil.compare(op("code", "b", QueryOperator.LT), "a"));
        assertFalse(StringUtil.compare(op("code", "b", QueryOperator.LT), "c"));

        // 经真实入口 CustomSqlAspectTask 验证 StringUtil:37 < "b" 放行等值 "b" 的同源缺陷
        CustomSqlAspectTask aspectTask = new CustomSqlAspectTask();
        TapCodecsFilterManager codecs = TapCodecsFilterManager.create(TapCodecsRegistry.create());
        TapTable strTable = buildScoreTapTable("t_str");
        TableNode strNode = new TableNode();
        strNode.setIsFilter(true);
        strNode.setConditions(List.of(op("status", "b", QueryOperator.LT)));
        boolean eqStringResult = aspectTask.compareValue(scoreRow(1, 1, "b"), strTable.getNameFieldMap(), strNode, codecs);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#126/ENG-DEF-58",
                "StringUtil:37 compareResult < 1 导致严格小于 < 'b' 放行等值 'b'",
                "status='b'",
                () -> assertFalse(eqStringResult, "条件 status < 'b' 严禁放行等值 status='b'"));
    }

    @Test
    @DisplayName("ENG-03.5-08b DateTimeUtil 纳秒精度、非法格式容错与 hh 12 小时制解析缺陷回归（独立锁 ENG-DEF-60）")
    void eng03_5_08b_shouldVerifyDateTimeUtilAndExpose12HourFormatBug() {
        // 1. DateTimeUtil 同秒不同纳秒（100 vs 200）五操作符精确区分与非法日期容错
        DateTime threshold = dateTime(1_700_000_000L, 200);
        DateTime earlierNano = dateTime(1_700_000_000L, 100);
        DateTime sameNano = dateTime(1_700_000_000L, 200);
        DateTime laterNano = dateTime(1_700_000_000L, 300);

        assertTrue(DateTimeUtil.compare(op("ts", threshold, QueryOperator.GT), laterNano));
        assertFalse(DateTimeUtil.compare(op("ts", threshold, QueryOperator.GT), sameNano));
        assertTrue(DateTimeUtil.compare(op("ts", threshold, QueryOperator.GTE), sameNano));
        assertTrue(DateTimeUtil.compare(op("ts", threshold, QueryOperator.LT), earlierNano));
        assertFalse(DateTimeUtil.compare(op("ts", threshold, QueryOperator.LT), sameNano));
        assertTrue(DateTimeUtil.compare(op("ts", threshold, QueryOperator.LTE), sameNano));
        assertTrue(DateTimeUtil.compare(op("ts", threshold, 5), sameNano));
        assertFalse(DateTimeUtil.compare(op("ts", "not-a-valid-datetime", QueryOperator.GT), laterNano));

        // 2. DateTimeUtil:23 误用 12 小时制 "hh" 导致 "2024-06-01 12:00:00" 解析为午夜 00:00:00（经真实 CustomSqlAspectTask 入口复现）
        CustomSqlAspectTask aspectTask = new CustomSqlAspectTask();
        TapCodecsFilterManager codecs = TapCodecsFilterManager.create(TapCodecsRegistry.create());
        TapTable dtTable = buildScoreTapTable("t_dt");
        Instant morning08 = LocalDateTime.of(2024, 6, 1, 8, 0, 0).atZone(ZoneId.systemDefault()).toInstant();
        TableNode dtNode = new TableNode();
        dtNode.setIsFilter(true);
        dtNode.setConditions(List.of(op("createdAt", "2024-06-01 12:00:00", QueryOperator.GT)));
        Map<String, Object> dtRecord = new LinkedHashMap<>();
        dtRecord.put("id", 1);
        dtRecord.put("createdAt", new DateTime(morning08));
        boolean morningAfterNoon = aspectTask.compareValue(dtRecord, dtTable.getNameFieldMap(), dtNode, codecs);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#126/ENG-DEF-60",
                "DateTimeUtil:23 SimpleDateFormat(\"yyyy-MM-dd hh:mm:ss\") 将 12:00:00 解析为 00:00:00",
                "08:00:00",
                () -> assertFalse(morningAfterNoon, "上午 08:00:00 不应被判定为大于正午 12:00:00"));
    }

    @Test
    @DisplayName("ENG-03.5-09 末条过滤转 TapdataHeartbeatEvent 保位点与非末条过滤/非记录事件透传")
    void eng03_5_09_shouldConvertLastFilteredEventToHeartbeatAndKeepNonRecordEvents() {
        TapTable tapTable = buildScoreTapTable("t_hb");
        TableNode tableNode = new TableNode();
        tableNode.setIsFilter(true);
        tableNode.setConditions(List.of(op("score", 60, QueryOperator.GTE)));

        // (1) [命中, 过滤末条] -> 保留命中 + 末条心跳（保留末条 timestamp/streamOffset/nodeIds）
        List<TapdataEvent> batch1 = new ArrayList<>(List.of(
                wrapInsert("t_hb", scoreRow(1, 80, "ok"), 1001L, Map.of("seq", 1L), List.of("src", "tgt")),
                wrapInsert("t_hb", scoreRow(2, 10, "drop"), 1002L, Map.of("seq", 2L), List.of("src", "tgt"))));
        runRealCustomSqlConsumer(tableNode, tapTable, batch1);
        assertEquals(2, batch1.size());
        assertInstanceOf(TapInsertRecordEvent.class, batch1.get(0).getTapEvent());
        assertInstanceOf(TapdataHeartbeatEvent.class, batch1.get(1));
        assertEquals(Map.of("seq", 2L), batch1.get(1).getStreamOffset());
        assertEquals(List.of("src", "tgt"), batch1.get(1).getNodeIds());

        // (2) 整批全过滤 -> 仅保留 1 条携带末条位点的 TapdataHeartbeatEvent
        List<TapdataEvent> batch2 = new ArrayList<>(List.of(
                wrapInsert("t_hb", scoreRow(1, 10, "d1"), 2001L, Map.of("seq", 10L), List.of("src")),
                wrapInsert("t_hb", scoreRow(2, 20, "d2"), 2002L, Map.of("seq", 11L), List.of("src"))));
        runRealCustomSqlConsumer(tableNode, tapTable, batch2);
        assertEquals(1, batch2.size());
        assertInstanceOf(TapdataHeartbeatEvent.class, batch2.get(0));
        assertEquals(Map.of("seq", 11L), batch2.get(0).getStreamOffset());

        // (3) [过滤首条, 命中末条] -> 仅移除首条，不追加多余心跳
        List<TapdataEvent> batch3 = new ArrayList<>(List.of(
                wrapInsert("t_hb", scoreRow(1, 10, "d1"), 3001L, Map.of("seq", 20L), List.of("src")),
                wrapInsert("t_hb", scoreRow(2, 90, "ok"), 3002L, Map.of("seq", 21L), List.of("src"))));
        runRealCustomSqlConsumer(tableNode, tapTable, batch3);
        assertEquals(1, batch3.size());
        assertInstanceOf(TapInsertRecordEvent.class, batch3.get(0).getTapEvent());

        // (4) 非 TapRecordEvent（DDL / Heartbeat）原样透传不被误删
        TapNewFieldEvent ddl = new TapNewFieldEvent();
        ddl.setTableId("t_hb");
        ddl.setTime(4001L);
        ddl.setReferenceTime(4001L);
        TapdataEvent ddlEv = new TapdataEvent();
        ddlEv.setTapEvent(ddl);
        TapdataHeartbeatEvent hbEv = TapdataHeartbeatEvent.create(4002L, Map.of("seq", 31L), List.of("src"));
        List<TapdataEvent> batch4 = new ArrayList<>(List.of(
                wrapInsert("t_hb", scoreRow(1, 10, "d1"), 4000L, Map.of("seq", 30L), List.of("src")),
                ddlEv,
                hbEv));
        runRealCustomSqlConsumer(tableNode, tapTable, batch4);
        assertEquals(2, batch4.size());
        assertInstanceOf(TapNewFieldEvent.class, batch4.get(0).getTapEvent());
        assertInstanceOf(TapdataHeartbeatEvent.class, batch4.get(1));

        // (5) 真引擎端到端：全过滤批次借末条心跳推进 syncProgress.streamOffset，目标行数为 0
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("csf09_hb");
        String table = pair.table();
        configureScoreTable(pair, table);
        TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                harness.newObjectIdHex(), "it-eng035-09-hb",
                pair.sourceSpec().id, table,
                pair.targetSpec().id, table,
                ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TaskDtoBuilder.configureTableFilter(task, true, List.of(op("score", 1000, QueryOperator.GTE)));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, scoreFields());
        try {
            for (int i = 1; i <= 5; i++) {
                pair.source().emitInsert(table, scoreRow(i, i, "filtered"));
            }
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200), () -> {
                Long seq = EngineFeatureHarness.extractFakePdkStreamSeq(harness.tm(), taskId);
                return seq != null && seq >= 5L;
            }, "全过滤批次应经末条 TapdataHeartbeatEvent 推进 syncProgress.streamOffset 至 seq>=5");
            assertEquals(0L, pair.target().targetRowCount(table), "全部被过滤后目标不应有业务行");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    private static StreamReadFuncAspect startAspectForNode(com.tapdata.tm.commons.dag.Node<?> node) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) node);
        return new StreamReadFuncAspect().dataProcessorContext(ctx).state(StreamReadFuncAspect.STATE_START);
    }

    private static void runRealCustomSqlConsumer(TableNode tableNode, TapTable tapTable, List<TapdataEvent> events) {
        try (MockedStatic<ConnectorNodeService> mocked = mockStatic(ConnectorNodeService.class)) {
            ConnectorNodeService svc = mock(ConnectorNodeService.class);
            ConnectorNode connectorNode = mock(ConnectorNode.class);
            mocked.when(ConnectorNodeService::getInstance).thenReturn(svc);
            when(svc.getConnectorNode("assoc-csf")).thenReturn(connectorNode);
            when(connectorNode.getCodecsFilterManager()).thenReturn(TapCodecsFilterManager.create(TapCodecsRegistry.create()));

            DataProcessorContext ctx = mock(DataProcessorContext.class);
            when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) tableNode);
            when(ctx.getPdkAssociateId()).thenReturn("assoc-csf");
            when(ctx.getTapTableMap()).thenReturn(TapTableMap.create("n1", tapTable));

            StreamReadFuncAspect aspect = new StreamReadFuncAspect()
                    .dataProcessorContext(ctx)
                    .state(StreamReadFuncAspect.STATE_START);
            new CustomSqlAspectTask().handleStreamReadFunc(aspect);
            AspectUtils.accept(aspect.state(StreamReadFuncAspect.STATE_STREAMING_PROCESS_COMPLETED)
                    .getStreamingProcessCompleteConsumers(), events);
        }
    }

    private static TapdataEvent wrapInsert(
            String table, Map<String, Object> after, long ts, Object streamOffset, List<String> nodeIds) {
        TapInsertRecordEvent ins = TapInsertRecordEvent.create().table(table).after(after).referenceTime(ts);
        ins.setTime(ts);
        TapdataEvent ev = new TapdataEvent();
        ev.setTapEvent(ins);
        ev.setStreamOffset(streamOffset);
        ev.setNodeIds(nodeIds);
        return ev;
    }

    private static void configureScoreTable(EngineFeatureHarness.FakePdkPair pair, String table) {
        TapTable t = buildScoreTapTable(table);
        pair.source().withTable(t);
        pair.target().withTable(t);
    }

    private static TapTable buildScoreTapTable(String table) {
        TapTable t = new TapTable(table);
        TapField id = new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false);
        id.setPrimaryKey(true);
        TapField score = new TapField("score", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .nullable(true);
        TapField status = new TapField("status", "STRING").tapType(new TapString().bytes(255L)).nullable(true);
        TapField createdAt = new TapField("createdAt", "DATETIME").tapType(new TapDateTime().fraction(6)).nullable(true);
        t.add(id);
        t.add(score);
        t.add(status);
        t.add(createdAt);
        return t;
    }

    private static List<Field> scoreFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field score = TaskFixture.field("score", "INT", "{\"type\":8}", false, 2);
        Field status = TaskFixture.field("status", "STRING", "{\"type\":10}", false, 3);
        Field createdAt = TaskFixture.field("createdAt", "DATETIME", "{\"type\":1}", false, 4);
        return Arrays.asList(id, score, status, createdAt);
    }

    private static Map<String, Object> scoreRow(int id, Integer score, String status) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("score", score);
        m.put("status", status);
        return m;
    }

    private static DateTime dateTime(long seconds, int nano) {
        DateTime dt = new DateTime();
        dt.setSeconds(seconds);
        dt.setNano(nano);
        return dt;
    }

    private static QueryOperator op(String key, Object value, int operator) {
        QueryOperator qo = new QueryOperator();
        qo.setKey(key);
        qo.setValue(value);
        qo.setOperator(operator);
        return qo;
    }

    private static TapRecordEvent findLastEventForId(List<TapRecordEvent> events, int id) {
        TapRecordEvent found = null;
        for (TapRecordEvent ev : events) {
            Map<String, Object> map = null;
            if (ev instanceof TapInsertRecordEvent ins) {
                map = ins.getAfter();
            } else if (ev instanceof TapUpdateRecordEvent upd) {
                map = upd.getAfter();
            } else if (ev instanceof TapDeleteRecordEvent del) {
                map = del.getBefore();
            }
            if (map != null && map.get("id") instanceof Number n && n.intValue() == id) {
                found = ev;
            }
        }
        return found;
    }
}
