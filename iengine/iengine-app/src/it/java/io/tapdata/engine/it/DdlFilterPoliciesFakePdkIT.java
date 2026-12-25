package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.TapDDLWarningEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.ddl.DDLFilter;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.util.SyncTypeEnum;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connection.GetTableNamesFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.PatternSyntaxException;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@EngineFakePdk
@Tag("engine-l1-lite")
@DisplayName("ENG-06.3 DDL 3 策略、disabledEvents=null 红线对照、单项禁用、正则忽略与动态表谓词（Fake-PDK 零外库）")
class DdlFilterPoliciesFakePdkIT {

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
    @DisplayName("ENG-06.3-01 DDLConfiguration=FILTER + dynamicTableTest=true 提前放行 TapCreateTableEvent")
    void eng06_3_01_shouldAllowCreateTableEarlyUnderFilterWhenDynamicTableTestTrue() {
        DDLFilter filter = DDLFilter.create(Collections.emptyList(), DDLConfiguration.FILTER, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> true);

        TapCreateTableEvent createEv = new TapCreateTableEvent();
        createEv.setTableId("order_2026");
        createEv.setTable(new TapTable("order_2026"));

        assertTrue(filter.test(createEv), "dynamicTableTest=true 时 TapCreateTableEvent 应在 case FILTER 前提前放行");

        DDLFilter withoutDynamic = DDLFilter.create(Collections.emptyList(), DDLConfiguration.FILTER, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> false);
        assertFalse(withoutDynamic.test(createEv), "dynamicTableTest=false 时 FILTER 策略应过滤 TapCreateTableEvent");
    }

    @Test
    @DisplayName("ENG-06.3-02 DDLConfiguration=FILTER + dynamicTableTest=true 区分 TapDropTableEvent 放行与 ADD COLUMN 过滤")
    void eng06_3_02_shouldAllowDropTableEarlyButFilterNewFieldUnderFilter() {
        DDLFilter filter = DDLFilter.create(Collections.emptyList(), DDLConfiguration.FILTER, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> true);

        TapDropTableEvent dropEv = new TapDropTableEvent();
        dropEv.setTableId("order_old");
        TapNewFieldEvent addColEv = new TapNewFieldEvent();
        addColEv.setTableId("order_old");

        assertTrue(filter.test(dropEv), "dynamicTableTest=true 时 TapDropTableEvent 应提前放行");
        assertFalse(filter.test(addColEv), "非建删表事件（ADD COLUMN）应落入 case FILTER 返回 false");

        // 真引擎端到端：FILTER 策略忽略列 DDL 且维持旧列持续同步
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("ddl02_filter");
        String table = pair.table();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-02-filter",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.FILTER, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            pair.source()
                    .emitNewField(table, extraField("ignored_col"))
                    .emitInsert(table, row(1, "after_filtered_ddl"));
            pair.target().awaitTargetRowValue(table, 1, "name", "after_filtered_ddl", Duration.ofSeconds(30));
            assertTrue(pair.target().ddlEventsOf(TapNewFieldEvent.class).isEmpty(),
                    "FILTER 策略下目标端不应收到 TapNewFieldEvent");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-06.3-03 DDLConfiguration=ERROR + dynamicTableTest=true 建删表放行 vs ADD COLUMN 报 11021 与 checkDDLFilterPredicate:684 反转缺陷")
    void eng06_3_03_shouldAllowCreateDropThrow11021OnAddColumnAndExposePredicateBug() throws Exception {
        DDLFilter filter = DDLFilter.create(Collections.emptyList(), DDLConfiguration.ERROR, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> true);

        TapCreateTableEvent createEv = new TapCreateTableEvent();
        createEv.setTableId("order_new");
        createEv.setTable(new TapTable("order_new"));
        TapDropTableEvent dropEv = new TapDropTableEvent();
        dropEv.setTableId("order_old");
        TapNewFieldEvent addColEv = new TapNewFieldEvent();
        addColEv.setTableId("order_new");

        assertTrue(filter.test(createEv), "ERROR+dynamicTableTest=true 时建表提前放行不报 11021");
        assertTrue(filter.test(dropEv), "ERROR+dynamicTableTest=true 时删表提前放行不报 11021");
        TapCodeException ex = assertThrows(TapCodeException.class, () -> filter.test(addColEv));
        assertEquals(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR, ex.getCode());

        // 真引擎端到端：ERROR 策略遇 ADD COLUMN 立即转 error 并上报 11021
        EngineFeatureHarness.FakePdkPair errPair = harness.fakePdkToFakePdk("ddl03_err");
        String errTable = errPair.table();
        TaskDto errTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-03-err",
                errPair.sourceSpec().id, errPair.targetSpec().id, List.of(errTable));
        TaskDtoBuilder.configureSourceDdl(errTask, DDLConfiguration.ERROR, Collections.emptyList());
        String errTaskId = harness.prepareAndStartCdc(errPair, errTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        errPair.source().emitNewField(errTable, extraField("boom_col"));
        harness.awaitTaskError(errTaskId, 30);
        String errorText = String.valueOf(harness.awaitErrorEvents(errTaskId, Duration.ofSeconds(15)));
        assertTrue(errorText.contains(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR),
                "ERROR 策略遇 DDL 应精确上报错误码 11021，实际 errorEvents=" + errorText);

        // 实证缺陷 ENG-DEF-62：HazelcastSourcePdkBaseNode#checkDDLFilterPredicate:684
        // 配齐完整动态表能力前提（DatabaseNode + expression + enableDynamicTable=true + GetTableNamesFunction + 非 INITIAL_SYNC），
        // 非空 tableId ("unrelated_table") 因 StringUtils.isNotEmpty(tableId) 反转条件直接返回 true，绕过 tableExpression "^order_.*"
        DatabaseNode dbNode = new DatabaseNode();
        dbNode.setMigrateTableSelectType("expression");
        dbNode.setEnableDynamicTable(true);
        dbNode.setTableExpression("^order_.*");
        HazelcastSourcePdkBaseNode sourceNode = newSourceNodeWith(dbNode, false, true);

        TapCreateTableEvent unmatchedCreate = new TapCreateTableEvent();
        unmatchedCreate.setTableId("unrelated_table");
        unmatchedCreate.setTable(new TapTable("unrelated_table"));

        DDLFilter wiredFilter = DDLFilter.create(Collections.emptyList(), DDLConfiguration.FILTER, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> invokeCheckDdlFilterPredicateUnchecked(sourceNode, ev));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#139/ENG-DEF-62",
                "HazelcastSourcePdkBaseNode:684 StringUtils.isNotEmpty(tableId) 写反条件导致非空 tableId 绕过 tableExpression 恒返 true",
                "unrelated_table",
                () -> assertAll(
                        () -> assertFalse(invokeCheckDdlFilterPredicateUnchecked(sourceNode, unmatchedCreate),
                                "tableId=unrelated_table 不匹配 ^order_.*，checkDDLFilterPredicate 应返回 false"),
                        () -> assertFalse(wiredFilter.test(unmatchedCreate),
                                "tableId=unrelated_table 不应绕过 FILTER 策略被提前放行")
                ));
    }

    @Test
    @DisplayName("ENG-06.3-04 DDLConfiguration=ERROR + ignoreDDLRules 正则命中忽略 vs 未命中抛 11021 双向对照")
    void eng06_3_04_shouldIgnoreMatchedRegexAndThrow11021OnMismatch() {
        ObsLogger obsLogger = mock(ObsLogger.class);
        DDLFilter filter = DDLFilter.create(Collections.emptyList(), DDLConfiguration.ERROR, "ADD COLUMN .*_tmp", obsLogger);

        TapNewFieldEvent matched = new TapNewFieldEvent();
        matched.setOriginDDL("ALTER TABLE orders ADD COLUMN note_tmp VARCHAR(64)");
        assertFalse(filter.test(matched), "命中 ignoreDDLRules 正则应返回 false 忽略");
        verify(obsLogger).trace("Regular matching successfully ignores DDL event:{}", matched.getOriginDDL());

        TapNewFieldEvent unmatched = new TapNewFieldEvent();
        unmatched.setOriginDDL("ALTER TABLE orders ADD COLUMN biz_amount INT");
        TapCodeException ex = assertThrows(TapCodeException.class, () -> filter.test(unmatched));
        assertEquals(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR, ex.getCode());

        // 真引擎端到端双向对照：先命中忽略继续同步，再未命中立即转 error 报 11021
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("ddl04_regex");
        String table = pair.table();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-04-regex",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.ERROR, Collections.emptyList(), "ADD COLUMN .*_tmp");

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        TapNewFieldEvent ignoredDdl = new TapNewFieldEvent();
        ignoredDdl.setTableId(table);
        ignoredDdl.setNewFields(List.of(extraField("note_tmp")));
        ignoredDdl.setOriginDDL("ALTER TABLE " + table + " ADD COLUMN note_tmp VARCHAR(64)");
        ignoredDdl.setReferenceTime(System.currentTimeMillis());
        ignoredDdl.setTime(System.currentTimeMillis());

        pair.source()
                .emitEvent(ignoredDdl)
                .emitInsert(table, row(1, "after_ignored_ddl"));
        pair.target().awaitTargetRowValue(table, 1, "name", "after_ignored_ddl", Duration.ofSeconds(30));
        assertTrue(pair.target().ddlEventsOf(TapNewFieldEvent.class).isEmpty(), "命中正则的 DDL 不应下发目标");

        TapNewFieldEvent fatalDdl = new TapNewFieldEvent();
        fatalDdl.setTableId(table);
        fatalDdl.setNewFields(List.of(extraField("biz_col")));
        fatalDdl.setOriginDDL("ALTER TABLE " + table + " ADD COLUMN biz_col VARCHAR(64)");
        fatalDdl.setReferenceTime(System.currentTimeMillis());
        fatalDdl.setTime(System.currentTimeMillis());
        pair.source().emitEvent(fatalDdl);
        harness.awaitTaskError(taskId, 30);
        String regexErrorText = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
        assertTrue(regexErrorText.contains(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR),
                "未命中 ignoreDDLRules 时必须上报精确错误码 11021，实际 errorEvents=" + regexErrorText);
    }

    @Test
    @DisplayName("ENG-06.3-05 DDLConfiguration=ERROR + ignoreDDLRules 边界矩阵（空 originDDL/空规则/子串 find()）")
    void eng06_3_05_shouldHandleIgnoreDdlRulesNullBlankAndSubstringFind() {
        ObsLogger obsLogger = mock(ObsLogger.class);
        DDLFilter withRule = DDLFilter.create(Collections.emptyList(), DDLConfiguration.ERROR, "TEMP_COL", obsLogger);

        TapNewFieldEvent nullOrigin = new TapNewFieldEvent();
        nullOrigin.setOriginDDL(null);
        assertEquals(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR,
                assertThrows(TapCodeException.class, () -> withRule.test(nullOrigin)).getCode());

        TapNewFieldEvent blankOrigin = new TapNewFieldEvent();
        blankOrigin.setOriginDDL("   ");
        assertEquals(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR,
                assertThrows(TapCodeException.class, () -> withRule.test(blankOrigin)).getCode());

        DDLFilter blankRule = DDLFilter.create(Collections.emptyList(), DDLConfiguration.ERROR, "  ", obsLogger);
        TapNewFieldEvent nonBlankOrigin = new TapNewFieldEvent();
        nonBlankOrigin.setOriginDDL("ALTER TABLE t ADD COLUMN TEMP_COL INT");
        assertEquals(TaskProcessorExCode_11.ENCOUNTERED_DDL_EVENT_REPORT_ERROR,
                assertThrows(TapCodeException.class, () -> blankRule.test(nonBlankOrigin)).getCode());

        // 子串 find() 命中（非全串 matches）即返回 false 忽略
        assertFalse(withRule.test(nonBlankOrigin), "ignoreDDLRules 应使用 Matcher#find 子串匹配忽略");
    }

    @Test
    @DisplayName("ENG-06.3-06 DDLConfiguration=ERROR + 非法 ignoreDDLRules 正则语法直接抛 PatternSyntaxException")
    void eng06_3_06_shouldThrowPatternSyntaxExceptionOnInvalidRegex() {
        DDLFilter filter = DDLFilter.create(Collections.emptyList(), DDLConfiguration.ERROR, "[unclosed", mock(ObsLogger.class));
        TapNewFieldEvent ev = new TapNewFieldEvent();
        ev.setOriginDDL("ALTER TABLE t ADD COLUMN x INT");
        assertThrows(PatternSyntaxException.class, () -> filter.test(ev));
    }

    @Test
    @DisplayName("ENG-06.3-07 SYNCHRONIZATION 下 dynamicTableTest=false 建删表受控 + disabledEvents=null 红线对照 + 单项禁用 + UnknownDDL 11022 对照")
    void eng06_3_07_shouldVerifySynchronizationDisabledEventsNullRedLinePerEventDisableAndUnknownDdl() {
        TapCreateTableEvent createEv = new TapCreateTableEvent();
        createEv.setTable(new TapTable("t_dyn"));
        createEv.setTableId("t_dyn");

        // 1. dynamicTableTest=false / null 时建表受 disabledEvents 控制
        DDLFilter nullDisabled = DDLFilter.create(null, DDLConfiguration.SYNCHRONIZATION, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> false);
        assertFalse(nullDisabled.test(createEv), "dynamicTableTest=false 且 disabledEvents=null 应返回 false");

        DDLFilter disableCreate = DDLFilter.create(List.of("create_table_event"), DDLConfiguration.SYNCHRONIZATION, null, mock(ObsLogger.class))
                .dynamicTableTest(null);
        assertFalse(disableCreate.test(createEv), "disabledEvents 含 create_table_event 应返回 false");

        DDLFilter emptyDisabled = DDLFilter.create(Collections.emptyList(), DDLConfiguration.SYNCHRONIZATION, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> false);
        assertTrue(emptyDisabled.test(createEv), "disabledEvents=[] 时应放行 create_table_event");

        DDLFilter bypassWithDynamic = DDLFilter.create(null, DDLConfiguration.SYNCHRONIZATION, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> true);
        assertTrue(bypassWithDynamic.test(createEv), "dynamicTableTest=true 绕过 disabledEvents=null 提前放行建表");

        // 2. 真引擎端到端红线 #1：SYNCHRONIZATION + disabledEvents=null 静默丢列 DDL 对照
        EngineFeatureHarness.FakePdkPair nullPair = harness.fakePdkToFakePdk("ddl07_null");
        String nullTable = nullPair.table();
        TaskDto nullTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-07-null",
                nullPair.sourceSpec().id, nullPair.targetSpec().id, List.of(nullTable));
        TaskDtoBuilder.configureSourceDdl(nullTask, DDLConfiguration.SYNCHRONIZATION, null);
        String nullTaskId = harness.prepareAndStartCdc(nullPair, nullTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            nullPair.source()
                    .emitNewField(nullTable, extraField("lost_when_null"))
                    .emitInsert(nullTable, row(1, "sentinel_null"));
            nullPair.target().awaitTargetRowValue(nullTable, 1, "name", "sentinel_null", Duration.ofSeconds(30));
            assertTrue(nullPair.target().ddlEventsOf(TapNewFieldEvent.class).isEmpty(),
                    "红线 #1 复现：disabledEvents=null 时列级 DDL 静默丢失");
        } finally {
            harness.stopCleanly(nullTaskId);
        }

        // 3. 真引擎端到端：逐类单项禁用（仅禁 alter_field_name_event，放行 new_field 与 drop_field）
        EngineFeatureHarness.FakePdkPair singlePair = harness.fakePdkToFakePdk("ddl07_single");
        String singleTable = singlePair.table();
        TaskDto singleTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-07-single",
                singlePair.sourceSpec().id, singlePair.targetSpec().id, List.of(singleTable));
        TaskDtoBuilder.configureSourceDdl(singleTask, DDLConfiguration.SYNCHRONIZATION, List.of("alter_field_name_event"));
        String singleTaskId = harness.prepareAndStartCdc(singlePair, singleTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            singlePair.source()
                    .emitNewField(singleTable, extraField("c_added"))
                    .emitRenameField(singleTable, "name", "name_renamed")
                    .emitDropField(singleTable, "c_added")
                    .emitInsert(singleTable, row(1, "sentinel_single"));
            singlePair.target().awaitTargetRowValue(singleTable, 1, "name", "sentinel_single", Duration.ofSeconds(30));
            singlePair.target().awaitDdlEvent(TapDropFieldEvent.class, Duration.ofSeconds(15));
            assertEquals(1, singlePair.target().ddlEventsOf(TapNewFieldEvent.class).size(), "未被禁用的 new_field_event 应传播");
            assertEquals(1, singlePair.target().ddlEventsOf(TapDropFieldEvent.class).size(), "未被禁用的 drop_field_event 应传播");
            assertTrue(singlePair.target().ddlEventsOf(TapAlterFieldNameEvent.class).isEmpty(), "被禁用的 alter_field_name_event 必须被拦截");
        } finally {
            harness.stopCleanly(singleTaskId);
        }

        // 4. 真引擎端到端：SYNCHRONIZATION 遇 TapDDLUnknownEvent 立即转 error 报 11022 vs FILTER 忽略继续
        EngineFeatureHarness.FakePdkPair unkSyncPair = harness.fakePdkToFakePdk("ddl07_unk_sync");
        String unkSyncTable = unkSyncPair.table();
        TaskDto unkSyncTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-07-unk-sync",
                unkSyncPair.sourceSpec().id, unkSyncPair.targetSpec().id, List.of(unkSyncTable));
        TaskDtoBuilder.configureSourceDdl(unkSyncTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        String unkSyncTaskId = harness.prepareAndStartCdc(unkSyncPair, unkSyncTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        unkSyncPair.source().emitUnknownDdl(unkSyncTable, "ALTER TABLE " + unkSyncTable + " ENABLE ROW LEVEL SECURITY");
        harness.awaitTaskError(unkSyncTaskId, 30);
        String unkErrorText = String.valueOf(harness.awaitErrorEvents(unkSyncTaskId, Duration.ofSeconds(15)));
        assertTrue(unkErrorText.contains(TaskProcessorExCode_11.UNABLE_TO_SYNCHRONIZE_DDL_EVENT),
                "SYNCHRONIZATION 遇 TapDDLUnknownEvent 必须上报精确错误码 11022，实际 errorEvents=" + unkErrorText);

        EngineFeatureHarness.FakePdkPair unkFilterPair = harness.fakePdkToFakePdk("ddl07_unk_flt");
        String unkFilterTable = unkFilterPair.table();
        TaskDto unkFilterTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng063-07-unk-flt",
                unkFilterPair.sourceSpec().id, unkFilterPair.targetSpec().id, List.of(unkFilterTable));
        TaskDtoBuilder.configureSourceDdl(unkFilterTask, DDLConfiguration.FILTER, Collections.emptyList());
        String unkFilterTaskId = harness.prepareAndStartCdc(unkFilterPair, unkFilterTask, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            unkFilterPair.source()
                    .emitUnknownDdl(unkFilterTable, "ALTER TABLE " + unkFilterTable + " ENABLE ROW LEVEL SECURITY")
                    .emitInsert(unkFilterTable, row(1, "after_unknown_ddl"));
            unkFilterPair.target().awaitTargetRowValue(unkFilterTable, 1, "name", "after_unknown_ddl", Duration.ofSeconds(30));
        } finally {
            harness.stopCleanly(unkFilterTaskId);
        }
    }

    @Test
    @DisplayName("ENG-06.3-08 DDLConfiguration=null 时三类事件返回差异（告警/动态建删表放行 vs 普通 DDL 返回 false）")
    void eng06_3_08_shouldDifferentiateThreeEventCategoriesWhenConfigurationNull() {
        DDLFilter filter = DDLFilter.create(Collections.emptyList(), null, null, mock(ObsLogger.class))
                .dynamicTableTest(ev -> ev instanceof TapCreateTableEvent || ev instanceof TapDropTableEvent);

        TapDDLWarningEvent warning = new TapDDLWarningEvent();
        warning.setWarningMessage("unsupported syntax warning");
        assertTrue(filter.test(warning), "TapDDLWarningEvent 在 configuration=null 时应返回 true");

        TapCreateTableEvent createEv = new TapCreateTableEvent();
        createEv.setTable(new TapTable("t1"));
        assertTrue(filter.test(createEv), "命中 dynamicTableTest 的建表事件应返回 true");

        TapDropTableEvent dropEv = new TapDropTableEvent();
        dropEv.setTableId("t1");
        assertTrue(filter.test(dropEv), "命中 dynamicTableTest 的删表事件应返回 true");

        assertFalse(filter.test(new TapNewFieldEvent()), "普通 TapNewFieldEvent 应返回 false");
        assertFalse(filter.test(new TapAlterFieldNameEvent()), "普通 TapAlterFieldNameEvent 应返回 false");
    }

    @Test
    @DisplayName("ENG-06.3-09 checkDDLFilterPredicate 分区子表直通、正向匹配、非 DatabaseNode/非动态表/空表达式/不匹配完整分支矩阵")
    void eng06_3_09_shouldCoverCheckDdlFilterPredicateBranchMatrix() throws Exception {
        // 1. syncSourcePartitionTableEnable=true 且子分区建表 -> L677-680 直接返回 true（修复 ENG-DEF-62 前后均恒为 true）
        DatabaseNode dbWithExpr = new DatabaseNode();
        dbWithExpr.setMigrateTableSelectType("expression");
        dbWithExpr.setEnableDynamicTable(true);
        dbWithExpr.setTableExpression("^no_match_.*");
        HazelcastSourcePdkBaseNode partitionNode = newSourceNodeWith(dbWithExpr, true, true);

        TapTable subPart = new TapTable("orders_p2026");
        subPart.setPartitionInfo(new TapPartition());
        subPart.setPartitionMasterTableId("orders");
        TapCreateTableEvent subCreate = new TapCreateTableEvent();
        subCreate.setTable(subPart);
        subCreate.setTableId("");
        assertTrue(invokeCheckDdlFilterPredicate(partitionNode, subCreate), "开启分区同步的子分区建表事件应直接返回 true");

        // 2. 正向匹配对照（完整动态表能力前提：DatabaseNode + expression + enableDynamicTable=true + GetTableNamesFunction + 非 INITIAL_SYNC）
        DatabaseNode orderExprDb = new DatabaseNode();
        orderExprDb.setMigrateTableSelectType("expression");
        orderExprDb.setEnableDynamicTable(true);
        orderExprDb.setTableExpression("^order_.*");
        HazelcastSourcePdkBaseNode dynamicNode = newSourceNodeWith(orderExprDb, false, true);
        TapCreateTableEvent matchedCreate = new TapCreateTableEvent();
        matchedCreate.setTable(new TapTable("order_2026"));
        matchedCreate.setTableId("order_2026");
        assertTrue(invokeCheckDdlFilterPredicate(dynamicNode, matchedCreate),
                "具备完整动态表能力前提且匹配 ^order_.* 的建表事件在修复 ENG-DEF-62 前后均应稳健返回 true");

        // 3. 四类独立负例场景（互不遮蔽，全部在修复 ENG-DEF-62 后应返回 false 并干净触发 XPASS）：
        // (a) 非 DatabaseNode（TableNode）
        HazelcastSourcePdkBaseNode nonDbNode = newSourceNodeWith(new TableNode(), false, true);
        TapCreateTableEvent plainCreate = new TapCreateTableEvent();
        plainCreate.setTable(new TapTable("t1"));
        plainCreate.setTableId("t1");

        // (b) 非动态表 DatabaseNode（custom 选表模式 + enableDynamicTable=false）
        DatabaseNode nonDynamicDb = new DatabaseNode();
        nonDynamicDb.setMigrateTableSelectType("custom");
        nonDynamicDb.setEnableDynamicTable(false);
        nonDynamicDb.setTableExpression("^order_.*");
        HazelcastSourcePdkBaseNode nonDynamicNode = newSourceNodeWith(nonDynamicDb, false, true);

        // (c) 空 tableId 与空 tableExpression（真实触达 L684 后的空表达式 L687 分支而非被非空 tableId 提前短路）
        DatabaseNode emptyExprDb = new DatabaseNode();
        emptyExprDb.setMigrateTableSelectType("expression");
        emptyExprDb.setEnableDynamicTable(true);
        emptyExprDb.setTableExpression("");
        HazelcastSourcePdkBaseNode emptyExprNode = newSourceNodeWith(emptyExprDb, false, true);
        TapCreateTableEvent emptyIdCreate = new TapCreateTableEvent();
        emptyIdCreate.setTable(new TapTable(""));
        emptyIdCreate.setTableId("");

        // (d) 动态表模式下 tableExpression 不匹配 unrelated_table
        TapCreateTableEvent unmatchedCreate = new TapCreateTableEvent();
        unmatchedCreate.setTable(new TapTable("unrelated_table"));
        unmatchedCreate.setTableId("unrelated_table");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#139/ENG-DEF-62",
                "HazelcastSourcePdkBaseNode:594-595,684-688 缺失 needDynamicTable() 门控、反转 isNotEmpty(tableId) 与空表达式恒返 true，绕过 DDL 策略提前放行建删表",
                "checkDDLFilterPredicate",
                () -> assertAll(
                        () -> assertFalse(invokeCheckDdlFilterPredicateUnchecked(nonDbNode, plainCreate),
                                "checkDDLFilterPredicate: 非 DatabaseNode（TableNode）非动态表应返回 false"),
                        () -> assertFalse(invokeCheckDdlFilterPredicateUnchecked(nonDynamicNode, matchedCreate),
                                "checkDDLFilterPredicate: 非动态表模式（custom/enableDynamicTable=false）应返回 false"),
                        () -> assertFalse(invokeCheckDdlFilterPredicateUnchecked(emptyExprNode, emptyIdCreate),
                                "checkDDLFilterPredicate: 空 tableId + 空 tableExpression 应返回 false"),
                        () -> assertFalse(invokeCheckDdlFilterPredicateUnchecked(dynamicNode, unmatchedCreate),
                                "checkDDLFilterPredicate: 动态表模式下 unrelated_table 不匹配 ^order_.* 应返回 false")
                ));
    }

    private static HazelcastSourcePdkBaseNode newSourceNodeWith(
            com.tapdata.tm.commons.dag.Node<?> node, boolean syncPartition, boolean withGetTableNamesFunction) {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) node);

        ConnectorNode connectorNode = mock(ConnectorNode.class);
        ConnectorFunctions functions = mock(ConnectorFunctions.class);
        if (withGetTableNamesFunction) {
            GetTableNamesFunction getTableNamesFunction = (c, batchSize, consumer) -> {
            };
            when(functions.getGetTableNamesFunction()).thenReturn(getTableNamesFunction);
        }
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);

        HazelcastSourcePdkBaseNode sourceNode = new io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode(ctx) {
            @Override
            public ConnectorNode getConnectorNode() {
                return connectorNode;
            }
        };
        ReflectionTestUtils.setField(sourceNode, "syncSourcePartitionTableEnable", syncPartition);
        ReflectionTestUtils.setField(sourceNode, "syncType", SyncTypeEnum.INITIAL_SYNC_CDC);
        return sourceNode;
    }

    private static boolean invokeCheckDdlFilterPredicate(HazelcastSourcePdkBaseNode node, io.tapdata.entity.event.ddl.TapDDLEvent ev) throws Exception {
        Method m = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("checkDDLFilterPredicate", io.tapdata.entity.event.ddl.TapDDLEvent.class);
        m.setAccessible(true);
        return (boolean) m.invoke(node, ev);
    }

    private static boolean invokeCheckDdlFilterPredicateUnchecked(HazelcastSourcePdkBaseNode node, io.tapdata.entity.event.ddl.TapDDLEvent ev) {
        try {
            return invokeCheckDdlFilterPredicate(node, ev);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static TapField extraField(String name) {
        return new TapField(name, "STRING").tapType(new TapString().bytes(255L)).nullable(true);
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }
}
