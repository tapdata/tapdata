package io.tapdata.engine.it;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import io.tapdata.aspect.DataFunctionAspect;
import io.tapdata.aspect.DropTableFuncAspect;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLUnknownEvent;
import io.tapdata.entity.event.ddl.TapDDLWarningEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapRenameTableEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.flow.engine.V2.ddl.DDLFilter;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableV2Function;
import io.tapdata.pdk.apis.functions.connector.target.DropTableFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-06.2 表级/告警/未知 DDL 与硬编码忽略守卫（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-06.2-01}～{@code ENG-06.2-04} 共 4 条 Fake-PDK 原子用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.2 告警/未知 DDL、跳过建表标记与 DropTable 硬编码忽略守卫（Fake-PDK 零外库）")
class DdlTableIndexLifecycleFakePdkIT {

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
    @DisplayName("ENG-06.2-01 TapDDLWarningEvent 无条件放行 DDLFilter、写入 alarm/addDatasourceMsg 告警、跳过模型修改并透传下游")
    void eng06_2_01_ddlWarningEventPassesAllFiltersWritesAlarmAndSkipsSchemaChange() {
        TapDDLWarningEvent warning = new TapDDLWarningEvent();
        warning.setTableId("orders");
        warning.setWarningMessage("unsupported partition clause");
        ObsLogger obsLogger = mock(ObsLogger.class);

        // 1. 无论 DDLConfiguration 为 FILTER / ERROR / null，DDLFilter#test:73-75 均无条件放行
        assertTrue(DDLFilter.create(Collections.emptyList(), DDLConfiguration.FILTER, null, obsLogger).test(warning));
        assertTrue(DDLFilter.create(Collections.emptyList(), DDLConfiguration.ERROR, null, obsLogger).test(warning));
        assertTrue(DDLFilter.create(Collections.emptyList(), null, null, obsLogger).test(warning));

        // 2. 真引擎端到端：在 ERROR 策略下发 TapDDLWarningEvent 不报错、写 alarm/addDatasourceMsg 且后续 CDC 正常
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("ddl62_warn");
        String table = pair.table();
        String taskName = "it-eng062-01-warn-" + table;
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), taskName,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.ERROR, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            String warnMsg = "DDL_WARN_MSG_" + table;
            pair.source()
                    .emitWarningDdl(table, warnMsg)
                    .emitInsert(table, mapOf("id", 1, "name", "after_warning"));

            pair.target().awaitTargetRowValue(table, 1, "name", "after_warning", Duration.ofSeconds(30));

            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100), () -> {
                for (Map<String, Object> doc : harness.tm().find("AlarmDatasourceMsg")) {
                    if (taskId.equals(String.valueOf(doc.get("taskId")))) {
                        return true;
                    }
                }
                return false;
            }, "TapDDLWarningEvent 必须向 MockTM alarm/addDatasourceMsg 写入 TASK_DDL_WARNING 告警");

            Map<String, Object> matchedAlarm = harness.tm().find("AlarmDatasourceMsg").stream()
                    .filter(doc -> taskId.equals(String.valueOf(doc.get("taskId"))))
                    .findFirst()
                    .orElseThrow();
            assertEquals(AlarmKeyEnum.TASK_DDL_WARNING.name(), String.valueOf(matchedAlarm.get("summary")));
            assertEquals(AlarmKeyEnum.TASK_DDL_WARNING.name(), String.valueOf(matchedAlarm.get("metric")));
            @SuppressWarnings("unchecked")
            Map<String, Object> param = (Map<String, Object>) matchedAlarm.get("param");
            assertNotNull(param, "告警必须携带 param 参数");
            assertEquals(warnMsg, String.valueOf(param.get("ddlWarningLog")));
            assertEquals(taskName, String.valueOf(param.get("taskName")));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "TapDDLWarningEvent 在 ERROR 策略下严禁触发错误中断: " + harness.tm().getErrorEvents(taskId));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-06.2-02 TapDDLUnknownEvent 在 SourceMode.NORMAL（报 11022 含原 SQL）与 LOG_COLLECTOR（打 warn 静默丢弃）双模式差异")
    void eng06_2_02_ddlUnknownEventDiffersBetweenNormalAndLogCollectorSourceModes() {
        // 1. SourceMode.NORMAL + SYNCHRONIZATION 端到端报 11022 且含 originDDL
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("ddl62_unk");
        String table = pair.table();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng062-02-unk-" + table,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        String rawSql = "ALTER TABLE " + table + " ENABLE ROW LEVEL SECURITY";
        pair.source().emitUnknownDdl(table, rawSql);
        harness.awaitTaskError(taskId, 30);
        String errorText = String.valueOf(harness.awaitErrorEvents(taskId, Duration.ofSeconds(15)));
        assertTrue(errorText.contains(TaskProcessorExCode_11.UNABLE_TO_SYNCHRONIZE_DDL_EVENT),
                "NORMAL 模式遇 TapDDLUnknownEvent 必须上报 11022，实际=" + errorText);
        assertTrue(errorText.contains("ENABLE ROW LEVEL SECURITY"),
                "11022 必须携带原始 originDDL，实际=" + errorText);

        // 2. SourceMode.LOG_COLLECTOR：HazelcastSourcePdkBaseNode:1532-1535 仅打 warn 并 return null 不中断任务
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto lcTask = new TaskDto();
        lcTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(lcTask);
        when(ctx.getConnections()).thenReturn(null);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("lc-source-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);

        ObsLogger lcLogger = mock(ObsLogger.class);
        LogCollectorSourceAccess lcNode = new LogCollectorSourceAccess(ctx, lcLogger);
        ReflectionTestUtils.setField(lcNode, "sourceMode", HazelcastSourcePdkBaseNode.SourceMode.LOG_COLLECTOR);

        TapDDLUnknownEvent unkEv = new TapDDLUnknownEvent();
        unkEv.setTableId(table);
        unkEv.setOriginDDL(rawSql);
        TapdataEvent wrapped = lcNode.callWrapSingle(unkEv, SyncStage.CDC, Map.of("seq", 1L), true);
        assertNull(wrapped, "LOG_COLLECTOR 模式遇 TapDDLUnknownEvent 必须返回 null 静默丢弃");
        verify(lcLogger).warn(contains("DDL unknown event:"));
    }

    @Test
    @DisplayName("ENG-06.2-03 TapCreateTableEvent 携带 SKIP_TARGET_CREATE_TABLE=true 跳过物理建表、探测缓存失效与目标模型刷新")
    void eng06_2_03_skipTargetCreateTableFlagSkipsPhysicalCreateCacheInvalidationAndModelUpdate() throws Throwable {
        String tableId = "union_sub_tbl";
        TapTable tapTable = new TapTable(tableId);
        tapTable.add(new TapField("id", "INT").primaryKeyPos(1));

        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("tgt-skip-node");
        tapTableMap.putNew(tableId, tapTable, "qn_" + tableId);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto skipTask = new TaskDto();
        skipTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(skipTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-skip-node");
        nodeDto.setName("tgt-skip-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        CreateTableV2Function createTableFn = mock(CreateTableV2Function.class);
        ConnectorFunctions functions = new ConnectorFunctions();
        functions.supportCreateTableV2(createTableFn);
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);
        when(connectorNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));

        ObsLogger obsLogger = mock(ObsLogger.class);
        List<String> invalidatedTables = new ArrayList<>();
        List<Boolean> updateTapTableFlags = new ArrayList<>();

        TargetLifecycleAccess targetNode = new TargetLifecycleAccess(
                ctx, connectorNode, obsLogger, invalidatedTables, updateTapTableFlags);
        ReflectionTestUtils.setField(targetNode, "uploadDagService", new AtomicBoolean(false));
        LinkedBlockingQueue<TapdataEvent> processQueue = new LinkedBlockingQueue<>(16);
        ReflectionTestUtils.setField(targetNode, "tapEventProcessQueue", processQueue);
        ReflectionTestUtils.invokeMethod(targetNode, "initDDLHandler");

        TapCreateTableEvent skipEv = new TapCreateTableEvent();
        skipEv.setTableId(tableId);
        skipEv.setTable(tapTable);
        skipEv.addInfo(TargetLifecycleAccess.SKIP_CREATE_KEY, true);

        // 1. writeDDL：返回 true、打印 info、不调 createTableV2、不失效探测缓存
        targetNode.callWriteDDL(List.of(skipEv));
        verify(createTableFn, never()).createTable(any(), any());
        verify(obsLogger).info(contains("Skip physical table creation while retaining model updates"), any(Object.class));
        assertTrue(invalidatedTables.isEmpty(),
                "带 SKIP_TARGET_CREATE_TABLE=true 时严禁调用 invalidateDiscoveredTargetFields");

        // 2. processTargetEvents:1133-1135：传入 updateTapTable=false 跳过目标 TapTable 模型更新
        //    用独立消费者线程触发 CountDownLatch 栅栏放行
        TapdataEvent wrappedSkip = new TapdataEvent();
        wrappedSkip.setTapEvent(skipEv);
        Thread latchReleaser = new Thread(() -> {
            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(10), () -> {
                TapdataEvent head = processQueue.peek();
                if (head instanceof com.tapdata.entity.TapdataCountDownLatchEvent latchEv) {
                    latchEv.getCountDownLatch().countDown();
                    return true;
                }
                return false;
            }, "应向 tapEventProcessQueue 入队栅栏事件");
        });
        latchReleaser.start();
        try {
            targetNode.callProcessTargetEvents(List.of(wrappedSkip));
            latchReleaser.join(5000);
        } finally {
            latchReleaser.interrupt();
        }
        assertEquals(List.of(Boolean.FALSE), updateTapTableFlags,
                "SKIP_TARGET_CREATE_TABLE=true 必须向 updateMemoryFromDDLInfoMap 传入 updateTapTable=false");
    }

    @Test
    @DisplayName("ENG-06.2-04 initDDLHandler 未注册事件（TapRenameTableEvent）打 warn 返回 null 不中断 & TapDropTableEvent 仅发 Aspect 绝不删表")
    void eng06_2_04_unregisteredDdlWarnsWithoutCrashAndDropTableOnlyEmitsStartAspect() throws Throwable {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto guardTask = new TaskDto();
        guardTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(guardTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-guard-node");
        nodeDto.setName("tgt-guard-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(TapTableMap.create("tgt-guard-node"));

        DropTableFunction dropTableFn = mock(DropTableFunction.class);
        ConnectorFunctions functions = new ConnectorFunctions();
        functions.supportDropTable(dropTableFn);
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);
        when(connectorNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));

        ObsLogger obsLogger = mock(ObsLogger.class);
        TargetLifecycleAccess targetNode = new TargetLifecycleAccess(
                ctx, connectorNode, obsLogger, new ArrayList<>(), new ArrayList<>());
        ReflectionTestUtils.setField(targetNode, "uploadDagService", new AtomicBoolean(false));
        ReflectionTestUtils.invokeMethod(targetNode, "initDDLHandler");

        TapRenameTableEvent renameTableEv = new TapRenameTableEvent();
        renameTableEv.setTableId("t_old");
        renameTableEv.setNameChanges(List.of(new ValueChange<>("t_old", "t_new")));

        TapDropTableEvent dropTableEv = new TapDropTableEvent();
        dropTableEv.setTableId("t_precious");

        List<Object> aspects = new ArrayList<>();
        try (MockedStatic<AspectUtils> aspectMock = Mockito.mockStatic(AspectUtils.class)) {
            aspectMock.when(() -> AspectUtils.executeAspect(any())).thenAnswer(inv -> {
                aspects.add(inv.getArgument(0));
                return null;
            });

            targetNode.callWriteDDL(List.of(renameTableEv, dropTableEv));
        }

        // 未注册事件 TapRenameTableEvent：handle 返回 null，打印 does not supported warn 且不中断后续事件
        verify(obsLogger).warn(contains("DDL event: TapRenameTableEvent does not supported"));
        // TapDropTableEvent：仅发 DropTableFuncAspect(STATE_START) 与 warn，绝不调用 DropTableFunction
        assertEquals(1, aspects.size(), "TapDropTableEvent 应只发出 1 次 DropTableFuncAspect");
        assertTrue(aspects.get(0) instanceof DropTableFuncAspect);
        assertEquals(DataFunctionAspect.STATE_START, ((DropTableFuncAspect) aspects.get(0)).getState());
        verify(obsLogger).warn(contains("Drop table event will be ignored at sink node: t_precious"));
        verify(dropTableFn, never()).dropTable(any(), any());
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private static final class LogCollectorSourceAccess extends HazelcastSourcePdkDataNode {
        LogCollectorSourceAccess(DataProcessorContext ctx, ObsLogger obsLogger) {
            super(ctx);
            this.obsLogger = obsLogger;
        }

        TapdataEvent callWrapSingle(TapEvent ev, SyncStage stage, Object offsetObj, boolean isLast) {
            return wrapSingleTapdataEvent(ev, stage, offsetObj, isLast);
        }
    }

    private static final class TargetLifecycleAccess extends HazelcastTargetPdkDataNode {
        static final String SKIP_CREATE_KEY = SKIP_TARGET_CREATE_TABLE_INFO_KEY;
        private final ConnectorNode connectorNode;
        private final List<String> invalidatedTables;
        private final List<Boolean> updateTapTableFlags;

        TargetLifecycleAccess(
                DataProcessorContext ctx,
                ConnectorNode connectorNode,
                ObsLogger obsLogger,
                List<String> invalidatedTables,
                List<Boolean> updateTapTableFlags) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.obsLogger = obsLogger;
            this.invalidatedTables = invalidatedTables;
            this.updateTapTableFlags = updateTapTableFlags;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        @Override
        protected boolean isRunning() {
            return true;
        }

        @Override
        protected void invalidateDiscoveredTargetFields(String tableId) {
            invalidatedTables.add(tableId);
        }

        @Override
        protected void updateMemoryFromDDLInfoMap(TapdataEvent tapdataEvent, boolean updateTapTable) {
            updateTapTableFlags.add(updateTapTable);
        }

        void callWriteDDL(List<TapEvent> events) {
            writeDDL(events);
        }

        void callProcessTargetEvents(List<TapdataEvent> events) {
            processTargetEvents(events);
        }
    }
}
