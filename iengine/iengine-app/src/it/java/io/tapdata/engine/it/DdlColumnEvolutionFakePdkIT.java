package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.AlterFieldAttributesFuncAspect;
import io.tapdata.aspect.AlterFieldNameFuncAspect;
import io.tapdata.aspect.DataFunctionAspect;
import io.tapdata.aspect.DropFieldFuncAspect;
import io.tapdata.aspect.NewFieldFuncAspect;
import io.tapdata.aspect.utils.AspectUtils;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.flow.engine.V2.ddl.DDLSchemaHandler;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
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

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-06.1 列级 DDL 模型克隆防护与目标缺函数降级（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-06.1-01}、{@code ENG-06.1-02} 共 2 条 Fake-PDK 原子用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.1 列级 DDL TapField 共享对象防污染与目标缺函数降级（Fake-PDK 零外库）")
class DdlColumnEvolutionFakePdkIT {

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
    @DisplayName("ENG-06.1-01 连续 ADD COLUMN + RENAME COLUMN 防 TapField 共享对象污染（DDLSchemaHandler clone 防护与端到端链路）")
    void eng06_1_01_addAndRenameColumnMustNotMutateSharedTapFieldObject() {
        // 1. 直接核验 DDLSchemaHandler line 61 / 98 的 clone() 防护语义
        DDLSchemaHandler handler = new DDLSchemaHandler();
        TapTable table = new TapTable("orders");
        table.add(new TapField("id", "INT").primaryKeyPos(1).nullable(false));

        TapField addedField = new TapField("old_col", "STRING").tapType(new TapString().bytes(64L)).nullable(true);
        TapNewFieldEvent addEv = new TapNewFieldEvent();
        addEv.setTableId("orders");
        addEv.setNewFields(new ArrayList<>(List.of(addedField)));

        TapAlterFieldNameEvent renameEv = new TapAlterFieldNameEvent();
        renameEv.setTableId("orders");
        renameEv.setNameChange(new ValueChange<>("old_col", "new_col"));

        handler.updateSchemaByDDLEvent(addEv, table);
        TapField storedAfterAdd = table.getNameFieldMap().get("old_col");
        assertNotNull(storedAfterAdd, "ADD COLUMN 后内存表模型应包含 old_col");
        assertNotSame(addedField, storedAfterAdd, "handleNewFieldEvent 必须克隆 TapField，禁止共享引用");

        handler.updateSchemaByDDLEvent(renameEv, table);
        assertNull(table.getNameFieldMap().get("old_col"), "RENAME COLUMN 后内存表模型不应保留旧列名 old_col");
        TapField storedAfterRename = table.getNameFieldMap().get("new_col");
        assertNotNull(storedAfterRename, "RENAME COLUMN 后内存表模型应存在新列名 new_col");
        assertEquals("new_col", storedAfterRename.getName(), "表模型内字段名应更新为 new_col");
        assertEquals("old_col", addEv.getNewFields().get(0).getName(),
                "原 TapNewFieldEvent.getNewFields() 内 TapField#getName() 必须保持 old_col 不被就地篡改");
        assertNotSame(storedAfterAdd, storedAfterRename, "handleAlterFieldNameEvent 必须克隆后再改名");

        // 2. 端到端真引擎验证：源连续发送同一批次的 ADD + RENAME，目标收到的 ADD 事件仍保留旧名且后续新列名数据准确落库
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("ddl061_clone");
        String tbl = pair.table();
        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng061-01-clone-" + tbl,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(tbl));
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE));
        try {
            TapField e2eField = new TapField("temp_col", "STRING").tapType(new TapString().bytes(64L)).nullable(true);
            pair.source()
                    .emitNewField(tbl, e2eField)
                    .emitRenameField(tbl, "temp_col", "final_col")
                    .emitInsert(tbl, mapOf("id", 1, "name", "alice", "final_col", "ok_v1"));

            pair.target().awaitTargetRowValue(tbl, 1, "final_col", "ok_v1", Duration.ofSeconds(30));
            pair.target().awaitDdlEvent(TapAlterFieldNameEvent.class, Duration.ofSeconds(15));

            List<TapNewFieldEvent> receivedAdds = pair.target().ddlEventsOf(TapNewFieldEvent.class);
            List<TapAlterFieldNameEvent> receivedRenames = pair.target().ddlEventsOf(TapAlterFieldNameEvent.class);
            assertEquals(1, receivedAdds.size(), "目标应收到 1 条 ADD COLUMN 事件");
            assertEquals("temp_col", receivedAdds.get(0).getNewFields().get(0).getName(),
                    "端到端场景下目标收到的 ADD COLUMN 事件列名必须仍为 temp_col（防共享对象污染 TAP-13436）");
            assertEquals(1, receivedRenames.size(), "目标应收到 1 条 RENAME COLUMN 事件");
            assertEquals("temp_col", receivedRenames.get(0).getNameChange().getBefore());
            assertEquals("final_col", receivedRenames.get(0).getNameChange().getAfter());
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                    "连续 ADD+RENAME 不应产生 errorEvents: " + harness.tm().getErrorEvents(taskId));
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-06.1-02 目标连接器缺失 4 类列级 DDL 函数时的降级返回 false、打 warn、发 STATE_START Aspect 且不失效探测缓存")
    void eng06_1_02_missingFourColumnDdlFunctionsShouldWarnEmitStartAspectReturnFalseAndSkipCacheInvalidation() {
        String tableId = "orders_degrade";
        TapTable tapTable = new TapTable(tableId);
        tapTable.add(new TapField("id", "INT")
                .tapType(new TapNumber().minValue(BigDecimal.valueOf(Integer.MIN_VALUE))
                        .maxValue(BigDecimal.valueOf(Integer.MAX_VALUE)))
                .primaryKeyPos(1).nullable(false));
        tapTable.add(new TapField("c_add", "STRING").tapType(new TapString().bytes(64L)).nullable(true));
        tapTable.add(new TapField("c_attr", "STRING").tapType(new TapString().bytes(128L)).nullable(true));

        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("target-degrade-node");
        tapTableMap.putNew(tableId, tapTable, "qn_" + tableId);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto degradeTask = new TaskDto();
        degradeTask.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        when(ctx.getTaskDto()).thenReturn(degradeTask);
        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("target-degrade-node");
        nodeDto.setName("target-degrade-node");
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        ConnectorNode connectorNode = mock(ConnectorNode.class);
        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        TapNodeSpecification spec = new TapNodeSpecification();
        spec.setId("degrade-sink");
        when(connectorContext.getSpecification()).thenReturn(spec);
        when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        // ConnectorFunctions 默认全部列级 DDL 函数为 null
        ConnectorFunctions emptyFunctions = new ConnectorFunctions();
        when(connectorNode.getConnectorFunctions()).thenReturn(emptyFunctions);

        ObsLogger obsLogger = mock(ObsLogger.class);
        List<String> invalidatedFields = new ArrayList<>();

        TestableTargetNode targetNode = new TestableTargetNode(ctx, connectorNode, obsLogger, invalidatedFields);
        ReflectionTestUtils.setField(targetNode, "uploadDagService", new AtomicBoolean(false));
        ReflectionTestUtils.invokeMethod(targetNode, "initDDLHandler");

        TapNewFieldEvent addEv = new TapNewFieldEvent();
        addEv.setTableId(tableId);
        addEv.setNewFields(new ArrayList<>(List.of(new TapField("c_add", "STRING"))));

        TapAlterFieldNameEvent renameEv = new TapAlterFieldNameEvent();
        renameEv.setTableId(tableId);
        renameEv.setNameChange(new ValueChange<>("c_add", "c_renamed"));

        TapAlterFieldAttributesEvent attrEv = new TapAlterFieldAttributesEvent();
        attrEv.setTableId(tableId);
        attrEv.setFieldName("c_attr");
        attrEv.setDataTypeChange(new ValueChange<>("STRING", "VARCHAR(128)"));

        TapDropFieldEvent dropEv = new TapDropFieldEvent();
        dropEv.setTableId(tableId);
        dropEv.setFieldName("c_attr");

        List<Object> capturedAspects = new ArrayList<>();
        try (MockedStatic<AspectUtils> aspectMock = Mockito.mockStatic(AspectUtils.class)) {
            aspectMock.when(() -> AspectUtils.executeAspect(any())).thenAnswer(inv -> {
                capturedAspects.add(inv.getArgument(0));
                return null;
            });

            // 1. 逐一验证 4 个 execute*Field* 返回 false
            assertFalse(targetNode.callNewField(addEv), "缺失 NewFieldFunction 应返回 false");
            assertFalse(targetNode.callAlterFieldName(renameEv), "缺失 AlterFieldNameFunction 应返回 false");
            assertFalse(targetNode.callAlterFieldAttr(attrEv), "缺失 AlterFieldAttributesFunction 应返回 false");
            assertFalse(targetNode.callDropField(dropEv), "缺失 DropFieldFunction 应返回 false");

            assertEquals(4, capturedAspects.size(), "4 类缺函数分支应各发出 1 次 STATE_START Aspect");
            assertTrue(capturedAspects.get(0) instanceof NewFieldFuncAspect);
            assertEquals(DataFunctionAspect.STATE_START, ((NewFieldFuncAspect) capturedAspects.get(0)).getState());
            assertTrue(capturedAspects.get(1) instanceof AlterFieldNameFuncAspect);
            assertEquals(DataFunctionAspect.STATE_START, ((AlterFieldNameFuncAspect) capturedAspects.get(1)).getState());
            assertTrue(capturedAspects.get(2) instanceof AlterFieldAttributesFuncAspect);
            assertEquals(DataFunctionAspect.STATE_START, ((AlterFieldAttributesFuncAspect) capturedAspects.get(2)).getState());
            assertTrue(capturedAspects.get(3) instanceof DropFieldFuncAspect);
            assertEquals(DataFunctionAspect.STATE_START, ((DropFieldFuncAspect) capturedAspects.get(3)).getState());

            verify(obsLogger).warn(contains("does not support NEW_FIELD"));
            verify(obsLogger).warn(contains("does not support ALTER_FIELD_NAME"));
            verify(obsLogger).warn(contains("does not support ALTER_FIELD_ATTRIBUTES"));
            verify(obsLogger).warn(contains("does not support DROP_FIELD"));

            // 2. 通过 writeDDL 走完整分发路径：不抛异常且不触发 invalidateDiscoveredTargetField
            capturedAspects.clear();
            targetNode.callWriteDDL(List.of(addEv, renameEv, attrEv, dropEv));
            assertEquals(4, capturedAspects.size(), "writeDDL 走 4 类缺函数分支应正常降级并各发 Aspect");
            assertTrue(invalidatedFields.isEmpty(),
                    "execute*Field* 返回 false 时 writeDDL 严禁调用 invalidateDiscoveredTargetField，实际=" + invalidatedFields);
        }
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private static final class TestableTargetNode extends HazelcastTargetPdkDataNode {
        private final ConnectorNode connectorNode;
        private final List<String> invalidatedFields;

        TestableTargetNode(
                DataProcessorContext ctx,
                ConnectorNode connectorNode,
                ObsLogger obsLogger,
                List<String> invalidatedFields) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.invalidatedFields = invalidatedFields;
            this.obsLogger = obsLogger;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        @Override
        protected void invalidateDiscoveredTargetField(String tableId, String fieldName) {
            invalidatedFields.add(tableId + "." + fieldName);
        }

        boolean callNewField(TapNewFieldEvent ev) {
            return executeNewFieldFunction(ev);
        }

        boolean callAlterFieldName(TapAlterFieldNameEvent ev) {
            return executeAlterFieldNameFunction(ev);
        }

        boolean callAlterFieldAttr(TapAlterFieldAttributesEvent ev) {
            return executeAlterFieldAttrFunction(ev);
        }

        boolean callDropField(TapDropFieldEvent ev) {
            return executeDropFieldFunction(ev);
        }

        void callWriteDDL(List<io.tapdata.entity.event.TapEvent> events) {
            writeDDL(events);
        }
    }
}
