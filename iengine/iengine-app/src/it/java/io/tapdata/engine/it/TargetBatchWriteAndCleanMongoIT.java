package io.tapdata.engine.it;

import com.tapdata.entity.TapdataAdjustMemoryEvent;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.WriteRecordFuncAspect;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.util.TapEventUtil;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.3] MongoDB 事件切批、非法零日期、空 DateTime 边界与 WriteRecordFuncAspect")
class TargetBatchWriteAndCleanMongoIT {

    @Test
    @DisplayName("ENG-07.3-17 dispatchTapdataEvents 按事件类名切批与 TapdataAdjustMemoryEvent 独立分流")
    void shouldSplitTapdataEventsByClassNameAndIsolateAdjustMemoryEvent() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("disp_cls");
            String coll = pair.table();
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-17",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());

            HazelcastTargetPdkDataNode node = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(node);

            TapdataEvent r1 = Stage6CWriteSupport.tapdataEvent(TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 1)));
            TapdataEvent r2 = Stage6CWriteSupport.tapdataEvent(TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 2)));
            TapdataAdjustMemoryEvent adj = new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.DECREASE, 0.5);
            TapNewFieldEvent ddl = new TapNewFieldEvent();
            ddl.setTableId(coll);
            ddl.setNewFields(List.of(new TapField("x", "STRING")));
            TapdataEvent d1 = Stage6CWriteSupport.tapdataEvent(ddl);
            TapdataEvent r3 = Stage6CWriteSupport.tapdataEvent(TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 3)));

            List<List<TapdataEvent>> dispatched = new ArrayList<>();
            Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod(
                    "dispatchTapdataEvents", List.class, Consumer.class);
            m.setAccessible(true);
            m.invoke(node, List.of(r1, r2, adj, d1, r3),
                    (Consumer<List<TapdataEvent>>) batch -> dispatched.add(new ArrayList<>(batch)));

            assertEquals(3, dispatched.size(), "按 className 连续切批：[r1,r2], [adj], [d1,r3]（注: d1 与 r3 同为 TapdataEvent）");
            assertEquals(List.of(r1, r2), dispatched.get(0));
            assertEquals(1, dispatched.get(1).size());
            assertTrue(dispatched.get(1).get(0) instanceof TapdataAdjustMemoryEvent,
                    "TapdataAdjustMemoryEvent 必须独立成批分流，不与业务批混写");
            assertEquals(List.of(d1, r3), dispatched.get(2));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-18 MongoDB 目标非法零日期在 before/after 中受 illegal_date_acceptable 控制")
    void shouldCleanOrPreserveIllegalZeroDateInMongoByCapability() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            // 1) 默认 MongoDB 未声明 illegal_date_acceptable -> 非法零日期在 before/after 均清洗为 null
            EngineFeatureHarness.DbPair pair1 = h.mongoToMongoWithGate("ill_m_off");
            String c1 = pair1.table();
            String task1 = h.newObjectIdHex();
            TaskDto dto1 = TaskDtoBuilder.buildPureCdcTask(task1, "s6c-073-18-off",
                    pair1.sourceSpec().id, pair1.targetSpec().id, List.of(c1));
            h.prepareAndStartCdc(pair1, dto1, Stage6CWriteSupport.mongoIdNameFields());
            HazelcastTargetPdkDataNode node1 = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), task1, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(node1);
            assertEquals(Boolean.FALSE, ReflectionTestUtils.getField(node1, "illegalDateAcceptable"));

            TapUpdateRecordEvent upd1 = zeroDateUpdateEvent(c1);
            invokeReplaceIllegalDate(node1, upd1);
            assertNull(upd1.getBefore().get("zero_dt"));
            assertNull(upd1.getAfter().get("zero_dt"));
            assertEquals("keep_name", upd1.getAfter().get("name"));
            h.stopCleanly(task1);

            // 2) 声明 illegal_date_acceptable -> illegalDateAcceptable=true，原样保留
            EngineFeatureHarness.DbPair pair2 = h.mongoToMongoWithGate("ill_m_on");
            String c2 = pair2.table();
            pair2.targetSpec().capabilityIds(List.of(ConnectionOptions.DML_ILLEGAL_DATE_ACCEPTABLE));
            String task2 = h.newObjectIdHex();
            TaskDto dto2 = TaskDtoBuilder.buildPureCdcTask(task2, "s6c-073-18-on",
                    pair2.sourceSpec().id, pair2.targetSpec().id, List.of(c2));
            h.prepareAndStartCdc(pair2, dto2, Stage6CWriteSupport.mongoIdNameFields());
            HazelcastTargetPdkDataNode node2 = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), task2, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(node2);
            assertEquals(Boolean.TRUE, ReflectionTestUtils.getField(node2, "illegalDateAcceptable"));

            TapUpdateRecordEvent upd2 = zeroDateUpdateEvent(c2);
            Object beforeOrig = upd2.getBefore().get("zero_dt");
            Object afterOrig = upd2.getAfter().get("zero_dt");
            invokeReplaceIllegalDate(node2, upd2);
            assertSame(beforeOrig, upd2.getBefore().get("zero_dt"));
            assertSame(afterOrig, upd2.getAfter().get("zero_dt"));
            h.stopCleanly(task2);
        }
    }

    @Test
    @DisplayName("ENG-07.3-19 replaceIllegalDateTime2Null 对空 DateTime 值与 illegalField 非日期包装值边界")
    void shouldExposeNullDateTimeNpeAndUnconditionalIllegalFieldNulling() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("ill_npe");
            String coll = pair.table();
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-19",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());
            HazelcastTargetPdkDataNode node = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(node);

            // 1) illegalField 名单内普通非 null 字符串会被无条件置 null
            TapInsertRecordEvent strEvent = TapInsertRecordEvent.create().table(coll)
                    .after(Stage6CWriteSupport.row("_id", 1, "plain_str", "not_a_date", "other", "stay"));
            strEvent.setContainsIllegalDate(true);
            strEvent.setAfterIllegalDateFieldName(List.of("plain_str"));
            invokeReplaceIllegalDate(node, strEvent);
            assertNull(strEvent.getAfter().get("plain_str"), "replaceIllegalDateField2Null 会无条件将名单内非 null 字段置 null");
            assertEquals("stay", strEvent.getAfter().get("other"));

            // 2) TapDateTimeValue 内部 DateTime 为 null 时触发 NPE（源码 2061-2065 未判空）
            TapInsertRecordEvent nullDtEvent = TapInsertRecordEvent.create().table(coll)
                    .after(Stage6CWriteSupport.row("_id", 2, "dt_null_inner", new TapDateTimeValue(null)));
            nullDtEvent.setContainsIllegalDate(true);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#144/ENG-DEF-TBD-6C-04",
                    "HazelcastTargetPdkBaseNode#replaceIllegalDateTime2Null 未判空 DateTime 对象，内部 DateTime 为 null 时抛 NullPointerException",
                    "触发 NullPointerException",
                    () -> {
                        try {
                            invokeReplaceIllegalDate(node, nullDtEvent);
                        } catch (InvocationTargetException ite) {
                            if (ite.getCause() instanceof NullPointerException npe) {
                                throw new AssertionError("replaceIllegalDateTime2Null 触发 NullPointerException: " + npe.getMessage(), npe);
                            }
                            throw new RuntimeException(ite.getCause());
                        }
                    });
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-20 writeRecord 局部失败 errorMap 详情日志输出与 WriteRecordFuncAspect 回调")
    void shouldPassBatchAndErrorMapWriteListResultToWriteRecordFuncAspect() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_20")) {
            Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
            String coll = h.uniqueTable("errmap_asp");
            tgtEp.withDefaultTable(coll).emitErrorMapOnNextWrite(true);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_20").withDefaultTable(coll);
            h.onClose(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-20", srcSpec.id, tgtSpec.id, List.of(coll));
            com.tapdata.tm.commons.schema.Field idF = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
            idF.setPrimaryKeyPosition(1);
            com.tapdata.tm.commons.schema.Field nameF = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, List.of(idF, nameF)))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode node = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(node);

            AtomicReference<List<?>> capturedBatch = new AtomicReference<>();
            AtomicReference<WriteListResult<?>> capturedResult = new AtomicReference<>();
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            AspectObserver<WriteRecordFuncAspect> observer = aspect -> {
                if (aspect != null && WriteRecordFuncAspect.STATE_START == aspect.getState()
                        && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    aspect.consumer((records, result) -> {
                        capturedBatch.set(records);
                        capturedResult.set(result);
                    });
                }
            };
            aspectManager.registerAspectObserver(WriteRecordFuncAspect.class, 1, observer);
            try {
                TapInsertRecordEvent e1 = TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 1, "name", "n1"));
                TapInsertRecordEvent e2 = TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 2, "name", "n2"));
                Method writeRecordMethod = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeRecord", List.class, boolean.class);
                writeRecordMethod.setAccessible(true);
                writeRecordMethod.invoke(node, List.of(e1, e2), false);
            } finally {
                aspectManager.unregisterAspectObserver(WriteRecordFuncAspect.class, observer);
            }

            assertNotNull(capturedBatch.get(), "WriteRecordFuncAspect 必须收到 batchToWrite");
            assertEquals(2, capturedBatch.get().size());
            assertNotNull(capturedResult.get(), "WriteRecordFuncAspect 必须收到 writeListResult");
            assertNotNull(capturedResult.get().getErrorMap());
            assertEquals(1, capturedResult.get().getErrorMap().size(), "errorMap 必须完整透传至 WriteRecordFuncAspect");
            Throwable firstErr = capturedResult.get().getErrorMap().values().iterator().next();
            assertTrue(String.valueOf(firstErr.getMessage()).contains("Injected row write failure in errorMap"));
            h.stopCleanly(taskId);
        }
    }

    private static TapUpdateRecordEvent zeroDateUpdateEvent(String coll) {
        DateTime zero1 = Stage6CWriteSupport.illegalDateTime();
        DateTime zero2 = Stage6CWriteSupport.illegalDateTime();
        TapUpdateRecordEvent upd = TapUpdateRecordEvent.create().table(coll)
                .before(Stage6CWriteSupport.row("_id", 1, "name", "old_name", "zero_dt", new TapDateTimeValue(zero1)))
                .after(Stage6CWriteSupport.row("_id", 1, "name", "keep_name", "zero_dt", new TapDateTimeValue(zero2)));
        upd.setContainsIllegalDate(true);
        return upd;
    }

    private static void invokeReplaceIllegalDate(HazelcastTargetPdkBaseNode node, TapRecordEvent ev) throws Exception {
        Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod("replaceIllegalDateWithNullIfNeed", TapRecordEvent.class);
        m.setAccessible(true);
        m.invoke(node, ev);
    }
}
