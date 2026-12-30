package io.tapdata.engine.it;

import com.tapdata.entity.TapdataAdjustMemoryEvent;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.WriteRecordFuncAspect;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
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

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.openWithoutDbForge();
        Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-07.3-17 dispatchTapdataEvents 按事件类名切批与 TapdataAdjustMemoryEvent 独立分流")
    void shouldSplitTapdataEventsByClassNameAndIsolateAdjustMemoryEvent() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("disp_cls");
            String coll = pair.table();
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-17", pair.sourceSpec().id, pair.targetSpec().id, List.of(coll)), h);
            cleanup.register(() -> h.stopIfRunning(taskId));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());

            HazelcastTargetPdkDataNode node = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));

            TapdataEvent r1 = Stage6CWriteSupport.tapdataEvent(TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 1, "name", "n1")));
            TapdataEvent r2 = Stage6CWriteSupport.tapdataEvent(TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 2, "name", "n2")));
            TapdataAdjustMemoryEvent adj = new TapdataAdjustMemoryEvent(TapdataAdjustMemoryEvent.DECREASE, 0.5);
            TapNewFieldEvent ddl = new TapNewFieldEvent();
            ddl.setTableId(coll);
            ddl.setNewFields(List.of(new TapField("x", "STRING")));
            TapdataEvent d1 = Stage6CWriteSupport.tapdataEvent(ddl);
            TapdataEvent r3 = Stage6CWriteSupport.tapdataEvent(TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 3, "name", "n3")));

            // 1) dispatchTapdataEvents 按 className 连续切批
            List<List<TapdataEvent>> dispatched = new ArrayList<>();
            Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod("dispatchTapdataEvents", List.class, Consumer.class);
            m.setAccessible(true);
            m.invoke(node, List.of(r1, r2, adj, d1, r3),
                    (Consumer<List<TapdataEvent>>) batch -> dispatched.add(new ArrayList<>(batch)));
            assertEquals(3, dispatched.size());
            assertEquals(List.of(r1, r2), dispatched.get(0));
            assertEquals(1, dispatched.get(1).size());
            assertTrue(dispatched.get(1).get(0) instanceof TapdataAdjustMemoryEvent);
            assertEquals(List.of(d1, r3), dispatched.get(2));

            // 2) 通过真实 processQueueConsume 队列投递 TapdataAdjustMemoryEvent 与业务 DML，验证独立路由不混写
            @SuppressWarnings("unchecked")
            LinkedBlockingQueue<TapdataEvent> procQueue = (LinkedBlockingQueue<TapdataEvent>)
                    ReflectionTestUtils.getField(node, "tapEventProcessQueue");
            assertNotNull(procQueue);
            TapdataEvent ins4 = Stage6CWriteSupport.tapdataEvent(
                    TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 4, "name", "after_adj")));
            ins4.setSyncStage(com.tapdata.entity.SyncStage.CDC);
            procQueue.offer(adj);
            procQueue.offer(ins4);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(20));
            assertEquals("after_adj", pair.targetMongo().findFirstByField(coll, "_id", 4).getString("name"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "TapdataAdjustMemoryEvent 独立路由后业务 DML 应无异常落库");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-18 MongoDB 目标非法零日期在 before/after 中受 illegal_date_acceptable 控制")
    void shouldCleanOrPreserveIllegalZeroDateInMongoByCapability() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) 未声明 illegal_date_acceptable -> 非法零日期在 INSERT 与 UPDATE before/after 均置 null，真实写入 Mongo 并回读校验
            EngineFeatureHarness.DbPair pair1 = h.mongoToMongoWithGate("ill_m_off");
            String c1 = pair1.table();
            String task1 = h.newObjectIdHex();
            TaskDto dto1 = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(task1, "s6c-073-18-off", pair1.sourceSpec().id, pair1.targetSpec().id, List.of(c1)), h);
            cleanup.register(() -> h.stopIfRunning(task1));
            h.prepareAndStartCdc(pair1, dto1, Stage6CWriteSupport.mongoIdNameFields());
            HazelcastTargetPdkDataNode node1 = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), task1, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertEquals(Boolean.FALSE, ReflectionTestUtils.getField(node1, "illegalDateAcceptable"));

            TapInsertRecordEvent ins1 = zeroDateInsertEvent(c1, 1);
            invokeReplaceIllegalDate(node1, ins1);
            assertTrue(ins1.getAfter().containsKey("zero_dt"));
            assertNull(ins1.getAfter().get("zero_dt"));
            ConnectorNode cn1 = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(task1, TaskDtoBuilder.TARGET_NODE_ID));
            WriteRecordFunction writeFn1 = cn1.getConnectorFunctions().getWriteRecordFunction();
            TapTable tbl1 = cn1.getConnectorContext().getTableMap().get(c1);
            String pol1 = Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                    cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY, "Target-Queue-Consumer");
            if (pol1 != null) {
                cn1.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_INSERT_POLICY, pol1);
            }
            try {
                writeFn1.writeRecord(cn1.getConnectorContext(), List.of(ins1), tbl1, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("清洗后 MongoDB INSERT 落库失败", t);
            }
            Document mongoDoc = pair1.targetMongo().findFirstByField(c1, "_id", 1);
            assertNotNull(mongoDoc);
            assertTrue(mongoDoc.containsKey("zero_dt") && mongoDoc.get("zero_dt") == null,
                    "未声明能力时 Mongo 落库 zero_dt 必须为 null，实际=" + mongoDoc.toJson());
            assertEquals("keep_name", mongoDoc.getString("name"));

            TapUpdateRecordEvent upd1 = zeroDateUpdateEvent(c1);
            invokeReplaceIllegalDate(node1, upd1);
            assertTrue(upd1.getBefore().containsKey("zero_dt") && upd1.getBefore().get("zero_dt") == null);
            assertTrue(upd1.getAfter().containsKey("zero_dt") && upd1.getAfter().get("zero_dt") == null);
            h.stopCleanly(task1);

            // 2) 声明 illegal_date_acceptable -> illegalDateAcceptable=true，INSERT 与 UPDATE 原样保留
            EngineFeatureHarness.DbPair pair2 = h.mongoToMongoWithGate("ill_m_on");
            String c2 = pair2.table();
            pair2.targetSpec().capabilityIds(List.of(ConnectionOptions.DML_ILLEGAL_DATE_ACCEPTABLE));
            String task2 = h.newObjectIdHex();
            TaskDto dto2 = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(task2, "s6c-073-18-on", pair2.sourceSpec().id, pair2.targetSpec().id, List.of(c2)), h);
            cleanup.register(() -> h.stopIfRunning(task2));
            h.prepareAndStartCdc(pair2, dto2, Stage6CWriteSupport.mongoIdNameFields());
            HazelcastTargetPdkDataNode node2 = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), task2, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertEquals(Boolean.TRUE, ReflectionTestUtils.getField(node2, "illegalDateAcceptable"));

            TapInsertRecordEvent ins2 = zeroDateInsertEvent(c2, 2);
            Object insOrig = ins2.getAfter().get("zero_dt");
            invokeReplaceIllegalDate(node2, ins2);
            assertSame(insOrig, ins2.getAfter().get("zero_dt"));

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
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("ill_npe");
            String coll = pair.table();
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-19", pair.sourceSpec().id, pair.targetSpec().id, List.of(coll)), h);
            cleanup.register(() -> h.stopIfRunning(taskId));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());
            HazelcastTargetPdkDataNode node = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));

            TapInsertRecordEvent strEvent = TapInsertRecordEvent.create().table(coll)
                    .after(Stage6CWriteSupport.row("_id", 1, "plain_str", "not_a_date", "other", "stay"));
            strEvent.setContainsIllegalDate(true);
            strEvent.setAfterIllegalDateFieldName(List.of("plain_str"));
            invokeReplaceIllegalDate(node, strEvent);
            assertTrue(strEvent.getAfter().containsKey("plain_str"));
            assertNull(strEvent.getAfter().get("plain_str"));
            assertEquals("stay", strEvent.getAfter().get("other"));

            // Strict XFAIL：解包 InvocationTargetException，仅精准匹配顶层 NullPointerException 且首帧为 replaceIllegalDateTime2Null
            TapInsertRecordEvent nullDtEvent = TapInsertRecordEvent.create().table(coll)
                    .after(Stage6CWriteSupport.row("_id", 2, "dt_null_inner", new TapDateTimeValue(null)));
            nullDtEvent.setContainsIllegalDate(true);
            ItAssertions.expectKnownDefect(
                    "tapdata/tapdata-baseit#144/ENG-DEF-TBD-6C-04",
                    "HazelcastTargetPdkBaseNode#replaceIllegalDateTime2Null 未判空 DateTime 对象，内部 DateTime 为 null 时抛 NullPointerException",
                    NullPointerException.class,
                    npe -> npe.getStackTrace().length > 0
                            && HazelcastTargetPdkBaseNode.class.getName().equals(npe.getStackTrace()[0].getClassName())
                            && "replaceIllegalDateTime2Null".equals(npe.getStackTrace()[0].getMethodName()),
                    () -> {
                        try {
                            invokeReplaceIllegalDate(node, nullDtEvent);
                        } catch (InvocationTargetException ite) {
                            throw ite.getCause();
                        }
                        assertTrue(nullDtEvent.getAfter().containsKey("dt_null_inner"));
                        assertNull(nullDtEvent.getAfter().get("dt_null_inner"));
                    });
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.3-20 writeRecord 局部失败 errorMap 详情日志输出与 WriteRecordFuncAspect 回调")
    void shouldPassBatchAndErrorMapWriteListResultToWriteRecordFuncAspect() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String coll = h.uniqueTable("errmap_asp");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_073_20").withDefaultTable(coll).emitErrorMapOnNextWrite(true);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_073_20").withDefaultTable(coll);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-073-20", srcSpec.id, tgtSpec.id, List.of(coll)), h);
            cleanup.register(() -> h.stopIfRunning(taskId));
            Field idF = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
            idF.setPrimaryKeyPosition(1);
            Field nameF = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, List.of(idF, nameF)))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode node = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));

            // 代理运行节点 obsLogger 开启 isDebugEnabled=true 并捕获 DEBUG 详情日志
            ObsLogger origObs = (ObsLogger) ReflectionTestUtils.getField(node, "obsLogger");
            List<String> debugLogs = new CopyOnWriteArrayList<>();
            ObsLogger debugSpy = Stage6CWriteSupport.wrapObsLogger(origObs, true, null, debugLogs);
            ReflectionTestUtils.setField(node, "obsLogger", debugSpy);
            cleanup.register(() -> ReflectionTestUtils.setField(node, "obsLogger", origObs));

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
            cleanup.register(() -> aspectManager.unregisterAspectObserver(WriteRecordFuncAspect.class, observer));

            TapInsertRecordEvent e1 = TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("id", 1, "name", "n1"));
            TapInsertRecordEvent e2 = TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("id", 2, "name", "n2"));
            Method writeRecordMethod = HazelcastTargetPdkDataNode.class.getDeclaredMethod("writeRecord", List.class, boolean.class);
            writeRecordMethod.setAccessible(true);
            writeRecordMethod.invoke(node, List.of(e1, e2), false);

            assertNotNull(capturedBatch.get());
            assertEquals(2, capturedBatch.get().size());
            assertNotNull(capturedResult.get());
            assertNotNull(capturedResult.get().getErrorMap());
            assertEquals(1, capturedResult.get().getErrorMap().size());
            Throwable firstErr = capturedResult.get().getErrorMap().values().iterator().next();
            assertTrue(String.valueOf(firstErr.getMessage()).contains("Injected row write failure in errorMap"));

            assertTrue(debugLogs.stream().anyMatch(m ->
                    m.contains("Injected row write failure in errorMap")
                            && m.contains("Error record:")
                            && m.contains("Stack trace:")),
                    "开启 DEBUG 时必须输出错误信息、错误记录与栈跟踪，实际=" + debugLogs);
            h.stopCleanly(taskId);
        }
    }

    private static TapInsertRecordEvent zeroDateInsertEvent(String coll, int id) {
        TapInsertRecordEvent ins = TapInsertRecordEvent.create().table(coll)
                .after(Stage6CWriteSupport.row("_id", id, "name", "keep_name", "zero_dt", new TapDateTimeValue(Stage6CWriteSupport.illegalDateTime())));
        ins.setContainsIllegalDate(true);
        return ins;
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
