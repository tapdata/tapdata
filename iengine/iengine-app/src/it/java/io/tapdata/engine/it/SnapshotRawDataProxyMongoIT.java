package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.PDKNodeInitAspect;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.data.Result;
import io.tapdata.modules.api.net.message.MessageEntity;
import io.tapdata.modules.api.proxy.constants.NodeType;
import io.tapdata.modules.api.proxy.data.FetchNewData;
import io.tapdata.modules.api.proxy.data.NodeSubscribeInfo;
import io.tapdata.modules.api.proxy.utils.NodeUtils;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.proxy.client.ProxySubscriptionManager;
import io.tapdata.proxy.client.SubscriptionAspectTask;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.wsclient.modules.imclient.impls.websocket.ChannelStatus;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-02.6 Webhook / RawData 被动推拉全链路落库真 MongoDB（{@code proxy-client-module} 端到端）。
 *
 * <p>覆盖 {@code ENG-02.6-07} ~ {@code ENG-02.6-12} 共 6 条 MongoDB 用例。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.6 Webhook/RawData 被动推拉落库、多任务扇出、重连重试、节点重建、断点续拉与 2500 条分页（MongoDB 真库端到端）")
class SnapshotRawDataProxyMongoIT {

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
    @DisplayName("ENG-02.6-07 Webhook/RawData 被动推拉全链路落库 MongoDB（无偏移按 taskStartTime 起步）")
    void eng02_6_07_rawDataPushPullEndToEndToMongoWithoutInitialOffset() throws Exception {
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("raw07_e2e");
            String coll = pair.table();
            String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, pair.sourceSpec().id);
            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng026-07-raw-e2e",
                    pair.sourceSpec().id, coll,
                    pair.targetSpec().id, coll,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            try (AutoCloseable hook = registerRawDmlFilter(taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, coll)) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(coll, rawFields())),
                        TaskDtoBuilder.SOURCE_NODE_ID);
                try {
                    awaitSubscribeRegistered(broker, subId);
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                            () -> !broker.client().fetchRequests().isEmpty(),
                            "进入 STATE_CALLBACK_RAW_DATA 后应发起首次无偏移 FetchNewData");

                    FetchNewData firstReq = broker.client().fetchRequests().get(0);
                    assertNull(firstReq.getOffset(), "首次无偏移不得填 offset");
                    assertNotNull(firstReq.getTaskStartTime(), "首次无偏移必须填 taskStartTime");
                    assertEquals(1000, firstReq.getLimit());

                    // 投递含 INSERT / UPDATE / DELETE 原始载荷的两批消息并经 NewDataReceived 唤醒
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 1, "alice", 10)),
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 2, "bob", 20)),
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 3, "charlie", 30))
                    ));
                    broker.pushNewDataReceived(List.of(subId));
                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 3L, Duration.ofSeconds(45));

                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("U", 1, "alice_v2", 15)),
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("D", 2, "bob", 20)),
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 4, "dave", 40))
                    ));
                    broker.pushNewDataReceived(List.of(subId));

                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200),
                            () -> pair.targetMongo().findFirstByField(coll, "id", 4) != null
                                    && pair.targetMongo().findFirstByField(coll, "id", 2) == null
                                    && "alice_v2".equals(pair.targetMongo().findFirstByField(coll, "id", 1).getString("name")),
                            "RawData I/U/D 载荷应全部落库真 MongoDB");
                    assertEquals(3L, pair.targetMongo().count(coll));
                    assertEquals(15, ((Number) pair.targetMongo().findFirstByField(coll, "id", 1).get("qty")).intValue());

                    // 核验 syncProgress.streamOffset 推进至末批 offset="off_0006"
                    ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                        String encoded = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                        Object decoded = EngineFeatureHarness.decodeJdkStreamOffset(encoded);
                        return "off_0006".equals(decoded);
                    }, "syncProgress.streamOffset 应推进至末批游标 off_0006");
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                } finally {
                    harness.stopCleanly(taskId);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-08 DAG 节点类型推导（SOURCE/TARGET/PROCESSOR）与多任务共享订阅扇出通知写入 MongoDB")
    void eng02_6_08_dagNodeTypeDerivationAndMultiTaskSharedSubscriptionFanout() throws Exception {
        // 1. 精确核验 SubscriptionAspectTask#calculateNodeType 推导 SOURCE / TARGET / PROCESSOR
        SubscriptionAspectTask typeProbe = new SubscriptionAspectTask();
        TableNode nSrc = new TableNode();
        nSrc.setId("n_src");
        TableNode nProc = new TableNode();
        nProc.setId("n_proc");
        TableNode nTgt = new TableNode();
        nTgt.setId("n_tgt");
        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(List.of(nSrc, nProc, nTgt));
        rawDag.setEdges(List.of(new Edge("n_src", "n_proc"), new Edge("n_proc", "n_tgt")));
        DAG builtDag = DAG.build(rawDag);
        assertEquals(NodeType.SOURCE, Stage6BSnapshotSupport.invokePrivate(typeProbe, "calculateNodeType",
                new Class<?>[]{Node.class}, builtDag.getNode("n_src")));
        assertEquals(NodeType.PROCESSOR, Stage6BSnapshotSupport.invokePrivate(typeProbe, "calculateNodeType",
                new Class<?>[]{Node.class}, builtDag.getNode("n_proc")));
        assertEquals(NodeType.TARGET, Stage6BSnapshotSupport.invokePrivate(typeProbe, "calculateNodeType",
                new Class<?>[]{Node.class}, builtDag.getNode("n_tgt")));

        // 2. 双任务共享同一源 connectionId 分别写入两个独立 MongoDB 集合 + 第三条尚未进入 streamRead 的占位订阅被安全忽略
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            manager.setProcessId("proc_fanout_test");

            EngineFeatureHarness.FakePdkToMongoPair pair1 = harness.fakePdkToMongoWithGate("raw08_t1");
            String coll1 = pair1.table() + "_a";
            String coll2 = pair1.table() + "_b";
            String sharedConnId = pair1.sourceSpec().id;
            String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, sharedConnId);

            String task1IdHex = harness.newObjectIdHex();
            String task2IdHex = harness.newObjectIdHex();
            TaskDto task1 = TaskDtoBuilder.buildTableSyncTask(
                    task1IdHex, "it-eng026-08-fanout-1", sharedConnId, coll1, pair1.targetSpec().id, coll1, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            TaskDto task2 = TaskDtoBuilder.buildTableSyncTask(
                    task2IdHex, "it-eng026-08-fanout-2", sharedConnId, coll2, pair1.targetSpec().id, coll2, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            // 构造已完成 PDKNodeInitAspect（进入 ProxySubscriptionManager 订阅扇出列表）但尚未进入 streamRead（streamReadConsumer==null）
            // 的第三条 SubscriptionAspectTask，证明同一 subId 下共有 3 个订阅者但仅 2 个有效拉取者
            SubscriptionAspectTask notReadyTask = new SubscriptionAspectTask();
            ReflectionTestUtils.setField(notReadyTask, "proxySubscriptionManager", manager);
            TaskDto notReadyDto = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng026-08-not-ready", sharedConnId, coll1, pair1.targetSpec().id, coll1, ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            String notReadyAssocId = "it_raw08_notready_" + Stage6BSnapshotSupport.randomSuffix();
            ConnectorNode notReadyCn = mock(ConnectorNode.class);
            when(notReadyCn.getAssociateId()).thenReturn(notReadyAssocId);
            ConnectorNodeService.getInstance().putConnectorNode(notReadyCn);

            String t1 = null;
            String t2 = null;
            try {
                notReadyTask.onStart(new TaskStartAspect().task(notReadyDto));
                DataProcessorContext notReadyCtx = mock(DataProcessorContext.class);
                when(notReadyCtx.getTaskDto()).thenReturn(notReadyDto);
                when(notReadyCtx.getNode()).thenReturn((Node) notReadyDto.getDag().getNode(TaskDtoBuilder.SOURCE_NODE_ID));
                when(notReadyCtx.getPdkAssociateId()).thenReturn(notReadyAssocId);
                Stage6BSnapshotSupport.invokePrivate(notReadyTask, "handlePDKNodeInit",
                        new Class<?>[]{PDKNodeInitAspect.class},
                        new PDKNodeInitAspect().dataProcessorContext(notReadyCtx));

                try (AutoCloseable hook1 = registerRawDmlFilter(task1IdHex, TaskDtoBuilder.SOURCE_NODE_ID, coll1);
                     AutoCloseable hook2 = registerRawDmlFilter(task2IdHex, TaskDtoBuilder.SOURCE_NODE_ID, coll2)) {
                    t1 = Stage6BSnapshotSupport.prepareAndSubmit(
                            harness, pair1.sourceSpec(), pair1.targetSpec(), task1,
                            List.of(TaskFixture.TableModelSpec.table(coll1, rawFields())),
                            TaskDtoBuilder.SOURCE_NODE_ID);
                    harness.runtime().awaitTaskStatus(t1, 90, TaskDto.STATUS_RUNNING);
                    t2 = Stage6BSnapshotSupport.prepareAndSubmit(
                            harness, pair1.sourceSpec(), pair1.targetSpec(), task2,
                            List.of(TaskFixture.TableModelSpec.table(coll2, rawFields())),
                            TaskDtoBuilder.SOURCE_NODE_ID);
                    harness.runtime().awaitTaskStatus(t2, 90, TaskDto.STATUS_RUNNING);

                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100), () -> {
                        broker.triggerSyncSubscribeIdsNow();
                        List<?> list = manager.getTypeConnectionIdSubscribeInfosMap().get(subId);
                        return list != null && list.size() == 3 && broker.client().fetchRequests().size() >= 2;
                    }, "同一 subId 必须同时包含 3 个订阅者（2 运行任务 + 1 未就绪节点）且仅 2 个有效拉取者发起初始拉取");

                    assertEquals(3, manager.getTypeConnectionIdSubscribeInfosMap().get(subId).size(),
                            "扇出列表必须包含全部 3 个订阅者");

                    // 验证 syncSubscribeIds 同时上报了 processId_<id>
                    boolean hasProcessIdKey = broker.client().subscribeInfos().stream()
                            .anyMatch(info -> info.getSubscribeIds() != null
                                    && info.getSubscribeIds().contains("processId_proc_fanout_test")
                                    && info.getSubscribeIds().contains(subId));
                    assertTrue(hasProcessIdKey, "NodeSubscribeInfo 必须包含 processId_<id> 与共享 subId");

                    int fetchesBeforeFanout = broker.client().fetchRequests().size();
                    // 单次 NewDataReceived 唤醒：3 订阅者收到扇出通知，仅 2 个有效消费者拉取并落库各自 MongoDB 集合，第 3 个安全忽略
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 101, "fanout_1", 1)),
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 102, "fanout_2", 2))
                    ));
                    broker.pushNewDataReceived(List.of(subId));

                    EngineFeatureHarness.awaitMongoCount(pair1.targetMongo(), coll1, 2L, Duration.ofSeconds(45));
                    EngineFeatureHarness.awaitMongoCount(pair1.targetMongo(), coll2, 2L, Duration.ofSeconds(45));
                    assertEquals("fanout_1", pair1.targetMongo().findFirstByField(coll1, "id", 101).getString("name"));
                    assertEquals("fanout_2", pair1.targetMongo().findFirstByField(coll2, "id", 102).getString("name"));
                    // 仅 2 个有效拉取者各拉 1 非空批 + 1 空批收口（共 4 次），未就绪第三订阅者不触发任何拉取
                    ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                            () -> broker.client().fetchRequests().size() == fetchesBeforeFanout + 4,
                            "2 个有效拉取者应各发起 1 非空批 + 1 空批共 4 次拉取，未就绪第 3 订阅者不发请求");
                    assertFalse(((AtomicBoolean) ReflectionTestUtils.getField(notReadyTask, "isFetchingNewData")).get(),
                            "未就绪第 3 订阅者不得保留 isFetchingNewData=true");
                    assertTrue(harness.tm().getErrorEvents(t1).isEmpty());
                    assertTrue(harness.tm().getErrorEvents(t2).isEmpty());
                }
            } finally {
                notReadyTask.onStop(new io.tapdata.aspect.TaskStopAspect());
                ConnectorNodeService.getInstance().removeConnectorNode(notReadyAssocId);
                if (t1 != null) {
                    harness.stopCleanly(t1);
                }
                if (t2 != null) {
                    harness.stopCleanly(t2);
                }
                pair1.targetMongo().dropCollection(coll1);
                pair1.targetMongo().dropCollection(coll2);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-09 ChannelStatus.STATUS_CONNECTED 重连后自动重同步订阅集与失败自重试恢复落库 MongoDB")
    void eng02_6_09_reconnectResyncSubscribeIdsWithRetryAndResumeToMongo() throws Exception {
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("raw09_reconn");
            String coll = pair.table();
            String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, pair.sourceSpec().id);
            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng026-09-reconnect",
                    pair.sourceSpec().id, coll,
                    pair.targetSpec().id, coll,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            try (AutoCloseable hook = registerRawDmlFilter(taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, coll)) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(coll, rawFields())),
                        TaskDtoBuilder.SOURCE_NODE_ID);
                try {
                    awaitSubscribeRegistered(broker, subId);
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                            () -> !broker.client().fetchRequests().isEmpty(), "等待进入 RawData 推拉阶段");

                    // 1. 第一批数据落库 MongoDB（offset=off_0001）
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 1, "before_reconnect", 10))
                    ));
                    broker.pushNewDataReceived(List.of(subId));
                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                    // 2. 模拟通道重连：首次 syncSubscribeIds 返回 code=500，第二次抛异常，第三次返回 code=1 更新 lastSyncTime
                    long prevLastSyncTime = (Long) ReflectionTestUtils.getField(manager, "lastSyncTime");
                    AtomicInteger retryAttempts = new AtomicInteger(0);
                    broker.client().onSubscribe(info -> {
                        int n = retryAttempts.incrementAndGet();
                        if (n == 1) {
                            return CompletableFuture.completedFuture(new Result().code(500).description("temp_fail"));
                        }
                        if (n == 2) {
                            return CompletableFuture.failedFuture(new RuntimeException("temp_net_err"));
                        }
                        return CompletableFuture.completedFuture(new Result().code(1));
                    });

                    broker.pushStatus(ChannelStatus.STATUS_CONNECTED);
                    ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(100),
                            () -> retryAttempts.get() >= 3
                                    && ((Long) ReflectionTestUtils.getField(manager, "lastSyncTime")) > prevLastSyncTime,
                            "STATUS_CONNECTED 重连后遇到 code!=1 与异常必须自动自重试直至 code=1 更新 lastSyncTime，当前重试=" + retryAttempts.get());

                    // 3. 重连恢复后新通知从 off_0001 续拉第 2 批落库 MongoDB，不重放历史批
                    int fetchesBeforeNew = broker.client().fetchRequests().size();
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 2, "after_reconnect", 20))
                    ));
                    broker.pushNewDataReceived(List.of(subId));

                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
                    assertEquals("after_reconnect", pair.targetMongo().findFirstByField(coll, "id", 2).getString("name"));
                    assertEquals("off_0001", broker.client().fetchRequests().get(fetchesBeforeNew).getOffset(),
                            "重连恢复后必须从 off_0001 续拉不得重放历史批");
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                } finally {
                    harness.stopCleanly(taskId);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-10 运行时 PDKNodeInitAspect 节点重建替换映射与持续消费落库 MongoDB")
    void eng02_6_10_runtimePdkNodeRebuildMappingAndContinuousMongoConsumption() throws Exception {
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("raw10_rebuild");
            String coll = pair.table();
            String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, pair.sourceSpec().id);
            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng026-10-pdk-rebuild",
                    pair.sourceSpec().id, coll,
                    pair.targetSpec().id, coll,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            AtomicReference<DataProcessorContext> capturedCtx = new AtomicReference<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn ->
                            cn.getConnectorFunctions().supportRawDataCallbackFilterFunctionV2((c, tables, content) -> List.of(toDmlEvent(coll, content))))) {
                io.tapdata.entity.aspect.AspectObserver<PDKNodeInitAspect> ctxGrabber = aspect -> {
                    if (aspect != null && aspect.getDataProcessorContext() != null
                            && aspect.getDataProcessorContext().getTaskDto() != null
                            && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                            && TaskDtoBuilder.SOURCE_NODE_ID.equals(aspect.getDataProcessorContext().getNode().getId())) {
                        capturedCtx.set(aspect.getDataProcessorContext());
                    }
                };
                io.tapdata.entity.aspect.AspectManager am = InstanceFactory.instance(io.tapdata.entity.aspect.AspectManager.class);
                am.registerAspectObserver(PDKNodeInitAspect.class, 2, ctxGrabber);
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(coll, rawFields())),
                        TaskDtoBuilder.SOURCE_NODE_ID);
                try {
                    awaitSubscribeRegistered(broker, subId);
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                            () -> capturedCtx.get() != null && !broker.client().fetchRequests().isEmpty(),
                            "等待源节点初始化并进入 RawData 拉取");

                    // 1. 首批消息落库真 MongoDB
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 1, "before_rebuild", 1))
                    ));
                    broker.pushNewDataReceived(List.of(subId));
                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                    // 2. 运行期模拟源节点重建：新 associateId 关联新 ConnectorNode 并再次发布 PDKNodeInitAspect
                    DataProcessorContext liveCtx = capturedCtx.get();
                    String origAssocId = liveCtx.getPdkAssociateId();
                    ConnectorNode origCn = ConnectorNodeService.getInstance().getConnectorNode(origAssocId);
                    String rebuiltAssocId = origAssocId + "_rebuilt";
                    ConnectorNode rebuiltCn = mock(ConnectorNode.class);
                    when(rebuiltCn.getAssociateId()).thenReturn(rebuiltAssocId);
                    when(rebuiltCn.getConnectorFunctions()).thenReturn(origCn.getConnectorFunctions());
                    when(rebuiltCn.getConnectorContext()).thenReturn(origCn.getConnectorContext());
                    org.mockito.Mockito.doAnswer(inv -> {
                        ((Runnable) inv.getArgument(0)).run();
                        return null;
                    }).when(rebuiltCn).applyClassLoaderContext(org.mockito.ArgumentMatchers.any(Runnable.class));
                    ConnectorNodeService.getInstance().putConnectorNode(rebuiltCn);
                    try {
                        liveCtx.setPdkAssociateId(rebuiltAssocId);
                        am.executeAspect(new PDKNodeInitAspect().dataProcessorContext(liveCtx));

                        // 验证任务订阅保持有效且新消息经最新 associateId 对应连接器过滤落库 MongoDB
                        broker.client().enqueueMessages(subId, List.of(
                                Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 2, "after_rebuild", 2))
                        ));
                        broker.pushNewDataReceived(List.of(subId));
                        EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
                        assertEquals("after_rebuild", pair.targetMongo().findFirstByField(coll, "id", 2).getString("name"));
                        assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

                        // Strict XFAIL 锁住真实缺陷：SubscriptionAspectTask#handlePDKNodeInit:237 将替换逻辑错误缩进在 if (pdkNodeList == null) 内，重建后 nodeIdPDKNodeMap 未替换为新 ConnectorNode
                        @SuppressWarnings("unchecked")
                        Map<String, Object> taskInfoMap = (Map<String, Object>) ReflectionTestUtils.getField(manager, "taskIdTaskSubscribeInfoMap");
                        Object taskSubInfo = taskInfoMap.get(taskId);
                        assertNotNull(taskSubInfo);
                        @SuppressWarnings("unchecked")
                        Map<String, Object> nodeIdPdkMap = (Map<String, Object>) ReflectionTestUtils.getField(taskSubInfo, "nodeIdPDKNodeMap");
                        ItAssertions.expectKnownDefectAssertion(
                                "tapdata/tapdata-baseit#121/ENG-DEF-TBD-6B-07",
                                "SubscriptionAspectTask#handlePDKNodeInit:237 将节点重建替换逻辑缩进在 if (pdkNodeList == null) 内导致二次 PDKNodeInitAspect 跳过替换",
                                "nodeIdPDKNodeMap 应替换为重建后的新 ConnectorNode",
                                () -> assertSame(rebuiltCn, nodeIdPdkMap.get(TaskDtoBuilder.SOURCE_NODE_ID),
                                        "nodeIdPDKNodeMap 应替换为重建后的新 ConnectorNode"));
                    } finally {
                        liveCtx.setPdkAssociateId(origAssocId);
                        ConnectorNodeService.getInstance().removeConnectorNode(rebuiltAssocId);
                    }
                } finally {
                    am.unregisterAspectObserver(PDKNodeInitAspect.class, ctxGrabber);
                    harness.stopCleanly(taskId);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-11 停机重启从持久化字符串 streamOffset 断点续拉写入 MongoDB 零重零漏")
    void eng02_6_11_restartFromPersistedStringStreamOffsetWithoutReplay() throws Exception {
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("raw11_resume");
            String coll = pair.table();
            String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, pair.sourceSpec().id);
            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng026-11-restart-resume",
                    pair.sourceSpec().id, coll,
                    pair.targetSpec().id, coll,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            try (AutoCloseable hook = registerRawDmlFilter(taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, coll)) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(coll, rawFields())),
                        TaskDtoBuilder.SOURCE_NODE_ID);
                try {
                    awaitSubscribeRegistered(broker, subId);
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                            () -> !broker.client().fetchRequests().isEmpty(), "等待第一阶段进入拉取");

                    // 第一阶段：写入 2 条数据（推进至 off_0002）并等 syncProgress.streamOffset 落盘 MockTM
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 1, "phase1_a", 1)),
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 2, "phase1_b", 2))
                    ));
                    broker.pushNewDataReceived(List.of(subId));
                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2L, Duration.ofSeconds(45));
                    ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                        String encoded = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                        return "off_0002".equals(EngineFeatureHarness.decodeJdkStreamOffset(encoded));
                    }, "停机前 syncProgress.streamOffset 必须持久化为 off_0002");

                    // 优雅停机（确认 onStop 反注册）
                    harness.stopCleanly(taskId);
                    broker.triggerSyncSubscribeIdsNow();
                    @SuppressWarnings("unchecked")
                    Map<String, ?> taskMap = (Map<String, ?>) ReflectionTestUtils.getField(manager, "taskIdTaskSubscribeInfoMap");
                    assertFalse(taskMap.containsKey(taskId), "停机后必须反注册订阅");

                    // 停机期间积压第 3 条消息（off_0003）
                    int fetchIdxBeforeRestart = broker.client().fetchRequests().size();
                    broker.client().enqueueMessages(subId, List.of(
                            Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", 3, "phase2_c", 3))
                    ));

                    // 不重置重启任务，从持久化 streamOffset="off_0002" 断点续拉
                    harness.runtime().resubmitExistingTask(taskId);
                    harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(150),
                            () -> broker.client().fetchRequests().size() > fetchIdxBeforeRestart,
                            "重启后应发起断点续拉 FetchNewData");

                    FetchNewData resumeReq = broker.client().fetchRequests().get(fetchIdxBeforeRestart);
                    assertEquals("off_0002", resumeReq.getOffset(), "重启后首条 FetchNewData 必须携带持久化 offset='off_0002'");
                    assertNull(resumeReq.getTaskStartTime(), "携带持久化 offset 时不得再填 taskStartTime");

                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 3L, Duration.ofSeconds(45));
                    assertEquals("phase1_a", pair.targetMongo().findFirstByField(coll, "id", 1).getString("name"));
                    assertEquals("phase1_b", pair.targetMongo().findFirstByField(coll, "id", 2).getString("name"));
                    assertEquals("phase2_c", pair.targetMongo().findFirstByField(coll, "id", 3).getString("name"));
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                } finally {
                    harness.stopCleanly(taskId);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-12 超单批 1000 条（2500 条）连续分页拉取、游标递增与末批空载收口写入 MongoDB")
    void eng02_6_12_over1000Batch2500ContinuousPaginationAndEmptyBatchStopToMongo() throws Exception {
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            EngineFeatureHarness.FakePdkToMongoPair pair = harness.fakePdkToMongoWithGate("raw12_2500");
            String coll = pair.table();
            String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, pair.sourceSpec().id);
            String taskIdHex = harness.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskIdHex, "it-eng026-12-2500-pagination",
                    pair.sourceSpec().id, coll,
                    pair.targetSpec().id, coll,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

            try (AutoCloseable hook = registerRawDmlFilter(taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, coll)) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(coll, rawFields())),
                        TaskDtoBuilder.SOURCE_NODE_ID);
                try {
                    awaitSubscribeRegistered(broker, subId);
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100),
                            () -> !broker.client().fetchRequests().isEmpty(), "等待首轮空批收口");

                    int baselineFetches = broker.client().fetchRequests().size();
                    // 代理端一次积压 2500 条消息
                    List<MessageEntity> backlog = new ArrayList<>(2500);
                    for (int i = 1; i <= 2500; i++) {
                        backlog.add(Stage6BSnapshotSupport.rawMessage(subId, dmlPayload("I", i, "item_" + i, i)));
                    }
                    broker.client().enqueueMessages(subId, backlog);

                    // 单次 NewDataReceived 唤醒，验证自动按 limit=1000 连续拉取 3 个非空批（1000+1000+500）+ 第 4 次空批收口
                    broker.pushNewDataReceived(List.of(subId));

                    EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 2500L, Duration.ofSeconds(90));
                    ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                            () -> broker.client().fetchRequests().size() >= baselineFetches + 4,
                            "2500 条应触发 3 个非空批 + 1 个空批收口共 4 次 FetchNewData");

                    List<FetchNewData> afterFetches = broker.client().fetchRequests().subList(baselineFetches, broker.client().fetchRequests().size());
                    assertEquals(4, afterFetches.size(), "空批收口后严禁继续空轮询，实际请求数=" + afterFetches.size());
                    assertEquals(1000, afterFetches.get(0).getLimit());
                    assertEquals("off_1000", afterFetches.get(1).getOffset());
                    assertEquals("off_2000", afterFetches.get(2).getOffset());
                    assertEquals("off_2500", afterFetches.get(3).getOffset());

                    // 确认 isFetchingNewData 已归位 false
                    @SuppressWarnings("unchecked")
                    Map<String, Object> taskInfoMap = (Map<String, Object>) ReflectionTestUtils.getField(manager, "taskIdTaskSubscribeInfoMap");
                    Object subInfo = taskInfoMap.get(taskId);
                    SubscriptionAspectTask aspectTask = (SubscriptionAspectTask) ReflectionTestUtils.getField(subInfo, "subscriptionAspectTask");
                    AtomicBoolean isFetching = (AtomicBoolean) ReflectionTestUtils.getField(aspectTask, "isFetchingNewData");
                    assertFalse(isFetching.get(), "第 4 次空批收口后 isFetchingNewData 必须归位 false");

                    // 全量拉回目标 MongoDB 全部 2500 条文档，逐条校验顺序与全部字段内容零漏零错
                    List<Document> allTargetDocs = pair.targetMongo().collection(coll)
                            .find()
                            .sort(new Document("id", 1))
                            .into(new ArrayList<>(2500));
                    assertEquals(2500, allTargetDocs.size(), "目标 MongoDB 必须精确落库 2500 条文档");
                    for (int i = 1; i <= 2500; i++) {
                        Document d = allTargetDocs.get(i - 1);
                        assertEquals(i, ((Number) d.get("id")).intValue(), "第 " + i + " 条文档 id 顺序错位");
                        assertEquals("item_" + i, d.getString("name"), "第 " + i + " 条文档 name 不符");
                        assertEquals(i, ((Number) d.get("qty")).intValue(), "第 " + i + " 条文档 qty 不符");
                    }
                    ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200), () -> {
                        String encoded = EngineFeatureHarness.extractLatestStreamOffset(harness.tm(), taskId);
                        return "off_2500".equals(EngineFeatureHarness.decodeJdkStreamOffset(encoded));
                    }, "最新持久化 streamOffset 应收敛为 off_2500");
                    assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                } finally {
                    harness.stopCleanly(taskId);
                }
            }
        }
    }

    private AutoCloseable registerRawDmlFilter(String taskIdHex, String nodeId, String table) {
        return Stage6BSnapshotSupport.hookSourceConnectorOnInit(taskIdHex, nodeId, cn ->
                cn.getConnectorFunctions().supportRawDataCallbackFilterFunctionV2((ctx, tables, content) ->
                        List.of(toDmlEvent(table, content))));
    }

    private static TapEvent toDmlEvent(String table, Map<String, Object> content) {
        String op = String.valueOf(content.getOrDefault("op", "I"));
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("id", content.get("id"));
        data.put("name", content.get("name"));
        data.put("qty", content.get("qty"));
        long now = System.currentTimeMillis();
        if ("D".equals(op)) {
            TapDeleteRecordEvent d = TapDeleteRecordEvent.create().table(table).before(data).referenceTime(now);
            d.setTime(now);
            return d;
        }
        if ("U".equals(op)) {
            Map<String, Object> before = new LinkedHashMap<>();
            before.put("id", content.get("id"));
            TapUpdateRecordEvent u = TapUpdateRecordEvent.create().table(table).before(before).after(data).referenceTime(now);
            u.setTime(now);
            return u;
        }
        TapInsertRecordEvent ins = TapInsertRecordEvent.create().table(table).after(data).referenceTime(now);
        ins.setTime(now);
        return ins;
    }

    private static Map<String, Object> dmlPayload(String op, int id, String name, int qty) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("op", op);
        m.put("id", id);
        m.put("name", name);
        m.put("qty", qty);
        return m;
    }

    private static List<Field> rawFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10}", false, 2);
        Field qty = TaskFixture.field("qty", "INT", "{\"type\":8}", false, 3);
        return List.of(id, name, qty);
    }

    private static void awaitSubscribeRegistered(Stage6BSnapshotSupport.ProxyBrokerSession broker, String subId) {
        ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(100), () -> {
            broker.triggerSyncSubscribeIdsNow();
            return broker.manager().getTypeConnectionIdSubscribeInfosMap().containsKey(subId);
        }, "等待订阅 " + subId + " 注册到 ProxySubscriptionManager");
    }
}
