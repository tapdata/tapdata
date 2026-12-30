package io.tapdata.engine.it;

import com.tapdata.constant.ConfigurationCenter;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.LoginSuccessfullyAspect;
import io.tapdata.aspect.PDKNodeInitAspect;
import io.tapdata.aspect.StreamReadFuncAspect;
import io.tapdata.aspect.TaskStartAspect;
import io.tapdata.aspect.TaskStopAspect;
import io.tapdata.aspect.supervisor.DisposableThreadGroupAspect;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.data.Data;
import io.tapdata.modules.api.net.data.FileMeta;
import io.tapdata.modules.api.net.data.IncomingData;
import io.tapdata.modules.api.net.data.Result;
import io.tapdata.modules.api.net.data.TransferFileMessage;
import io.tapdata.modules.api.net.error.NetErrors;
import io.tapdata.modules.api.net.message.EngineMessageResultEntity;
import io.tapdata.modules.api.net.message.MessageEntity;
import io.tapdata.modules.api.pdk.PDKUtils;
import io.tapdata.modules.api.proxy.constants.NodeType;
import io.tapdata.modules.api.proxy.data.CommandReceived;
import io.tapdata.modules.api.proxy.data.FetchNewData;
import io.tapdata.modules.api.proxy.data.FetchNewDataResult;
import io.tapdata.modules.api.proxy.data.ServiceCallerReceived;
import io.tapdata.modules.api.proxy.utils.NodeUtils;
import io.tapdata.modules.api.service.SkeletonService;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.consumer.StreamReadOneByOneConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.message.CommandInfo;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.proxy.client.LoginSuccessfullyObserver;
import io.tapdata.proxy.client.ProxySubscriptionManager;
import io.tapdata.proxy.client.SubscriptionAspectTask;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-02.6 Webhook / RawData 被动推拉读协议契约（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-02.6-01} ~ {@code ENG-02.6-06} 共 6 条零外库用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.6 RawData V2/V1 路由、FetchNewData 游标防重入、并发补拉、异常唤醒与远程指令回包（Fake-PDK 零外库）")
class SnapshotRawDataProxyFakePdkIT {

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
    @DisplayName("ENG-02.6-01 RawDataCallbackFilterFunctionV2 优先于 V1 路由与批量/逐条双消费者分发")
    void eng02_6_01_filterV2PriorityOverV1AndBatchVsOneByOneConsumers() {
        ProxySubscriptionManager manager = Stage6BSnapshotSupport.newIsolatedProxyManager();
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            // 1. 同时提供 V1 和 V2 + StreamReadConsumer（批量） -> 仅调 V2 不调 V1
            AtomicInteger v1Calls = new AtomicInteger();
            AtomicInteger v2Calls = new AtomicInteger();
            ConnectorFunctions bothFuncs = new ConnectorFunctions();
            bothFuncs.supportRawDataCallbackFilterFunction((ctx, content) -> {
                v1Calls.incrementAndGet();
                return List.of(toInsert("orders", content));
            });
            bothFuncs.supportRawDataCallbackFilterFunctionV2((ctx, tables, content) -> {
                v2Calls.incrementAndGet();
                return List.of(toInsert(tables.get(0), content));
            });

            List<List<TapEvent>> receivedBatches = new CopyOnWriteArrayList<>();
            List<Object> receivedOffsets = new CopyOnWriteArrayList<>();
            SubscriptionAspectTask taskV2 = createWiredSubscriptionTask(manager, "conn_v2", "src_v2", "orders", bothFuncs);
            SubscriptionAspectTask taskV1 = null;
            try {
                String subIdV2 = NodeUtils.typeConnectionId(NodeType.SOURCE, "conn_v2");
                broker.client().enqueueMessages(subIdV2, List.of(
                        Stage6BSnapshotSupport.rawMessage(subIdV2, Stage6BSnapshotSupport.row(1, "v2_a")),
                        Stage6BSnapshotSupport.rawMessage(subIdV2, Stage6BSnapshotSupport.row(2, "v2_b"))
                ));

                StreamReadFuncAspect batchAspect = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(taskV2))
                        .tables(List.of("orders"))
                        .offsetState(null)
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadConsumer.create((events, off) -> {
                            receivedBatches.add(new ArrayList<>(events));
                            receivedOffsets.add(off);
                        }));
                invokeHandleStreamRead(taskV2, batchAspect);

                assertEquals(0, v1Calls.get(), "同时存在 V2 与 V1 时严禁调用 V1");
                assertEquals(2, v2Calls.get(), "V2 应对每条消息各调用一次");
                assertEquals(1, receivedBatches.size(), "StreamReadConsumer 应整批收到 1 次（2 条）");
                assertEquals(2, receivedBatches.get(0).size());
                assertEquals("off_0002", receivedOffsets.get(0));
                assertEquals("off_0002", ReflectionTestUtils.getField(taskV2, "currentOffset"));

                // 空 messages 返回不同游标哨兵，验证既不调用 consumer 也不覆盖 currentOffset
                int batchesBeforeEmpty = receivedBatches.size();
                broker.client().onFetch(fetch -> CompletableFuture.completedFuture(new Result().code(1).message(
                        new FetchNewDataResult().offset("cursor_empty_sentinel").messages(Collections.emptyList()))));
                taskV2.enableFetchingNewData(subIdV2);
                assertEquals(batchesBeforeEmpty, receivedBatches.size(), "空 messages 不应再次调用 consumer");
                assertEquals("off_0002", ReflectionTestUtils.getField(taskV2, "currentOffset"),
                        "空 messages 即使返回新游标哨兵也不得覆盖 currentOffset");
                broker.client().onFetch(null);

                // 2. 仅提供 V1 + StreamReadOneByOneConsumer（逐条） -> 调 V1 并逐条分发
                AtomicInteger onlyV1Calls = new AtomicInteger();
                ConnectorFunctions v1OnlyFuncs = new ConnectorFunctions();
                v1OnlyFuncs.supportRawDataCallbackFilterFunction((ctx, content) -> {
                    onlyV1Calls.incrementAndGet();
                    return List.of(toInsert("orders", content));
                });

                List<TapEvent> oneByOneEvents = new CopyOnWriteArrayList<>();
                List<Object> oneByOneOffsets = new CopyOnWriteArrayList<>();
                taskV1 = createWiredSubscriptionTask(manager, "conn_v1", "src_v1", "orders", v1OnlyFuncs);
                String subIdV1 = NodeUtils.typeConnectionId(NodeType.SOURCE, "conn_v1");
                broker.client().enqueueMessages(subIdV1, List.of(
                        Stage6BSnapshotSupport.rawMessage(subIdV1, Stage6BSnapshotSupport.row(10, "v1_a")),
                        Stage6BSnapshotSupport.rawMessage(subIdV1, Stage6BSnapshotSupport.row(11, "v1_b"))
                ));
                StreamReadFuncAspect oboAspect = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(taskV1))
                        .tables(List.of("orders"))
                        .offsetState(null)
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadOneByOneConsumer.create((ev, off) -> {
                            oneByOneEvents.add(ev);
                            oneByOneOffsets.add(off);
                        }));
                invokeHandleStreamRead(taskV1, oboAspect);

                assertEquals(2, onlyV1Calls.get(), "仅提供 V1 时应调用 V1 两次");
                assertEquals(2, oneByOneEvents.size(), "StreamReadOneByOneConsumer 应逐条收到 2 个事件");
                assertEquals(List.of("off_0002", "off_0002"), oneByOneOffsets);
            } finally {
                taskV2.onStop(new TaskStopAspect());
                releaseWiredConnector(taskV2);
                if (taskV1 != null) {
                    taskV1.onStop(new TaskStopAspect());
                    releaseWiredConnector(taskV1);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-02 FetchNewData(limit=1000) 游标推进、无偏移按 taskStartTime 起步与防重入")
    void eng02_6_02_fetchNewDataCursorAdvanceTaskStartTimeAndReentrancyGuard() {
        ProxySubscriptionManager manager = Stage6BSnapshotSupport.newIsolatedProxyManager();
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            ConnectorFunctions fns = new ConnectorFunctions();
            fns.supportRawDataCallbackFilterFunctionV2((ctx, tables, content) -> List.of(toInsert("orders", content)));

            // 1. 无偏移 / 非 String 偏移：按 taskStartTime 起步、limit=1000、service="engine"、连续多批拉至空批
            long beforeStartMs = System.currentTimeMillis();
            SubscriptionAspectTask taskNoOff = createWiredSubscriptionTask(manager, "conn_nooff", "src_nooff", "orders", fns);
            long afterStartMs = System.currentTimeMillis();
            SubscriptionAspectTask taskStrOff = null;
            try {
                Long expectedStartTime = (Long) ReflectionTestUtils.getField(taskNoOff, "taskStartTime");
                assertNotNull(expectedStartTime);
                assertTrue(expectedStartTime >= beforeStartMs && expectedStartTime <= afterStartMs,
                        "SubscriptionAspectTask.taskStartTime 必须记录 onStart 时刻");

                String subId1 = NodeUtils.typeConnectionId(NodeType.SOURCE, "conn_nooff");
                AtomicInteger batchRound = new AtomicInteger(0);
                broker.client().onFetch(fetch -> {
                    int r = batchRound.incrementAndGet();
                    if (r == 1) {
                        return CompletableFuture.completedFuture(new Result().code(1).message(
                                new FetchNewDataResult().offset("cursor_1").messages(List.of(
                                        Stage6BSnapshotSupport.rawMessage(subId1, Stage6BSnapshotSupport.row(1, "p1"))))));
                    }
                    if (r == 2) {
                        return CompletableFuture.completedFuture(new Result().code(1).message(
                                new FetchNewDataResult().offset("cursor_2").messages(List.of(
                                        Stage6BSnapshotSupport.rawMessage(subId1, Stage6BSnapshotSupport.row(2, "p2"))))));
                    }
                    return CompletableFuture.completedFuture(new Result().code(1).message(
                            new FetchNewDataResult().offset("cursor_empty_3").messages(Collections.emptyList())));
                });

                StreamReadFuncAspect aspect1 = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(taskNoOff))
                        .tables(List.of("orders"))
                        .offsetState(Map.of("non_string", 123))
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadConsumer.create((e, o) -> {
                        }));
                invokeHandleStreamRead(taskNoOff, aspect1);

                List<FetchNewData> reqs1 = broker.client().fetchRequests();
                assertEquals(3, reqs1.size(), "两非空批 + 一空批收口应发起 3 次 FetchNewData");
                assertEquals(1000, reqs1.get(0).getLimit());
                assertEquals("engine", reqs1.get(0).getService());
                assertNull(reqs1.get(0).getOffset(), "非 String offsetState 首次必须不传 offset");
                assertEquals(expectedStartTime, reqs1.get(0).getTaskStartTime(),
                        "首次无 offset 必须精确携带 onStart 记录的 taskStartTime");
                assertEquals("cursor_1", reqs1.get(1).getOffset());
                assertNull(reqs1.get(1).getTaskStartTime());
                assertEquals("cursor_2", reqs1.get(2).getOffset());
                assertEquals("cursor_2", ReflectionTestUtils.getField(taskNoOff, "currentOffset"),
                        "空批返回不同游标哨兵 cursor_empty_3 不得覆盖已确认的 cursor_2");

                // 二次重入 STATE_CALLBACK_RAW_DATA 不得重复发起拉取
                invokeHandleStreamRead(taskNoOff, aspect1);
                assertEquals(3, broker.client().fetchRequests().size(), "二次重入 STATE_CALLBACK_RAW_DATA 严禁重发 FetchNewData");

                // 2. String offsetState：仅填 offset 不填 taskStartTime
                taskStrOff = createWiredSubscriptionTask(manager, "conn_stroff", "src_stroff", "orders", fns);
                broker.client().onFetch(fetch -> CompletableFuture.completedFuture(new Result().code(1).message(
                        new FetchNewDataResult().offset("cursor_empty_str").messages(Collections.emptyList()))));
                int beforeCount = broker.client().fetchRequests().size();
                StreamReadFuncAspect aspect2 = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(taskStrOff))
                        .tables(List.of("orders"))
                        .offsetState("saved_cursor_99")
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadConsumer.create((e, o) -> {
                        }));
                invokeHandleStreamRead(taskStrOff, aspect2);
                FetchNewData strReq = broker.client().fetchRequests().get(beforeCount);
                assertEquals("saved_cursor_99", strReq.getOffset(), "String offsetState 必须直接作为 offset 下发");
                assertNull(strReq.getTaskStartTime(), "有 String offset 时不得下发 taskStartTime");
            } finally {
                taskNoOff.onStop(new TaskStopAspect());
                releaseWiredConnector(taskNoOff);
                if (taskStrOff != null) {
                    taskStrOff.onStop(new TaskStopAspect());
                    releaseWiredConnector(taskStrOff);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-03 needFetchingNewData 并发通知防丢机制（拉取在途到达通知必触发补拉）")
    void eng02_6_03_needFetchingNewDataPreventsLostNotificationsDuringInFlightFetch() {
        ProxySubscriptionManager manager = Stage6BSnapshotSupport.newIsolatedProxyManager();
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            ConnectorFunctions fns = new ConnectorFunctions();
            fns.supportRawDataCallbackFilterFunctionV2((ctx, tables, content) -> List.of(toInsert("orders", content)));

            SubscriptionAspectTask task = createWiredSubscriptionTask(manager, "conn_inflight", "src_inflight", "orders", fns);
            try {
                String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, "conn_inflight");
                CompletableFuture<Result> firstInFlight = new CompletableFuture<>();
                CompletableFuture<Result> secondInFlight = new CompletableFuture<>();
                AtomicInteger callSeq = new AtomicInteger(0);

                broker.client().onFetch(fetch -> {
                    int c = callSeq.incrementAndGet();
                    if (c == 1) {
                        return firstInFlight;
                    }
                    if (c == 2) {
                        return secondInFlight;
                    }
                    return CompletableFuture.completedFuture(new Result().code(1).message(
                            new FetchNewDataResult().offset(fetch.getOffset()).messages(Collections.emptyList())));
                });

                StreamReadFuncAspect aspect = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(task))
                        .tables(List.of("orders"))
                        .offsetState(null)
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadConsumer.create((e, o) -> {
                        }));
                invokeHandleStreamRead(task, aspect);

                assertEquals(1, callSeq.get(), "首轮拉取已在途");
                AtomicBoolean isFetching = (AtomicBoolean) ReflectionTestUtils.getField(task, "isFetchingNewData");
                assertTrue(isFetching.get());

                // 首轮在途期间触发新数据通知：不得并发重发，仅置 needFetchingNewData=true
                task.enableFetchingNewData(subId);
                assertEquals(1, callSeq.get(), "在途期间 enableFetchingNewData 不得并发重发请求");
                assertEquals(Boolean.TRUE, ReflectionTestUtils.getField(task, "needFetchingNewData"));

                // 首轮返回空 messages -> 检测到 needFetchingNewData=true 立即清零并触发第 2 轮补拉
                firstInFlight.complete(new Result().code(1).message(
                        new FetchNewDataResult().offset("empty_sentinel_1").messages(Collections.emptyList())));
                assertEquals(2, callSeq.get(), "首轮返回空批后必须因 needFetchingNewData 立即触发补拉");
                assertEquals(Boolean.FALSE, ReflectionTestUtils.getField(task, "needFetchingNewData"));
                assertTrue(isFetching.get(), "补拉在途时 isFetchingNewData 应仍为 true");

                // 补拉返回空且期间无新通知 -> isFetchingNewData 复位为 false
                secondInFlight.complete(new Result().code(1).message(
                        new FetchNewDataResult().offset("empty_sentinel_2").messages(Collections.emptyList())));
                assertEquals(2, callSeq.get(), "补拉空批且无新通知后不得空轮询");
                assertFalse(isFetching.get(), "收口后 isFetchingNewData 必须复位为 false");
            } finally {
                task.onStop(new TaskStopAspect());
                releaseWiredConnector(task);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-04 拉取异常/空结果/非 OK 错误码与过滤器抛错触发 noMoreWaitRawData 唤醒报错")
    void eng02_6_04_fourFailureBranchesWakeUpWaitRawDataAndFailTask() throws Exception {
        // 1. 4 种故障在 Source-Runner 进入 waitRawData 等待态后异步完成，均复位 isFetchingNewData=false、唤醒并中止任务
        assertRawDataFailureBranch("throwable",
                fetch -> CompletableFuture.failedFuture(new RuntimeException("proxy-net-boom")),
                false, "proxy-net-boom", null);

        assertRawDataFailureBranch("null_result",
                fetch -> CompletableFuture.completedFuture(null),
                false, "both null", NetErrors.RESULT_IS_NULL);

        assertRawDataFailureBranch("non_ok_code",
                fetch -> CompletableFuture.completedFuture(new Result().code(500).description("proxy_err")),
                false, "Result code is not OK", NetErrors.RESULT_CODE_FAILED);

        assertRawDataFailureBranch("filter_throws",
                fetch -> CompletableFuture.completedFuture(new Result().code(1).message(
                        new FetchNewDataResult().offset("off_err").messages(List.of(
                                Stage6BSnapshotSupport.rawMessage(fetch.getSubscribeId(), Stage6BSnapshotSupport.row(1, "bad")))))),
                true, "filter-boom", null);

        // 2. 实证 P0 生产缺陷（通过真实 SubscriptionAspectTask 同步失败回调触发 noMoreWaitRawData 先于 waitRawData）：
        //    StreamReadFuncAspect#waitRawData:191-199 未检查 waitRawData==false 即无条件 wait()，导致源线程永久死锁
        ProxySubscriptionManager syncFailMgr = Stage6BSnapshotSupport.newIsolatedProxyManager();
        try (Stage6BSnapshotSupport.ProxyBrokerSession syncBroker = new Stage6BSnapshotSupport.ProxyBrokerSession(syncFailMgr)) {
            ConnectorFunctions fns = new ConnectorFunctions();
            fns.supportRawDataCallbackFilterFunctionV2((ctx, tables, content) -> List.of(toInsert("orders", content)));
            SubscriptionAspectTask syncTask = createWiredSubscriptionTask(syncFailMgr, "conn_sync_fail", "src_sync_fail", "orders", fns);
            try {
                RuntimeException rootFailure = new RuntimeException("sync-fast-fail-boom");
                syncBroker.client().onFetch(fetch -> CompletableFuture.failedFuture(rootFailure));

                StreamReadFuncAspect lostWakeupAspect = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(syncTask))
                        .tables(List.of("orders"))
                        .offsetState(null)
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadConsumer.create((e, o) -> {
                        }));
                // 真实同步回调链：handleStreamRead -> fetchNewData -> sendData(failedFuture) -> noMoreWaitRawData(rootFailure)
                invokeHandleStreamRead(syncTask, lostWakeupAspect);
                assertNotNull(lostWakeupAspect.getErrorDuringWait(), "同步失败回调必须已向 aspect 注入原始异常");
                assertTrue(String.valueOf(lostWakeupAspect.getErrorDuringWait()).contains("sync-fast-fail-boom"),
                        "aspect 必须保留原始同步失败异常");

                CountDownLatch threadEntered = new CountDownLatch(1);
                AtomicReference<Boolean> waitReturnValue = new AtomicReference<>();
                AtomicReference<Throwable> probeUnexpectedError = new AtomicReference<>();
                Thread probeThread = new Thread(() -> {
                    threadEntered.countDown();
                    try {
                        waitReturnValue.set(lostWakeupAspect.waitRawData());
                    } catch (Throwable t) {
                        probeUnexpectedError.set(t);
                    }
                }, "probe-lost-wakeup");
                probeThread.start();
                try {
                    assertTrue(threadEntered.await(5, TimeUnit.SECONDS), "probeThread 必须确实已启动进入执行");
                    // 等待线程真正进入 waitRawData 阻塞栈或完成返回（排除线程尚未调度导致的伪超时）
                    ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(20),
                            () -> !probeThread.isAlive() || isWaitingInMethod(probeThread, "waitRawData"),
                            "probeThread 必须进入 StreamReadFuncAspect.waitRawData 或已完成返回");
                    if (probeUnexpectedError.get() != null) {
                        throw new AssertionError("probeThread 抛出非预期异常", probeUnexpectedError.get());
                    }
                    io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#121/ENG-DEF-TBD-6B-09",
                            "StreamReadFuncAspect#waitRawData:191-199 未检查 waitRawData==false 即无条件 wait()，同步/快速失败回调先调 noMoreWaitRawData 时发生永久丢失唤醒死锁",
                            "noMoreWaitRawData 先行后 waitRawData() 必须立刻返回 false 而非阻塞在 waitRawData",
                            () -> {
                                boolean blockedInWaitRawData = probeThread.isAlive() && isWaitingInMethod(probeThread, "waitRawData");
                                assertFalse(blockedInWaitRawData,
                                        "noMoreWaitRawData 先行后 waitRawData() 必须立刻返回 false 而非阻塞在 waitRawData");
                                assertNull(probeUnexpectedError.get(), "waitRawData 不应抛出未捕获异常");
                                assertEquals(Boolean.FALSE, waitReturnValue.get(), "waitRawData() 必须返回 false");
                                assertTrue(String.valueOf(lostWakeupAspect.getErrorDuringWait()).contains("sync-fast-fail-boom"),
                                        "原始异常 sync-fast-fail-boom 必须保持可供上游抛出");
                            });
                } finally {
                    probeThread.interrupt();
                    probeThread.join(5_000L);
                }
            } finally {
                syncTask.onStop(new TaskStopAspect());
                releaseWiredConnector(syncTask);
            }
        }
    }

    private void assertRawDataFailureBranch(
            String suffix,
            java.util.function.Function<FetchNewData, CompletableFuture<Result>> fetchHandler,
            boolean filterThrows,
            String expectedMessageSnippet,
            Integer expectedCoreCode) throws Exception {
        ProxySubscriptionManager manager = InstanceFactory.bean(ProxySubscriptionManager.class);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            ExecutorService asyncReplyPool = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "raw-async-reply-" + suffix);
                t.setDaemon(true);
                return t;
            });
            try {
                EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("raw04_" + suffix);
                String table = pair.table();
                String taskIdHex = harness.newObjectIdHex();
                TaskDto task = TaskDtoBuilder.buildMigrateTask(
                        taskIdHex, "it-eng026-04-" + suffix,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table));

                // 用真实线程等待态哨兵代替固定定时：确认 Source-Runner 线程已进入 StreamReadFuncAspect.waitRawData 后再完成异步 Future
                broker.client().onFetch(fetch -> {
                    CompletableFuture<Result> deferred = new CompletableFuture<>();
                    asyncReplyPool.submit(() -> {
                        try {
                            ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(20),
                                    () -> findSourceRunnerWaitingInWaitRawData(taskIdHex),
                                    "等待任务 " + taskIdHex + " 的 Source-Runner 线程进入 waitRawData()");
                            fetchHandler.apply(fetch).whenComplete((r, ex) -> {
                                if (ex != null) {
                                    deferred.completeExceptionally(ex);
                                } else {
                                    deferred.complete(r);
                                }
                            });
                        } catch (Throwable t) {
                            deferred.completeExceptionally(t);
                        }
                    });
                    return deferred;
                });

                io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory.getInstance()
                        .getTaskRetryService(task, 0L, 1_000L, 0L);
                try {
                    try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                            taskIdHex, TaskDtoBuilder.SOURCE_NODE_ID, cn ->
                                    cn.getConnectorFunctions().supportRawDataCallbackFilterFunctionV2((ctx, tables, content) -> {
                                        if (filterThrows) {
                                            throw new IllegalStateException("filter-boom");
                                        }
                                        return List.of(toInsert(table, content));
                                    }))) {
                        String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                                harness, pair.sourceSpec(), pair.targetSpec(), task,
                                List.of(TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))),
                                TaskDtoBuilder.SOURCE_NODE_ID);
                        try {
                            harness.awaitTaskError(taskId, 60);
                            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                            String errText = String.valueOf(errors);
                            assertTrue(errText.contains(expectedMessageSnippet)
                                            || (expectedCoreCode != null && errText.contains(String.valueOf(expectedCoreCode))),
                                    "故障分支 [" + suffix + "] 应唤醒 waitRawData 并上报包含 '" + expectedMessageSnippet
                                            + "' 的异常，实际 errorEvents=" + errText);
                        } finally {
                            harness.stopIfRunning(taskId);
                        }
                    }
                } finally {
                    io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory.getInstance().removeTaskRetryService(taskIdHex);
                }
            } finally {
                asyncReplyPool.shutdownNow();
                asyncReplyPool.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-05 任务停机 onStop 反注册订阅、拒绝迟到异步回调并唤醒阻塞线程")
    void eng02_6_05_onStopUnregistersSubscriptionRejectsLateCallbackAndWakesWaiter() throws Exception {
        ProxySubscriptionManager manager = Stage6BSnapshotSupport.newIsolatedProxyManager();
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            AtomicInteger consumerCalls = new AtomicInteger(0);
            ConnectorFunctions fns = new ConnectorFunctions();
            fns.supportRawDataCallbackFilterFunctionV2((ctx, tables, content) -> List.of(toInsert("orders", content)));

            SubscriptionAspectTask task = createWiredSubscriptionTask(manager, "conn_stop", "src_stop", "orders", fns);
            try {
                String subId = NodeUtils.typeConnectionId(NodeType.SOURCE, "conn_stop");
                String taskId = (String) ReflectionTestUtils.getField(
                        ReflectionTestUtils.getField(task, "taskSubscribeInfo"), "taskId");

                CompletableFuture<Result> lateFuture = new CompletableFuture<>();
                broker.client().onFetch(fetch -> lateFuture);

                StreamReadFuncAspect aspect = new StreamReadFuncAspect()
                        .dataProcessorContext(extractContext(task))
                        .tables(List.of("orders"))
                        .offsetState(null)
                        .state(StreamReadFuncAspect.STATE_CALLBACK_RAW_DATA)
                        .streamReadConsumer(StreamReadConsumer.create((e, o) -> consumerCalls.incrementAndGet()));
                invokeHandleStreamRead(task, aspect);

                // 启动阻塞在 waitRawData() 的线程并在独立 try/finally 中兜底 interrupt + join
                AtomicReference<Boolean> waitReturn = new AtomicReference<>();
                Thread waiter = new Thread(() -> waitReturn.set(aspect.waitRawData()), "test-raw-waiter");
                waiter.start();
                try {
                    ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(20),
                            () -> isWaitingInMethod(waiter, "waitRawData"),
                            "waiter 线程应进入 waitRawData 等待态");

                    // 触发 onStop
                    task.onStop(new TaskStopAspect());
                    broker.triggerSyncSubscribeIdsNow();

                    waiter.join(5_000L);
                    assertFalse(waiter.isAlive(), "onStop 必须唤醒 waitRawData 阻塞线程");
                    assertEquals(Boolean.FALSE, waitReturn.get(), "onStop 后 waitRawData() 必须返回 false");
                } finally {
                    if (waiter.isAlive()) {
                        waiter.interrupt();
                        waiter.join(5_000L);
                    }
                }
                assertEquals(Boolean.FALSE, ReflectionTestUtils.getField(task, "isStarted"));
                @SuppressWarnings("unchecked")
                Map<String, ?> taskMap = (Map<String, ?>) ReflectionTestUtils.getField(manager, "taskIdTaskSubscribeInfoMap");
                assertFalse(taskMap.containsKey(taskId), "onStop 必须从 taskIdTaskSubscribeInfoMap 移除任务");
                assertFalse(manager.getTypeConnectionIdSubscribeInfosMap().containsKey(subId),
                        "syncSubscribeIds 后应移除已停机任务的订阅 ID");

                int fetchCountBeforeLate = broker.client().fetchRequests().size();
                // 停机后滞后异步回调到达：必须直接 stopFetchingNewData 返回，严禁再消费事件或发新 FetchNewData
                lateFuture.complete(new Result().code(1).message(
                        new FetchNewDataResult().offset("off_late").messages(List.of(
                                Stage6BSnapshotSupport.rawMessage(subId, Stage6BSnapshotSupport.row(99, "late"))))));
                assertEquals(0, consumerCalls.get(), "停机后滞后回调严禁消费事件");
                assertEquals(fetchCountBeforeLate, broker.client().fetchRequests().size(), "停机后严禁再调用 sendData");
                AtomicBoolean isFetching = (AtomicBoolean) ReflectionTestUtils.getField(task, "isFetchingNewData");
                assertFalse(isFetching.get(), "滞后回调必须将 isFetchingNewData 归位 false");
            } finally {
                task.onStop(new TaskStopAspect());
                releaseWiredConnector(task);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.6-06 LoginSuccessfullyObserver 凭据守卫与 ProxySubscriptionManager 远程指令/服务调用错误码回包")
    void eng02_6_06_loginObserverCredentialGuardAndCommandServiceCallerErrorCodes() {
        // 1. LoginSuccessfullyObserver 凭据守卫
        LoginSuccessfullyObserver observer = new LoginSuccessfullyObserver();
        ProxySubscriptionManager mockMgr = mock(ProxySubscriptionManager.class);
        ReflectionTestUtils.setField(observer, "proxySubscriptionManager", mockMgr);

        // (a) 缺 TOKEN
        ConfigurationCenter noTokenCfg = new ConfigurationCenter();
        observer.observe(new LoginSuccessfullyAspect().configCenter(noTokenCfg).baseUrls(List.of("http://127.0.0.1:3000/api/")));
        verify(mockMgr, never()).startIMClient(anyList(), any());

        // (b) baseURLs 为空
        ConfigurationCenter validCfg = new ConfigurationCenter();
        validCfg.putConfig(ConfigurationCenter.TOKEN, "tok-1");
        validCfg.putConfig(ConfigurationCenter.ACCESS_CODE, "acc-1");
        validCfg.putConfig(ConfigurationCenter.USER_ID, "uid-1");
        observer.observe(new LoginSuccessfullyAspect().configCenter(validCfg).baseUrls(Collections.emptyList()));
        verify(mockMgr, never()).startIMClient(anyList(), any());

        // (c) 齐备时启动 IMClient 并注册 MemoryFetcher
        try (MockedStatic<PDKIntegration> mockedPdk = mockStatic(PDKIntegration.class)) {
            observer.observe(new LoginSuccessfullyAspect().configCenter(validCfg).baseUrls(List.of("http://127.0.0.1:3000/api/")));
            verify(mockMgr).startIMClient(eq(List.of("http://127.0.0.1:3000/api/")), eq("acc-1"));
            verify(mockMgr).setUserId("uid-1");
            mockedPdk.verify(() -> PDKIntegration.registerMemoryFetcher(eq(ProxySubscriptionManager.class.getSimpleName()), eq(mockMgr)));
        }

        // 2. ProxySubscriptionManager CommandReceived / ServiceCallerReceived 错误码回包、associateId 释放与 FileMeta 封装
        ProxySubscriptionManager manager = Stage6BSnapshotSupport.newIsolatedProxyManager();
        SkeletonService mockSkeleton = mock(SkeletonService.class);
        ReflectionTestUtils.setField(manager, "skeletonService", mockSkeleton);
        try (Stage6BSnapshotSupport.ProxyBrokerSession broker = new Stage6BSnapshotSupport.ProxyBrokerSession(manager)) {
            // (a) CommandReceived 缺 commandInfo -> NetErrors.MISSING_COMMAND_INFO (8022)
            broker.pushCommandReceived(new CommandReceived());
            assertEquals(NetErrors.MISSING_COMMAND_INFO, broker.client().engineResults().get(0).getCode());

            // (b) 连接器不支持 CommandCallbackFunction -> NetErrors.PDK_NOT_SUPPORT_COMMAND_CALLBACK (8018) 且 finally 释放 associateId
            PDKUtils mockPdkUtils = mock(PDKUtils.class);
            PDKUtils.PDKInfo pdkInfo = new PDKUtils.PDKInfo();
            pdkInfo.setGroup("io.tapdata");
            pdkInfo.setPdkId(FakePdkHub.DATABASE_TYPE);
            pdkInfo.setVersion("1.0-SNAPSHOT");
            when(mockPdkUtils.downloadPdkFileIfNeed(FakePdkHub.PDK_HASH)).thenReturn(pdkInfo);

            // 确保 FakePdkConnector 已加载进 PDKIntegration
            EngineFeatureHarness.FakePdkPair dummy = harness.fakePdkToFakePdk("cmd_cap");
            TaskDto dummyTask = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng026-06-warmup",
                    dummy.sourceSpec().id, dummy.targetSpec().id, List.of(dummy.table()));
            Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, dummy.sourceSpec(), dummy.targetSpec(), dummyTask,
                    List.of(TaskFixture.TableModelSpec.table(dummy.table(), TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))),
                    TaskDtoBuilder.SOURCE_NODE_ID, 60);

            int resultsBeforeCmd = broker.client().engineResults().size();
            CommandInfo cmdInfo = new CommandInfo();
            cmdInfo.setId("cmd-no-callback");
            cmdInfo.setType(CommandInfo.TYPE_CONNECTION);
            cmdInfo.setCommand("testCmd");
            cmdInfo.setPdkHash(FakePdkHub.PDK_HASH);

            AtomicReference<String> capturedAssociateId = new AtomicReference<>();
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            AspectObserver<DisposableThreadGroupAspect> groupObs = aspect -> {
                if (aspect != null && aspect.getAssociateId() != null
                        && aspect.getThreadGroup() != null
                        && aspect.getThreadGroup().getName() != null
                        && aspect.getThreadGroup().getName().contains("COMMAND_CALLBACK_" + FakePdkHub.DATABASE_TYPE + "_testCmd_")) {
                    capturedAssociateId.compareAndSet(null, aspect.getAssociateId());
                }
            };
            aspectManager.registerAspectObserver(DisposableThreadGroupAspect.class, 1, groupObs);
            try (MockedStatic<InstanceFactory> mockedFactory = mockStatic(InstanceFactory.class, org.mockito.Answers.CALLS_REAL_METHODS)) {
                mockedFactory.when(() -> InstanceFactory.instance(PDKUtils.class)).thenReturn(mockPdkUtils);
                broker.pushCommandReceived(new CommandReceived().commandInfo(cmdInfo));
                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(50),
                        () -> broker.client().engineResults().size() > resultsBeforeCmd
                                && capturedAssociateId.get() != null,
                        "CommandReceived 异步回调应回包 PDK_NOT_SUPPORT_COMMAND_CALLBACK 并生成 associateId");
            } finally {
                aspectManager.unregisterAspectObserver(DisposableThreadGroupAspect.class, groupObs);
            }
            EngineMessageResultEntity cmdRes = broker.client().engineResults().get(resultsBeforeCmd);
            assertEquals(NetErrors.PDK_NOT_SUPPORT_COMMAND_CALLBACK, cmdRes.getCode(),
                    "不支持 CommandCallbackFunction 必须回包 8018，实际=" + cmdRes);
            assertEquals("cmd-no-callback", cmdRes.getId());
            String aid = capturedAssociateId.get();
            assertNotNull(aid, "应捕获到 handleCommandReceived 生成的 associateId");
            // 核验全局 TapConnectorManager 已释放该 associateId 且 COMMAND_CALLBACK 线程已退出（无泄漏）
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
                boolean threadExited = Thread.getAllStackTraces().keySet().stream()
                        .noneMatch(t -> t.isAlive() && t.getName() != null && t.getName().contains(aid));
                String mgrMem = String.valueOf(io.tapdata.pdk.core.connector.TapConnectorManager.getInstance().memory(null, null));
                return threadExited && !mgrMem.contains(aid);
            }, "finally 必须经 PDKIntegration.releaseAssociateId 释放 " + aid + " 且回调线程退出");

            // (c) ServiceCallerReceived 缺参 (8019)、执行异常 (8025)、返回 FileMeta 封装为 TransferFileMessage
            try (MockedStatic<InstanceFactory> mockedFactory = mockStatic(InstanceFactory.class)) {
                mockedFactory.when(() -> InstanceFactory.instance(PDKUtils.class)).thenReturn(mockPdkUtils);

                int beforeBad = broker.client().engineResults().size();
                ServiceCaller missingParams = ServiceCaller.create("sc-bad"); // className & method null
                broker.pushServiceCallerReceived(new ServiceCallerReceived().serviceCaller(missingParams));
                assertEquals(NetErrors.ILLEGAL_PARAMETERS, broker.client().engineResults().get(beforeBad).getCode());

                int beforeFail = broker.client().engineResults().size();
                when(mockSkeleton.call(eq("Svc"), eq("failMethod"), any()))
                        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("svc-exec-fail")));
                ServiceCaller failingCaller = ServiceCaller.create("sc-fail").className("Svc").method("failMethod");
                broker.pushServiceCallerReceived(new ServiceCallerReceived().serviceCaller(failingCaller));
                assertEquals(NetErrors.COMMAND_EXECUTE_FAILED, broker.client().engineResults().get(beforeFail).getCode());

                int beforeFile = broker.client().allSent().size();
                FileMeta meta = FileMeta.builder().filename("report.log").build();
                when(mockSkeleton.call(eq("FileSvc"), eq("download"), any()))
                        .thenReturn(CompletableFuture.completedFuture(meta));
                ServiceCaller fileCaller = ServiceCaller.create("sc-file").className("FileSvc").method("download");
                broker.pushServiceCallerReceived(new ServiceCallerReceived().serviceCaller(fileCaller));
                IncomingData sentFile = broker.client().allSent().get(beforeFile);
                assertInstanceOf(TransferFileMessage.class, sentFile, "返回 FileMeta 必须封装为 TransferFileMessage");
                assertNotNull(((TransferFileMessage) sentFile).getFileMeta());
                assertEquals(Data.CODE_SUCCESS, ((EngineMessageResultEntity) sentFile.getMessage()).getCode());
            }
        }
    }

    private static boolean isWaitingInMethod(Thread thread, String methodName) {
        Thread.State st = thread.getState();
        if (st != Thread.State.WAITING && st != Thread.State.TIMED_WAITING) {
            return false;
        }
        for (StackTraceElement ste : thread.getStackTrace()) {
            if (methodName.equals(ste.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean findSourceRunnerWaitingInWaitRawData(String taskIdHex) {
        for (Map.Entry<Thread, StackTraceElement[]> e : Thread.getAllStackTraces().entrySet()) {
            Thread t = e.getKey();
            if (t.getName() == null || !t.getName().contains(taskIdHex)) {
                continue;
            }
            Thread.State st = t.getState();
            if (st != Thread.State.WAITING && st != Thread.State.TIMED_WAITING) {
                continue;
            }
            for (StackTraceElement ste : e.getValue()) {
                if ("waitRawData".equals(ste.getMethodName())
                        && ste.getClassName().endsWith("StreamReadFuncAspect")) {
                    return true;
                }
            }
        }
        return false;
    }

    private SubscriptionAspectTask createWiredSubscriptionTask(
            ProxySubscriptionManager manager,
            String connectionId,
            String nodeId,
            String tableName,
            ConnectorFunctions connectorFunctions) {
        SubscriptionAspectTask task = new SubscriptionAspectTask();
        ReflectionTestUtils.setField(task, "proxySubscriptionManager", manager);

        TableNode srcNode = new TableNode();
        srcNode.setId(nodeId);
        srcNode.setConnectionId(connectionId);
        srcNode.setTableName(tableName);
        TableNode tgtNode = new TableNode();
        tgtNode.setId("tgt-" + nodeId);
        tgtNode.setConnectionId("tgt-conn");
        tgtNode.setTableName(tableName);

        com.tapdata.tm.commons.task.dto.Dag rawDag = new com.tapdata.tm.commons.task.dto.Dag();
        rawDag.setNodes(List.of(srcNode, tgtNode));
        rawDag.setEdges(List.of(new Edge(nodeId, tgtNode.getId())));
        DAG dag = DAG.build(rawDag);

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setName("it-raw-unit-" + nodeId);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setDag(dag);

        String associateId = "it_raw_assoc_" + nodeId + "_" + Stage6BSnapshotSupport.randomSuffix();
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        when(connectorNode.getAssociateId()).thenReturn(associateId);
        when(connectorNode.getConnectorFunctions()).thenReturn(connectorFunctions);
        when(connectorNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any(Runnable.class));
        ConnectorNodeService.getInstance().putConnectorNode(connectorNode);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) dag.getNode(nodeId));
        when(ctx.getPdkAssociateId()).thenReturn(associateId);

        task.onStart(new TaskStartAspect().task(taskDto));
        Stage6BSnapshotSupport.invokePrivate(task, "handlePDKNodeInit",
                new Class<?>[]{PDKNodeInitAspect.class},
                new PDKNodeInitAspect().dataProcessorContext(ctx));

        ReflectionTestUtils.setField(task, "streamReadFuncAspect",
                new StreamReadFuncAspect().dataProcessorContext(ctx));
        return task;
    }

    private DataProcessorContext extractContext(SubscriptionAspectTask task) {
        StreamReadFuncAspect existing = (StreamReadFuncAspect) ReflectionTestUtils.getField(task, "streamReadFuncAspect");
        return existing.getDataProcessorContext();
    }

    private void invokeHandleStreamRead(SubscriptionAspectTask task, StreamReadFuncAspect aspect) {
        Stage6BSnapshotSupport.invokePrivate(task, "handleStreamRead",
                new Class<?>[]{StreamReadFuncAspect.class}, aspect);
    }

    private void releaseWiredConnector(SubscriptionAspectTask task) {
        DataProcessorContext ctx = extractContext(task);
        if (ctx != null && ctx.getPdkAssociateId() != null) {
            ConnectorNodeService.getInstance().removeConnectorNode(ctx.getPdkAssociateId());
        }
    }

    private static TapInsertRecordEvent toInsert(String table, Map<String, Object> content) {
        TapInsertRecordEvent ev = TapInsertRecordEvent.create()
                .table(table)
                .after(new LinkedHashMap<>(content))
                .referenceTime(System.currentTimeMillis());
        ev.setTime(System.currentTimeMillis());
        return ev;
    }
}
