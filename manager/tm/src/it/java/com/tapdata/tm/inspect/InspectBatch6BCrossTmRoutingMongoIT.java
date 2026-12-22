package com.tapdata.tm.inspect;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Settings.constant.SettingUtil;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.inspect.CustomQueryConfig;
import com.tapdata.tm.commons.inspect.CustomQueryRequest;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.service.CustomQueryPreviewRpc;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.repository.MessageQueueRepository;
import com.tapdata.tm.messagequeue.service.MessageQueueServiceImpl;
import com.tapdata.tm.schedule.MessageQueueWatch;
import com.tapdata.tm.scheduleTasks.service.ScheduleTasksService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.worker.repository.WorkerRepository;
import com.tapdata.tm.worker.service.WorkerServiceImpl;
import com.tapdata.tm.ws.dto.WebSocketInfo;
import com.tapdata.tm.ws.endpoint.WebSocketClusterServer;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import io.tapdata.entity.tracker.MessageTracker;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.entity.NodeHealth;
import io.tapdata.modules.api.net.entity.NodeRegistry;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.modules.api.net.service.ProxySubscriptionService;
import io.tapdata.modules.api.net.service.node.connection.NodeConnection;
import io.tapdata.modules.api.net.service.node.connection.NodeConnectionFactory;
import io.tapdata.pdk.apis.entity.message.EngineMessage;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.pdk.core.utils.timer.MaxFrequencyLimiter;
import io.tapdata.proxy.EngineMessageExecutionServiceImpl;
import io.tapdata.proxy.EngineSessionHandler;
import io.tapdata.proxy.SubscribeMap;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.wsserver.channels.gateway.GatewaySessionManager;
import io.tapdata.wsserver.channels.health.NodeHandler;
import io.tapdata.wsserver.channels.health.NodeHealthManager;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.convert.DefaultDbRefResolver;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * Batch 6B 开源 TM 跨节点路由与引擎组调度真 MongoDB L1 集成测试（DI-14-01/02/03/07）。
 *
 * <p>直接驱动生产 {@link MessageQueueServiceImpl}、{@link MessageQueueWatch}、{@link WebSocketManager}、
 * {@link CustomQueryPreviewRpc}、{@link EngineMessageExecutionServiceImpl}、{@link TaskServiceImpl#callEngineRpc}
 * 与 {@link WorkerServiceImpl#scheduleTaskToEngine}。</p>
 */
@Tag("tm-l1")
@RequiresMongo
@DisplayName("Batch 6B 跨 TM 队列/RPC 路由与多引擎组 Tag 隔离真 MongoDB L1 集成测试（DI-14-01/02/03/07）")
class InspectBatch6BCrossTmRoutingMongoIT {

    private String mongoUri;
    private String databaseName;
    private MongoClient mongoClient;
    private MongoTemplate mongo;
    private UserDetail adminUser;
    private final List<String> registeredWsSessionIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        WebSocketClusterServer.agentMap.clear();
        mongoUri = MongoTestGate.requireMongoUri();
        databaseName = MongoTestGate.resolveDatabaseName(mongoUri, "tap_inspect_b6b_oss_ha");
        mongoClient = MongoClients.create(mongoUri);
        MongoDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(mongoClient, databaseName);
        MongoCustomConversions conversions = new DefaultMongoConfig().mongoCustomConversions();
        MongoMappingContext mappingContext = new MongoMappingContext();
        mappingContext.setSimpleTypeHolder(conversions.getSimpleTypeHolder());
        mappingContext.afterPropertiesSet();
        MappingMongoConverter converter = new MappingMongoConverter(new DefaultDbRefResolver(factory), mappingContext);
        converter.setCustomConversions(conversions);
        converter.afterPropertiesSet();
        mongo = new MongoTemplate(factory, converter);
        adminUser = new UserDetail("u-b6b-oss", "c-b6b-oss", "admin", "", "admin", "", true, false, false, false, List.of());
    }

    @AfterEach
    void tearDown() {
        for (String sid : registeredWsSessionIds) {
            WebSocketManager.removeSession(sid);
        }
        registeredWsSessionIds.clear();
        WebSocketClusterServer.agentMap.clear();
        if (mongoClient != null) {
            try {
                MongoTestGate.cleanupDatabase(mongoClient, mongoUri, databaseName);
            } finally {
                mongoClient.close();
            }
        }
    }

    private List<String> registerAgentWsSession(String sessionId, String agentId) throws Exception {
        List<String> payloads = new CopyOnWriteArrayList<>();
        WebSocketSession wsSession = mock(WebSocketSession.class);
        when(wsSession.isOpen()).thenReturn(true);
        doAnswer(inv -> {
            TextMessage msg = inv.getArgument(0);
            payloads.add(msg.getPayload());
            return null;
        }).when(wsSession).sendMessage(any(TextMessage.class));

        WebSocketInfo info = new WebSocketInfo(sessionId, agentId, null, adminUser.getUserId(), wsSession, "127.0.0.1");
        WebSocketManager.addSession(info);
        registeredWsSessionIds.add(sessionId);
        return payloads;
    }

    private static EngineMessageExecutionServiceImpl createEngineExecNode(
            GatewaySessionManager gatewaySessionManager,
            SubscribeMap subscribeMap,
            NodeHealthManager nodeHealthManager,
            NodeConnectionFactory nodeConnectionFactory,
            ProxySubscriptionService proxySubscriptionService) {
        EngineMessageExecutionServiceImpl exec = new EngineMessageExecutionServiceImpl();
        ReflectionTestUtils.setField(exec, "gatewaySessionManager", gatewaySessionManager);
        ReflectionTestUtils.setField(exec, "subscribeMap", subscribeMap);
        ReflectionTestUtils.setField(exec, "nodeHealthManager", nodeHealthManager);
        ReflectionTestUtils.setField(exec, "nodeConnectionFactory", nodeConnectionFactory);
        ReflectionTestUtils.setField(exec, "proxySubscriptionService", proxySubscriptionService);
        return exec;
    }

    private static NodeConnection bridgeNodeConnection(String targetNodeId, EngineMessageExecutionServiceImpl remoteExec) {
        return new NodeConnection() {
            @Override
            public void init(NodeRegistry nodeRegistry, BiConsumer<NodeRegistry, String> biConsumer) {
            }

            @Override
            @SuppressWarnings("unchecked")
            public <Request extends MessageTracker, Response> Response send(String type, Request request, Type returnType) throws IOException {
                CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<Object> resRef = new AtomicReference<>();
                AtomicReference<Throwable> errRef = new AtomicReference<>();
                remoteExec.callLocal((EngineMessage) request, (res, err) -> {
                    resRef.set(res);
                    errRef.set(err);
                    latch.countDown();
                });
                try {
                    if (!latch.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("Cross-TM RPC bridge timeout to " + targetNodeId);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted waiting cross-TM response", e);
                }
                if (errRef.get() != null) {
                    if (errRef.get() instanceof RuntimeException re) {
                        throw re;
                    }
                    throw new IOException(errRef.get());
                }
                return (Response) resRef.get();
            }

            @Override
            public <Request extends MessageTracker, Response> void sendAsync(
                    String type, Request request, Type returnType, BiConsumer<Response, Throwable> callback) throws IOException {
                try {
                    Response res = send(type, request, returnType);
                    callback.accept(res, null);
                } catch (Throwable t) {
                    callback.accept(null, t);
                }
            }

            @Override
            public boolean isReady() {
                return true;
            }

            @Override
            public long getTouch() {
                return System.currentTimeMillis();
            }

            @Override
            public void close() {
            }

            @Override
            public String getWorkingIpPort() {
                return "127.0.0.1:3030";
            }

            @Override
            public String getId() {
                return targetNodeId;
            }

            @Override
            public DataMap memory(String keyRegex, String memoryLevel) {
                return DataMap.create();
            }
        };
    }

    // ==================== DI-14-01 ====================

    @Test
    @DisplayName("DI-14-01 [HA] 跨 TM 启停队列推送全链路：TM-B 无 WS 落共享 Mongo MessageQueue -> TM-A MessageQueueWatch 认领推 WS 且幂等")
    void shouldDeliverCrossTmInspectStartAndStopFromTmBToEngineWsOnTmA() throws Exception {
        String engineAId = "engine-cross-ws-" + UUID.randomUUID().toString().substring(0, 8);
        MessageQueueServiceImpl mqTmB = new MessageQueueServiceImpl(new MessageQueueRepository(mongo));
        MessageQueueServiceImpl mqTmA = new MessageQueueServiceImpl(new MessageQueueRepository(mongo));

        MessageQueueWatch watchTmA = new MessageQueueWatch();
        ReflectionTestUtils.setField(watchTmA, "messageQueueService", mqTmA);
        ReflectionTestUtils.setField(watchTmA, "webSocketServer", mock(WebSocketServer.class));

        // 1. TM-B 视角下无 engine-A 会话：调用真实 MessageQueueServiceImpl#sendMessage 发送启动 data_inspect 指令
        assertFalse(WebSocketManager.containsSession(engineAId));
        Map<String, Object> startPayload = new LinkedHashMap<>();
        startPayload.put("id", "tap-audit-v1~" + new ObjectId().toHexString() + "~cnVuLTE~");
        startPayload.put("type", "data_inspect");
        startPayload.put("status", "scheduling");
        MessageQueueDto startDto = new MessageQueueDto();
        startDto.setReceiver(engineAId);
        startDto.setSender("");
        startDto.setType("pipe");
        startDto.setData(startPayload);
        startDto.setCreateAt(new Date());
        mqTmB.sendMessage(startDto);

        assertEquals(1L, mongo.getCollection("MessageQueue").countDocuments(new Document("receiver", engineAId)),
                "TM-B 本地无会话时必须持久化到真 Mongo MessageQueue");

        // 2. TM-A 持有 engine-A WS 会话：真实 MessageQueueWatch#fetchNewMessage 原子认领并推送到 WS
        List<String> engineAReceived = registerAgentWsSession("ws-a-start-" + UUID.randomUUID(), engineAId);
        watchTmA.fetchNewMessage();
        assertEquals(1, engineAReceived.size(), "TM-A 必须精准认领并推送启动指令到 Engine-A WS");
        assertTrue(engineAReceived.get(0).contains("\"type\":\"data_inspect\""));
        assertTrue(engineAReceived.get(0).contains("\"status\":\"scheduling\""));

        // 幂等校验：再次轮询不得重复推送
        watchTmA.fetchNewMessage();
        assertEquals(1, engineAReceived.size(), "已 claim 消费的消息绝不可二次重放");

        // 3. TM-B 再次发送停止指令（移出本地会话模拟 TM-B 进程视图）
        WebSocketManager.removeSession(registeredWsSessionIds.remove(registeredWsSessionIds.size() - 1));
        Map<String, Object> stopPayload = new LinkedHashMap<>();
        stopPayload.put("id", startPayload.get("id"));
        stopPayload.put("type", "data_inspect");
        stopPayload.put("status", "stopping");
        MessageQueueDto stopDto = new MessageQueueDto();
        stopDto.setReceiver(engineAId);
        stopDto.setSender("");
        stopDto.setType("pipe");
        stopDto.setData(stopPayload);
        stopDto.setCreateAt(new Date());
        mqTmB.sendMessage(stopDto);

        List<String> engineAReceivedStop = registerAgentWsSession("ws-a-stop-" + UUID.randomUUID(), engineAId);
        watchTmA.fetchNewMessage();
        assertEquals(1, engineAReceivedStop.size(), "TM-A 必须精准推送来自 TM-B 的停止指令");
        assertTrue(engineAReceivedStop.get(0).contains("\"status\":\"stopping\""));
        assertTrue(engineAReceivedStop.get(0).contains(String.valueOf(startPayload.get("id"))));
    }

    // ==================== DI-14-02 ====================

    @Test
    @DisplayName("DI-14-02 [HA] 跨 TM 自定义查询预览 RPC 往返：TM-B 经真实 EngineMessageExecutionServiceImpl 路由至 TM-A 拿回预览与指纹")
    void shouldRouteCrossTmCustomQueryPreviewRpcRoundTripWithFingerprint() throws Exception {
        GatewaySessionManager tmAGateway = new GatewaySessionManager();
        EngineSessionHandler engineASession = mock(EngineSessionHandler.class);
        AtomicInteger engineACallCount = new AtomicInteger();
        when(engineASession.handleServiceCaller(any(ServiceCaller.class), any())).thenAnswer(inv -> {
            ServiceCaller caller = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            engineACallCount.incrementAndGet();
            assertEquals("CustomQueryPreviewService", caller.getClassName());
            assertEquals("test", caller.getMethod());
            CustomQueryRequest req = (CustomQueryRequest) caller.getArgs()[0];

            CustomQueryConfig.Column idCol = new CustomQueryConfig.Column();
            idCol.setName("id");
            idCol.setType("INTEGER");
            CustomQueryConfig.Snapshot snap = new CustomQueryConfig.Snapshot();
            snap.setDeclaredSchema(true);
            snap.setRowCount(1);
            snap.setColumns(List.of(idCol));
            snap.setRows(List.of(Map.of("id", 42)));
            snap.setFingerprint(req.fingerprint());
            cb.accept(snap, null);
            return true;
        });
        tmAGateway.getUserIdGatewaySessionHandlerMap().put("engine-a-user", engineASession);
        EngineMessageExecutionServiceImpl tmAExec = createEngineExecNode(
                tmAGateway, new SubscribeMap(), mock(NodeHealthManager.class),
                mock(NodeConnectionFactory.class), mock(ProxySubscriptionService.class));

        NodeHealthManager tmBHealthMgr = mock(NodeHealthManager.class);
        NodeHandler tmAHandler = new NodeHandler().nodeHealth(new NodeHealth().id("tm-a").online(1).health(100));
        when(tmBHealthMgr.getCurrentNodeHealth()).thenReturn(new NodeHealth().id("tm-b").online(1).health(100));
        when(tmBHealthMgr.getIdNodeHandlerMap()).thenReturn(Map.of("tm-a", tmAHandler));
        when(tmBHealthMgr.getAliveNode("tm-a")).thenReturn(tmAHandler);
        when(tmBHealthMgr.isNodeAlive("tm-a")).thenReturn(true);

        NodeConnectionFactory tmBConnFactory = mock(NodeConnectionFactory.class);
        AtomicInteger crossTmSends = new AtomicInteger();
        NodeConnection rawBridgeToTmA = bridgeNodeConnection("tm-a", tmAExec);
        NodeConnection countedBridge = new NodeConnection() {
            @Override
            public void init(NodeRegistry nodeRegistry, BiConsumer<NodeRegistry, String> biConsumer) {
                rawBridgeToTmA.init(nodeRegistry, biConsumer);
            }

            @Override
            public <Request extends MessageTracker, Response> Response send(String type, Request request, Type returnType) throws IOException {
                crossTmSends.incrementAndGet();
                return rawBridgeToTmA.send(type, request, returnType);
            }

            @Override
            public <Request extends MessageTracker, Response> void sendAsync(String type, Request request, Type returnType, BiConsumer<Response, Throwable> callback) throws IOException {
                crossTmSends.incrementAndGet();
                rawBridgeToTmA.sendAsync(type, request, returnType, callback);
            }

            @Override
            public boolean isReady() {
                return rawBridgeToTmA.isReady();
            }

            @Override
            public long getTouch() {
                return rawBridgeToTmA.getTouch();
            }

            @Override
            public void close() {
                rawBridgeToTmA.close();
            }

            @Override
            public String getWorkingIpPort() {
                return rawBridgeToTmA.getWorkingIpPort();
            }

            @Override
            public String getId() {
                return rawBridgeToTmA.getId();
            }

            @Override
            public DataMap memory(String keyRegex, String memoryLevel) {
                return rawBridgeToTmA.memory(keyRegex, memoryLevel);
            }
        };
        when(tmBConnFactory.getNodeConnection("tm-a")).thenReturn(countedBridge);

        EngineMessageExecutionServiceImpl tmBExec = createEngineExecNode(
                new GatewaySessionManager(), new SubscribeMap(), tmBHealthMgr,
                tmBConnFactory, mock(ProxySubscriptionService.class));

        CustomQueryPreviewRpc tmBPreviewRpc = new CustomQueryPreviewRpc() {
            @Override
            protected EngineMessageExecutionService executionService() {
                return tmBExec;
            }
        };

        CustomQueryRequest req = new CustomQueryRequest();
        req.setConnectionId("conn-cross-tm-1");
        req.setKind("sql");
        req.setQuery("SELECT id FROM orders ORDER BY id");
        req.setTimezone("UTC");
        req.setTimeoutSeconds(5);

        String prevNodeId = CommonUtils.getProperty("tapdata_node_id");
        CommonUtils.setProperty("tapdata_node_id", "tm-b");
        try {
            CustomQueryConfig.Snapshot snapshot = tmBPreviewRpc.testAsync(req, "user-preview-1").get(10, TimeUnit.SECONDS);
            assertNotNull(snapshot, "跨 TM 自定义查询预览必须成功拿回 Snapshot");
            assertEquals(1, crossTmSends.get(), "TM-B 本地无引擎连接时必须经跨 TM 节点连接实际转发 1 次至 TM-A");
            assertEquals(1, engineACallCount.get(), "TM-A 上的 Engine-A 必须真实收到 CustomQueryPreviewService.test");
            assertEquals(req.fingerprint(), snapshot.getFingerprint(), "返回指纹必须与请求指纹完全一致");
            assertEquals(1, snapshot.getRowCount());
            assertEquals(42, snapshot.getRows().get(0).get("id"));

            CountDownLatch holdEngine = new CountDownLatch(1);
            CountDownLatch twoInFlight = new CountDownLatch(2);
            when(engineASession.handleServiceCaller(any(ServiceCaller.class), any())).thenAnswer(inv -> {
                twoInFlight.countDown();
                BiConsumer<Object, Throwable> cb = inv.getArgument(1);
                CompletableFuture.runAsync(() -> {
                    try {
                        holdEngine.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    CustomQueryConfig.Snapshot s = new CustomQueryConfig.Snapshot();
                    s.setFingerprint(req.fingerprint());
                    cb.accept(s, null);
                });
                return true;
            });
            CompletableFuture<CustomQueryConfig.Snapshot> f1 = tmBPreviewRpc.testAsync(req, "user-preview-1");
            CompletableFuture<CustomQueryConfig.Snapshot> f2 = tmBPreviewRpc.testAsync(req, "user-preview-1");
            assertTrue(twoInFlight.await(5, TimeUnit.SECONDS));
            assertThrows(RejectedExecutionException.class, () -> tmBPreviewRpc.testAsync(req, "user-preview-1"),
                    "同一用户在跨 TM 预览在途达到 2 个时第 3 个必须被拒绝");
            holdEngine.countDown();
            assertNotNull(f1.get(5, TimeUnit.SECONDS));
            assertNotNull(f2.get(5, TimeUnit.SECONDS));
        } finally {
            if (prevNodeId == null) {
                System.clearProperty("tapdata_node_id");
            } else {
                CommonUtils.setProperty("tapdata_node_id", prevNodeId);
            }
        }
    }

    // ==================== DI-14-03 ====================

    @Test
    @DisplayName("DI-14-03 [HA] 跨 TM TaskInspect RPC 路由（传输层）：TaskServiceImpl#callEngineRpc 跳过 TM-B 本地 agent-b 精准投递至 TM-A 的 agent-a")
    void shouldRouteTaskInspectRpcAcrossTmBySubscribeProcessIdSkippingLocalOtherAgent() throws Throwable {
        String agentA = "engine-ti-a";
        String agentB = "engine-ti-b";

        SubscribeMap tmASubscribe = new SubscribeMap();
        ReflectionTestUtils.setField(tmASubscribe, "maxFrequencyLimiter", mock(MaxFrequencyLimiter.class));
        EngineSessionHandler engineASession = mock(EngineSessionHandler.class);
        List<ServiceCaller> engineACallers = new CopyOnWriteArrayList<>();
        when(engineASession.handleServiceCaller(any(ServiceCaller.class), any())).thenAnswer(inv -> {
            ServiceCaller sc = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            engineACallers.add(sc);
            cb.accept(null, null);
            return true;
        });
        tmASubscribe.getSubscribeIdSessionMap().put("processId_" + agentA, new ArrayList<>(List.of(engineASession)));
        EngineMessageExecutionServiceImpl tmAExec = createEngineExecNode(
                new GatewaySessionManager(), tmASubscribe, mock(NodeHealthManager.class),
                mock(NodeConnectionFactory.class), mock(ProxySubscriptionService.class));

        SubscribeMap tmBSubscribe = new SubscribeMap();
        ReflectionTestUtils.setField(tmBSubscribe, "maxFrequencyLimiter", mock(MaxFrequencyLimiter.class));
        EngineSessionHandler engineBSession = mock(EngineSessionHandler.class);
        AtomicInteger engineBCalls = new AtomicInteger();
        when(engineBSession.handleServiceCaller(any(ServiceCaller.class), any())).thenAnswer(inv -> {
            engineBCalls.incrementAndGet();
            ((BiConsumer<Object, Throwable>) inv.getArgument(1)).accept(null, null);
            return true;
        });
        tmBSubscribe.getSubscribeIdSessionMap().put("processId_" + agentB, new ArrayList<>(List.of(engineBSession)));

        ProxySubscriptionService proxySub = mock(ProxySubscriptionService.class);
        when(proxySub.subscribedNodeIdsByAll(eq("engine"), eq(Set.of("processId_" + agentA)), any()))
                .thenAnswer(inv -> new ArrayList<>(List.of("tm-a")));

        NodeHealthManager tmBHealthMgr = mock(NodeHealthManager.class);
        when(tmBHealthMgr.getCurrentNodeHealth()).thenReturn(new NodeHealth().id("tm-b").online(1).health(100));
        when(tmBHealthMgr.getAliveNode("tm-a")).thenReturn(new NodeHandler().nodeHealth(new NodeHealth().id("tm-a").online(1).health(100)));
        when(tmBHealthMgr.isNodeAlive("tm-a")).thenReturn(true);

        NodeConnectionFactory tmBConnFactory = mock(NodeConnectionFactory.class);
        when(tmBConnFactory.getNodeConnection("tm-a")).thenReturn(bridgeNodeConnection("tm-a", tmAExec));

        EngineMessageExecutionServiceImpl tmBExec = createEngineExecNode(
                new GatewaySessionManager(), tmBSubscribe, tmBHealthMgr, tmBConnFactory, proxySub);

        TaskServiceImpl taskServiceOnTmB = mock(TaskServiceImpl.class, CALLS_REAL_METHODS);

        String prevNodeId = CommonUtils.getProperty("tapdata_node_id");
        CommonUtils.setProperty("tapdata_node_id", "tm-b");
        try (MockedStatic<InstanceFactory> instMock = mockStatic(InstanceFactory.class)) {
            instMock.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(tmBExec);

            taskServiceOnTmB.callEngineRpc(agentA, Void.class, "TaskInspectRemoteService", "updateConfig", "task-1", Map.of("mode", "CUSTOM"));
            taskServiceOnTmB.callEngineRpc(agentA, Void.class, "TaskInspectRemoteService", "manualOperation", "manualCheck", Map.of("taskId", "task-1"));
        } finally {
            if (prevNodeId == null) {
                System.clearProperty("tapdata_node_id");
            } else {
                CommonUtils.setProperty("tapdata_node_id", prevNodeId);
            }
        }

        assertEquals(0, engineBCalls.get(), "TM-B 本地无关引擎 agent-b 严禁收到发往 agent-a 的 TaskInspect RPC");
        assertEquals(2, engineACallers.size(), "连在 TM-A 的 agent-a 必须精准收到热更新与手动复核两条 RPC");
        assertEquals("TaskInspectRemoteService", engineACallers.get(0).getClassName());
        assertEquals("updateConfig", engineACallers.get(0).getMethod());
        assertEquals(Set.of("processId_" + agentA), engineACallers.get(0).getSubscribeIds());
        assertEquals("manualOperation", engineACallers.get(1).getMethod());
    }

    // ==================== DI-14-07 ====================

    @Test
    @DisplayName("DI-14-07 [HA] 多引擎组/Tag 隔离调度：Cloud 严格按 Tag 隔离；私有化(isCloud=false)忽略 agentTags 串组缺陷探测")
    void shouldIsolateInspectSchedulingByEngineGroupTagsAndDetectOnPremTagBypass() {
        long now = System.currentTimeMillis();
        mongo.getCollection("Workers").insertOne(new Document("_id", new ObjectId())
                .append("worker_type", "connector")
                .append("process_id", "engine-group-a")
                .append("hostname", "host-a")
                .append("ping_time", now)
                .append("isDeleted", false)
                .append("stopping", false)
                .append("user_id", adminUser.getUserId())
                .append("customId", adminUser.getCustomerId())
                .append("agentTags", List.of("group-A")));
        mongo.getCollection("Workers").insertOne(new Document("_id", new ObjectId())
                .append("worker_type", "connector")
                .append("process_id", "engine-group-b")
                .append("hostname", "host-b")
                .append("ping_time", now)
                .append("isDeleted", false)
                .append("stopping", false)
                .append("user_id", adminUser.getUserId())
                .append("customId", adminUser.getCustomerId())
                .append("agentTags", List.of("group-B")));

        WorkerServiceImpl workerService = new WorkerServiceImpl(new WorkerRepository(mongo));
        SettingsService settingsSvc = mock(SettingsService.class);
        TaskService taskSvc = mock(TaskService.class);
        when(taskSvc.runningTaskNum(eq("engine-group-a"), any())).thenReturn(0);
        when(taskSvc.runningTaskNum(eq("engine-group-b"), any())).thenReturn(5);
        when(taskSvc.runningTaskNum(any(UserDetail.class))).thenReturn(5);

        ReflectionTestUtils.setField(workerService, "settingsService", settingsSvc);
        ReflectionTestUtils.setField(workerService, "taskService", taskSvc);
        ReflectionTestUtils.setField(workerService, "scheduleTasksService", mock(ScheduleTasksService.class));
        ReflectionTestUtils.setField(workerService, "mongoTemplate", mongo);

        Object prevSettingUtilSvc = ReflectionTestUtils.getField(SettingUtil.class, "settingsService");
        ReflectionTestUtils.setField(SettingUtil.class, "settingsService", settingsSvc);
        try {
            // 1. Cloud 模式（isCloud=true）：指定 group-B 必须严格落 engine-group-b，绝不串更空闲的 group-A
            when(settingsSvc.isCloud()).thenReturn(true);
            for (int i = 0; i < 5; i++) {
                InspectDto dto = new InspectDto();
                dto.setName("tag-isolated-cloud-" + i);
                dto.setAgentTags(List.of("group-B"));
                workerService.scheduleTaskToEngine(dto, adminUser);
                assertEquals("engine-group-b", dto.getAgentId(), "Cloud 模式指定引擎组 B 必须严格落组 B，绝不串组 A");
            }

            // 停掉组 B 后，Cloud 模式必须抛 Task.AgentNotFound 绝不降级串组 A
            mongo.getCollection("Workers").updateOne(
                    new Document("process_id", "engine-group-b"),
                    new Document("$set", new Document("stopping", true)));
            InspectDto cloudNoGroupB = new InspectDto();
            cloudNoGroupB.setName("tag-isolated-cloud-offline");
            cloudNoGroupB.setAgentTags(List.of("group-B"));
            BizException cloudEx = assertThrows(BizException.class,
                    () -> workerService.scheduleTaskToEngine(cloudNoGroupB, adminUser),
                    "组 B 无在线引擎时绝不可降级串到组 A");
            assertEquals("Task.AgentNotFound", cloudEx.getErrorCode());

            // 2. 私有化企业版模式（isCloud=false）：组 B 已下线仅组 A 在线；
            //    WorkerServiceImpl#calculationEngine(L531) 仅在 isCloud=true 时应用 agentTags 过滤，私有化部署下彻底串组到组 A！
            when(settingsSvc.isCloud()).thenReturn(false);
            InspectDto onPremNoGroupB = new InspectDto();
            onPremNoGroupB.setName("tag-isolated-onprem-offline");
            onPremNoGroupB.setAgentTags(List.of("group-B"));
            String scheduledOnPremAgent = null;
            BizException onPremEx = null;
            try {
                workerService.scheduleTaskToEngine(onPremNoGroupB, adminUser);
                scheduledOnPremAgent = onPremNoGroupB.getAgentId();
            } catch (BizException ex) {
                onPremEx = ex;
            }
            final String observedAgent = scheduledOnPremAgent;
            final BizException observedEx = onPremEx;
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#153/TM-DEF-20",
                    "WorkerServiceImpl#calculationEngine(L531) 仅在 isCloud=true 时按 agentTags 过滤，私有化部署下完全忽略校验任务的引擎组 Tag 隔离而串调度到组 A",
                    "私有化部署指定组 B 且组 B 下线时绝不得串调度到组 A",
                    () -> {
                        assertNotNull(observedEx, "私有化部署指定组 B 且组 B 下线时绝不得串调度到组 A，实际误调度到=" + observedAgent);
                        assertEquals("Task.AgentNotFound", observedEx.getErrorCode());
                    }
            );
        } finally {
            ReflectionTestUtils.setField(SettingUtil.class, "settingsService", prevSettingUtilSvc);
        }
    }
}
