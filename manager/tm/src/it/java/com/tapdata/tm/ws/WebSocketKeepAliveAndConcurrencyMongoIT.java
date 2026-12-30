package com.tapdata.tm.ws;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskRestartSchedule;
import com.tapdata.tm.ws.dto.CollectionWatchCache;
import com.tapdata.tm.ws.dto.EditFlushCache;
import com.tapdata.tm.ws.dto.LogsCache;
import com.tapdata.tm.ws.dto.WebSocketInfo;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import com.tapdata.tm.ws.handler.EditFlushHandler;
import com.tapdata.tm.ws.handler.LogsHandler;
import com.tapdata.tm.ws.handler.NotificationHandler;
import com.tapdata.tm.ws.handler.WatchHandler;
import io.tapdata.testsupport.util.ConcurrencyTestHelper;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * TM-05.1（tapdata/tapdata-baseit#24，PR 必跑，L2 跨组件）：
 * 建连初始化 Ping 与 onEngineOnlineAsync、协议级 Pong 续命 vs JSON pong 无效、服务端覆写 TASK_PING 时间、
 * 断连全子缓存清理（含 LogsHandler 残留缺陷）、并发推帧串行化与 26+ 任务并发压测、多语言格式化与 autoCloseAgentSession 隔离。
 */
@Tag("tm-l2")
@DisplayName("TM-05.1 /ws/agent 保活心跳、并发帧串行化与缓存清理（L2 跨组件）")
class WebSocketKeepAliveAndConcurrencyMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private WebSocketServer webSocketServer;

    @Autowired
    private TaskRestartSchedule taskRestartSchedule;

    @Test
    @DisplayName("TM-05.1-05 建连注册、立即发送协议级 Ping、触发 onEngineOnlineAsync 与 lastKeepAliveTimestamp=0 缺陷")
    void tm05_1_05_shouldRegisterSendInitialPingTriggerEngineOnlineAndExposeZeroKeepAliveDefect() throws Exception {
        String tag = shortTag();
        String agentId = "ws-init-" + tag;
        MultiTenantAuthFixture.Identity admin = auth.admin("ws-init-t-" + tag);

        // 临时拦截 ApplicationContext.getBean(TaskRestartSchedule.class) 精确捕获 onEngineOnlineAsync(agentId) 实调
        ApplicationContext origAppCtx = (ApplicationContext) ReflectionTestUtils.getField(webSocketServer, "applicationContext");
        AtomicReference<String> triggeredAgent = new AtomicReference<>();
        TaskRestartSchedule spyRestart = mock(TaskRestartSchedule.class);
        doAnswer(inv -> {
            triggeredAgent.set(inv.getArgument(0));
            return null;
        }).when(spyRestart).onEngineOnlineAsync(any());
        ApplicationContext delegatingCtx = mock(ApplicationContext.class);
        when(delegatingCtx.getBean(TaskRestartSchedule.class)).thenReturn(spyRestart);

        AtomicInteger pingFrames = new AtomicInteger(0);
        CountDownLatch pingReceived = new CountDownLatch(1);
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        WebSocket ws = null;
        ReflectionTestUtils.setField(webSocketServer, "applicationContext", delegatingCtx);
        try {
            ws = client.newWebSocketBuilder()
                    .header("Authorization", "Bearer " + admin.accessToken())
                    .buildAsync(URI.create("ws://127.0.0.1:" + localPort + "/ws/agent?agentId=" + agentId),
                            new WebSocket.Listener() {
                                @Override
                                public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
                                    pingFrames.incrementAndGet();
                                    pingReceived.countDown();
                                    webSocket.request(1);
                                    // 故意不回复 Pong 以暴露新建会话 lastKeepAliveTimestamp=0L 缺陷
                                    return CompletableFuture.completedFuture(null);
                                }

                                @Override
                                public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                                    webSocket.request(1);
                                    return CompletableFuture.completedFuture(null);
                                }
                            }).join();

            assertTrue(pingReceived.await(5, TimeUnit.SECONDS), "建连后服务端必须立即发送一帧协议级 PingMessage");
            assertTrue(pingFrames.get() >= 1);
            awaitUntil(Duration.ofSeconds(5), () -> agentId.equals(triggeredAgent.get()),
                    "建连后必须触发 TaskRestartSchedule#onEngineOnlineAsync(agentId)");

            WebSocketInfo info = WebSocketManager.getSessionByUid(agentId);
            assertNotNull(info, "WebSocketManager 必须写入 wsCache");
            @SuppressWarnings("unchecked")
            Map<String, Object> locks = (Map<String, Object>) ReflectionTestUtils.getField(WebSocketManager.class, "sessionSendLocks");
            assertNotNull(locks);
            assertTrue(locks.containsKey(info.getId()), "WebSocketManager 必须初始化 sessionSendLocks");

            // 显式验证 WebSocketInfo 构造函数未初始化 lastKeepAliveTimestamp（默认为 0L）：
            // JDK WebSocket 客户端会自动回 Pong，这里改用原始 TCP 升级建立一个尚未回 Pong 的真实 Tomcat 会话，
            // 在首轮 checkConnectionKeepAlive() 触发时暴露新连接被立刻误杀关闭的缺陷
            String noPongAgent = "ws-nopong-" + tag;
            try (java.net.Socket rawSock = openRawWebSocketWithoutPong(noPongAgent, admin.accessToken())) {
                awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(noPongAgent) != null,
                        "原始 WS 连接未注册到 WebSocketManager");
                WebSocketInfo noPongInfo = WebSocketManager.getSessionByUid(noPongAgent);
                long initialTs = noPongInfo.getLastKeepAliveTimestamp();
                String noPongSessionId = noPongInfo.getId();
                webSocketServer.checkConnectionKeepAlive();
                boolean stillAliveAfterImmediateCheck = WebSocketManager.containsSessionId(noPongSessionId);

                assertTrue(initialTs > 0L, "新建会话 lastKeepAliveTimestamp 应初始化为当前时间戳，实际=" + initialTs);
                assertTrue(stillAliveAfterImmediateCheck, "刚建连 <1s 的会话在首轮保活检查中不应被误踢");
            } finally {
                WebSocketInfo npLeftover = WebSocketManager.getSessionByUid(noPongAgent);
                if (npLeftover != null) {
                    WebSocketManager.removeSession(npLeftover.getId());
                }
            }
        } finally {
            ReflectionTestUtils.setField(webSocketServer, "applicationContext", origAppCtx);
            if (ws != null) {
                ws.abort();
            }
            WebSocketInfo leftover = WebSocketManager.getSessionByUid(agentId);
            if (leftover != null) {
                WebSocketManager.removeSession(leftover.getId());
            }
        }
    }

    @Test
    @DisplayName("TM-05.1-06 / TM-03-10 协议级 Pong 续命保活 vs JSON pong 无效对照及 TASK_PING 服务端覆写时间")
    void tm05_1_06_shouldRefreshKeepAliveOnlyOnProtocolPongAndOverwriteTaskPingTime() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("ws-ka-" + tag);
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("ws-src"), "Mysql", "mysql-hash", Map.of(), admin.user());
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("ws-tgt"), "Mysql", "mysql-hash", Map.of(), admin.user());
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("ws-ping-task"), TaskDto.STATUS_RUNNING,
                srcConn, tgtConn, List.of("orders"), admin.user());

        // 1. 协议级 Pong 续命：发协议级 sendPong -> 刷新 lastKeepAliveTimestamp -> 连续 3 轮 checkConnectionKeepAlive 不踢断
        String liveAgent = "ws-live-" + tag;
        try (MinimalEngineClient ignored = MinimalEngineClient.connect(
                MinimalEngineClient.ConnectOptions.forAgent(localPort, liveAgent).bearerToken(admin.accessToken()))) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(liveAgent) != null, "liveAgent 未上线");
            WebSocketInfo liveInfo = WebSocketManager.getSessionByUid(liveAgent);
            String liveSessionId = liveInfo.getId();

            // 显式触发服务端 handlePongMessage（协议级 Pong）并验证时间戳刷新
            long beforePong = System.currentTimeMillis();
            ReflectionTestUtils.invokeMethod(webSocketServer, "handlePongMessage",
                    liveInfo.getSession(), new org.springframework.web.socket.PongMessage());
            assertTrue(liveInfo.getLastKeepAliveTimestamp() >= beforePong, "协议级 Pong 必须刷新 lastKeepAliveTimestamp");

            for (int round = 0; round < 3; round++) {
                webSocketServer.checkConnectionKeepAlive();
                assertTrue(WebSocketManager.containsSessionId(liveSessionId),
                        "协议级 Pong 续命后第 " + (round + 1) + " 轮检查必须保持在线");
            }

            // 2. TM-03-10：应用层 TASK_PING 服务端强制覆写漂移时间（客户端报 2000-01-01），落真 MongoDB 为当前服务端时间
            long clientSkewedTime = 946684800000L;
            String taskPingMsg = MAPPER.writeValueAsString(Map.of(
                    "type", "ping",
                    "data", Map.of(
                            "pingId", "p-" + tag,
                            "pingType", "TASK_PING",
                            "data", Map.of(
                                    "where", "{\"_id\":\"" + taskId.toHexString() + "\"}",
                                    "update", "{\"$set\":{\"pingTime\":" + clientSkewedTime + "}}"
                            )
                    )
            ));
            long serverBefore = System.currentTimeMillis();
            ignored.sendText(taskPingMsg);
            String pongReply = ignored.awaitMessage(m -> m.contains("\"pong\"") && m.contains("p-" + tag), Duration.ofSeconds(5));
            assertTrue(pongReply.contains("\"pingResult\":\"OK\""),
                    "TASK_PING 应返回成功回执: " + pongReply);

            Document taskDoc = seed.findTaskDoc(taskId);
            Long persistedPingTime = taskDoc.getLong("pingTime");
            assertNotNull(persistedPingTime, "TASK_PING 必须更新 MongoDB Task.pingTime");
            assertNotEquals(clientSkewedTime, persistedPingTime, "服务端必须覆写客户端漂移时钟");
            assertTrue(persistedPingTime >= serverBefore - 1000L && persistedPingTime <= System.currentTimeMillis() + 5000L,
                    "服务端覆写的 pingTime 应接近当前服务端时间: " + persistedPingTime);

            // 验证 WEBSOCKET_HEALTH 也能正常返回 OK
            String healthMsg = MAPPER.writeValueAsString(Map.of(
                    "type", "ping",
                    "data", Map.of("pingId", "h-" + tag, "pingType", "WEBSOCKET_HEALTH")));
            ignored.sendText(healthMsg);
            String healthReply = ignored.awaitMessage(m -> m.contains("h-" + tag), Duration.ofSeconds(5));
            assertTrue(healthReply.contains("\"pong\""), "WEBSOCKET_HEALTH 应回复 pong: " + healthReply);
        }

        // 3. 对照组：仅发应用层 JSON {"type":"pong"}（命中空实现 PongHandler）不刷新 lastKeepAliveTimestamp，超 45s 即踢断
        String staleAgent = "ws-stale-" + tag;
        try (MinimalEngineClient staleClient = MinimalEngineClient.connect(
                MinimalEngineClient.ConnectOptions.forAgent(localPort, staleAgent).bearerToken(admin.accessToken()))) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(staleAgent) != null, "staleAgent 未上线");
            WebSocketInfo staleInfo = WebSocketManager.getSessionByUid(staleAgent);
            String staleSessionId = staleInfo.getId();
            long staleTs = System.currentTimeMillis() - 50_000L;
            staleInfo.setLastKeepAliveTimestamp(staleTs);

            staleClient.sendText("{\"type\":\"pong\"}");
            // 再发一条 WEBSOCKET_HEALTH 做屏障，确保前一条 JSON pong 已被服务端按序处理完毕
            staleClient.sendText("{\"type\":\"ping\",\"data\":{\"pingId\":\"bar-" + tag + "\",\"pingType\":\"WEBSOCKET_HEALTH\"}}");
            staleClient.awaitMessage(m -> m.contains("bar-" + tag), Duration.ofSeconds(5));

            assertEquals(staleTs, staleInfo.getLastKeepAliveTimestamp(),
                    "JSON 文本 {\"type\":\"pong\"} 命中空实现 PongHandler，不得刷新 lastKeepAliveTimestamp");
            webSocketServer.checkConnectionKeepAlive();

            String closeReason = staleClient.awaitClosed(Duration.ofSeconds(5));
            assertNotNull(closeReason);
            assertFalse(WebSocketManager.containsSessionId(staleSessionId),
                    "超 45s 未收到协议级 Pong 后必须关闭并从 WebSocketManager 移除会话");
        }
    }

    @Test
    @DisplayName("TM-05.1-07 Ping IOException 驱逐与断连清理全子缓存一致性（含 LogsHandler 漏清缺陷）")
    void tm05_1_07_shouldEvictOnPingIoExceptionAndVerifyDisconnectSubCacheCleanup() throws Exception {
        String tag = shortTag();
        String ioErrId = "ws-ioerr-" + tag;
        String cleanId = "ws-clean-" + tag;
        String watchColl = "it_watch_" + tag;
        String notifUser = "it_notif_" + tag;
        String editTask = "it_edit_" + tag;
        String logsFlow = "it_flow_" + tag;

        try {
            // 1. 模拟 sendMessage(PingMessage) 抛 IOException -> checkAlive 立即驱逐会话
            WebSocketSession failingSession = mock(WebSocketSession.class);
            when(failingSession.getId()).thenReturn(ioErrId);
            when(failingSession.isOpen()).thenReturn(true);
            doThrow(new IOException("broken pipe")).when(failingSession).sendMessage(any(PingMessage.class));

            WebSocketInfo failingInfo = new WebSocketInfo(ioErrId, "agent-io-" + tag, null, "u1", failingSession, "127.0.0.1");
            failingInfo.setLastKeepAliveTimestamp(System.currentTimeMillis());
            WebSocketManager.addSession(failingInfo);

            webSocketServer.checkConnectionKeepAlive();
            assertFalse(WebSocketManager.containsSessionId(ioErrId), "发 Ping 抛 IOException 必须立即驱逐会话");

            // 2. 播种全部 4 个 Handler 子缓存后触发 afterConnectionClosed -> 验证一致性
            WebSocketSession cleanSession = mock(WebSocketSession.class);
            when(cleanSession.getId()).thenReturn(cleanId);
            WebSocketInfo cleanInfo = new WebSocketInfo(cleanId, "agent-clean-" + tag, null, "u2", cleanSession, "127.0.0.1");
            WebSocketManager.addSession(cleanInfo);

            CollectionWatchCache watchCache = new CollectionWatchCache();
            watchCache.addReceiverInfo("_id", List.of("doc-" + tag), "recv-" + tag, cleanId);
            WatchHandler.watchCacheMap.put(watchColl, watchCache);

            Map<String, String> notifSub = new ConcurrentHashMap<>();
            notifSub.put(cleanId, "recv-" + tag);
            NotificationHandler.notificationMap.put(notifUser, notifSub);

            List<EditFlushCache> editList = new CopyOnWriteArrayList<>();
            editList.add(new EditFlushCache(cleanId, "recv-" + tag));
            EditFlushHandler.editFlushMap.put(editTask, editList);

            List<LogsCache> logsList = new CopyOnWriteArrayList<>();
            logsList.add(new LogsCache(cleanId, "recv-" + tag));
            LogsHandler.logsMap.put(logsFlow, logsList);

            webSocketServer.afterConnectionClosed(cleanSession, CloseStatus.NORMAL);

            @SuppressWarnings("unchecked")
            Map<String, Object> locks = (Map<String, Object>) ReflectionTestUtils.getField(WebSocketManager.class, "sessionSendLocks");
            assertAll("断连后核心缓存与 Watch/Notification/EditFlush 全部清空",
                    () -> assertFalse(WebSocketManager.containsSessionId(cleanId)),
                    () -> assertFalse(locks.containsKey(cleanId)),
                    () -> assertEquals(0, watchCache.getReceiverInfoSize()),
                    () -> assertFalse(NotificationHandler.notificationMap.containsKey(notifUser)),
                    () -> assertFalse(EditFlushHandler.editFlushMap.containsKey(editTask))
            );

            boolean logsCleared = !LogsHandler.logsMap.containsKey(logsFlow);
            assertTrue(logsCleared, "断连清理必须同步清除 LogsHandler.logsMap 中的会话订阅");

            String unsubId = "ws-unsub-" + tag;
            String unsubFlow = "flow-unsub-" + tag;
            List<LogsCache> unsubList = new CopyOnWriteArrayList<>();
            unsubList.add(new LogsCache(unsubId, "recv-unsub-" + tag));
            LogsHandler.logsMap.put(unsubFlow, unsubList);
            com.tapdata.tm.ws.dto.MessageInfo unsubMsg = new com.tapdata.tm.ws.dto.MessageInfo();
            unsubMsg.setMessageType(com.tapdata.tm.ws.enums.MessageType.LOGS.getType());
            com.tapdata.tm.ws.dto.WebSocketContext unsubCtx = new com.tapdata.tm.ws.dto.WebSocketContext(unsubId, "recv-unsub-" + tag, "u2", unsubMsg);
            new com.tapdata.tm.ws.handler.UnsubscribeHandler().handleMessage(unsubCtx);
            assertFalse(LogsHandler.logsMap.containsKey(unsubFlow),
                    "UnsubscribeHandler 退订 logs 必须同步清除 LogsHandler.logsMap 中的会话订阅");
        } finally {
            WebSocketManager.removeSession(ioErrId);
            WebSocketManager.removeSession(cleanId);
            WatchHandler.watchCacheMap.remove(watchColl);
            NotificationHandler.notificationMap.remove(notifUser);
            EditFlushHandler.editFlushMap.remove(editTask);
            LogsHandler.removeSession(cleanId);
            LogsHandler.logsMap.remove(logsFlow);
        }
    }

    @Test
    @DisplayName("TM-05.1-08 / TM-03-12 / TM-03-13 并发帧串行化防 TEXT_PARTIAL_WRITING、已关闭跳过、26+ 任务防饥饿与心跳未加锁竞态")
    void tm05_1_08_shouldSerializeConcurrentSendsSkipClosedHandle26PlusTasksAndPinUnlockedPingRace() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("ws-conc-" + tag);

        // 1. session.isOpen() == false 时 sendMessage / sendMessageBySessionId 锁内安全跳过
        String closedId = "ws-closed-" + tag;
        WebSocketSession closedSession = mock(WebSocketSession.class);
        when(closedSession.getId()).thenReturn(closedId);
        when(closedSession.isOpen()).thenReturn(false);
        WebSocketManager.addSession(new WebSocketInfo(closedId, "agent-closed-" + tag, null, admin.user().getUserId(), closedSession, "127.0.0.1"));
        try {
            assertDoesNotThrow(() -> WebSocketManager.sendMessage("agent-closed-" + tag, "{\"type\":\"noop\"}"));
            assertDoesNotThrow(() -> WebSocketManager.sendMessageBySessionId(closedId, "{\"type\":\"noop\"}"));
            verify(closedSession, never()).sendMessage(any());
        } finally {
            WebSocketManager.removeSession(closedId);
        }

        // 2. TM-03-12：16 线程并发向同一真实在线 WS Session 推 160 帧，验证 0 次 TEXT_PARTIAL_WRITING 且 160 条 100% 送达
        String concAgent = "ws-conc-agent-" + tag;
        try (MinimalEngineClient client = MinimalEngineClient.connect(
                MinimalEngineClient.ConnectOptions.forAgent(localPort, concAgent).bearerToken(admin.accessToken()))) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(concAgent) != null, "concAgent 未上线");
            int threads = 16;
            int perThread = 10;
            ConcurrencyTestHelper.runConcurrently(threads, Duration.ofSeconds(15), workerIdx -> {
                for (int i = 0; i < perThread; i++) {
                    WebSocketManager.sendMessage(concAgent,
                            "{\"type\":\"it_burst\",\"seq\":\"w" + workerIdx + "-" + i + "\"}");
                }
            });
            awaitUntil(Duration.ofSeconds(10),
                    () -> client.receivedMessages().stream().filter(m -> m.contains("\"it_burst\"")).count() == threads * perThread,
                    "160 条并发推送消息未全部送达");

            // 3. TM-03-13：28 个在线任务高频并发操作（TASK_PING + 查询），SLA 内全部返回且无死锁
            ObjectId srcConn = seed.seedConnection(seed.uniqueName("t28-src"), "Mysql", "mysql-hash", Map.of(), admin.user());
            ObjectId tgtConn = seed.seedConnection(seed.uniqueName("t28-tgt"), "Mysql", "mysql-hash", Map.of(), admin.user());
            List<ObjectId> taskIds = new ArrayList<>();
            for (int i = 0; i < 28; i++) {
                taskIds.add(seed.seedMigrateTask(seed.uniqueName("t28-" + i), TaskDto.STATUS_RUNNING,
                        srcConn, tgtConn, List.of("t_" + i), admin.user()));
            }
            // 多条并行客户端连接（避免触发单个 JDK WebSocket 实例的客户端 Send pending 限制），28 线程齐跑压测 TM 端并发处理
            List<MinimalEngineClient> burstClients = new ArrayList<>();
            List<Object> sendGuards = new ArrayList<>();
            List<String> expectedPingIds = new ArrayList<>();
            int clientPoolSize = 4;
            try {
                for (int c = 0; c < clientPoolSize; c++) {
                    String burstAgent = "ws-burst-" + tag + "-" + c;
                    burstClients.add(MinimalEngineClient.connect(
                            MinimalEngineClient.ConnectOptions.forAgent(localPort, burstAgent).bearerToken(admin.accessToken())));
                    sendGuards.add(new Object());
                    awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(burstAgent) != null,
                            "burstAgent 未上线: " + burstAgent);
                }
                for (int i = 0; i < 28; i++) {
                    expectedPingIds.add("t28-p-" + tag + "-" + i);
                }
                ConcurrencyTestHelper.runConcurrently(28, Duration.ofSeconds(15), idx -> {
                    int bucket = idx % clientPoolSize;
                    MinimalEngineClient c = burstClients.get(bucket);
                    String pingId = expectedPingIds.get(idx);
                    String msg = MAPPER.writeValueAsString(Map.of(
                            "type", "ping",
                            "data", Map.of(
                                    "pingId", pingId,
                                    "pingType", "TASK_PING",
                                    "data", Map.of(
                                            "where", "{\"_id\":\"" + taskIds.get(idx).toHexString() + "\"}",
                                            "update", "{\"$set\":{\"pingTime\":" + System.currentTimeMillis() + "}}"
                                    )
                            )
                    ));
                    synchronized (sendGuards.get(bucket)) {
                        c.sendText(msg);
                    }
                });
                // 通过线程安全 receivedMessages() 快照验证全部 28 条任务心跳在 SLA 内均收到 OK 回执（避免多消费者竞争 inbox）
                awaitUntil(Duration.ofSeconds(10), () -> {
                    long okCount = burstClients.stream()
                            .flatMap(c -> c.receivedMessages().stream())
                            .filter(m -> m.contains("t28-p-" + tag + "-") && m.contains("\"pingResult\":\"OK\""))
                            .count();
                    return okCount >= 28;
                }, "28 个并发任务心跳未在 10s SLA 内全部收到 OK 回执");
                long distinctOk = expectedPingIds.stream()
                        .filter(pid -> burstClients.stream()
                                .flatMap(c -> c.receivedMessages().stream())
                                .anyMatch(m -> m.contains(pid) && m.contains("\"pingResult\":\"OK\"")))
                        .count();
                assertEquals(28L, distinctOk, "28 个独立任务心跳必须全部返回 pingResult=OK");
            } finally {
                for (MinimalEngineClient bc : burstClients) {
                    bc.close();
                }
            }
            ConcurrencyTestHelper.assertNoDeadlock();
        }

        // 4. 验证 WebSocketServer#checkConnectionKeepAlive(L90) 未经 sessionSendLocks 与 sendMessage 并发撞车触发 TEXT_PARTIAL_WRITING
        String raceId = "ws-race-" + tag;
        AtomicBoolean inSend = new AtomicBoolean(false);
        AtomicBoolean overlapDetected = new AtomicBoolean(false);
        CountDownLatch enteredTextSend = new CountDownLatch(1);
        CountDownLatch releaseTextSend = new CountDownLatch(1);
        WebSocketSession overlapDetectSession = mock(WebSocketSession.class);
        when(overlapDetectSession.getId()).thenReturn(raceId);
        when(overlapDetectSession.isOpen()).thenReturn(true);
        doAnswer(inv -> {
            WebSocketMessage<?> msg = inv.getArgument(0);
            if (!inSend.compareAndSet(false, true)) {
                overlapDetected.set(true);
                throw new IllegalStateException("The remote endpoint was in state [TEXT_PARTIAL_WRITING]");
            }
            try {
                if (msg instanceof TextMessage) {
                    enteredTextSend.countDown();
                    releaseTextSend.await(3, TimeUnit.SECONDS);
                }
                return null;
            } finally {
                inSend.set(false);
            }
        }).when(overlapDetectSession).sendMessage(any(WebSocketMessage.class));

        WebSocketInfo raceInfo = new WebSocketInfo(raceId, "agent-race-" + tag, null, admin.user().getUserId(), overlapDetectSession, "127.0.0.1");
        raceInfo.setLastKeepAliveTimestamp(System.currentTimeMillis());
        WebSocketManager.addSession(raceInfo);
        try {
            CompletableFuture<Void> textSender = CompletableFuture.runAsync(() -> {
                try {
                    WebSocketManager.sendMessageBySessionId(raceId, "{\"type\":\"concurrent_frame\"}");
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            assertTrue(enteredTextSend.await(3, TimeUnit.SECONDS), "文本帧未进入 sendMessage 临界区");
            CompletableFuture<Void> pingSender = CompletableFuture.runAsync(() -> {
                try {
                    webSocketServer.checkConnectionKeepAlive();
                } catch (IllegalStateException ignoredRace) {
                    // overlapDetectSession 已通过 overlapDetected=true 精确记录 TEXT_PARTIAL_WRITING 并发重叠
                } finally {
                    releaseTextSend.countDown();
                }
            });
            textSender.get(5, TimeUnit.SECONDS);
            pingSender.get(5, TimeUnit.SECONDS);

            assertFalse(overlapDetected.get(),
                    "心跳 Ping 必须与业务文本帧共享 sessionSendLocks 串行化，不得并发重叠触发 TEXT_PARTIAL_WRITING");
        } finally {
            releaseTextSend.countDown();
            WebSocketManager.removeSession(raceId);
        }
    }

    @Test
    @DisplayName("TM-05.1-09 formatMessageIfNeed 多语言转换、缺字段 NPE 边界与 autoCloseAgentSession 范围隔离")
    void tm05_1_09_shouldFormatI18nTestConnectionResultPinNpeBoundaryAndIsolateAutoClose() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("ws-i18n-" + tag);

        // 1. Cookie lang=zh_CN / lang=en_US Locale 解析与 formatMessageIfNeed 国际化转换
        WebSocketSession zhSession = mock(WebSocketSession.class);
        HttpHeaders zhHeaders = new HttpHeaders();
        zhHeaders.add("cookie", "foo=1; lang=zh_CN; bar=2");
        when(zhSession.getHandshakeHeaders()).thenReturn(zhHeaders);

        WebSocketSession enSession = mock(WebSocketSession.class);
        HttpHeaders enHeaders = new HttpHeaders();
        enHeaders.add("cookie", "lang=en_US");
        when(enSession.getHandshakeHeaders()).thenReturn(enHeaders);

        assertEquals(Locale.SIMPLIFIED_CHINESE, WebSocketManager.getLocale(zhSession));
        assertEquals(Locale.US, WebSocketManager.getLocale(enSession));

        String fullEventJson = MAPPER.writeValueAsString(Map.of(
                "type", "pipe",
                "data", Map.of(
                        "type", "testConnectionResult",
                        "result", Map.of(
                                "status", "invalid",
                                "response_body", Map.of(
                                        "validate_details", List.of(Map.of(
                                                "status", "failed",
                                                "item_exception", Map.of(
                                                        "message", "connect.failed.msg",
                                                        "reason", "connect.failed.reason",
                                                        "solution", "connect.failed.solution"
                                                )
                                        ))
                                )
                        )
                )
        ));
        String formattedZh = WebSocketManager.formatMessageIfNeed(fullEventJson, zhSession);
        String formattedEn = WebSocketManager.formatMessageIfNeed(fullEventJson, enSession);
        JsonNode zhNode = MAPPER.readTree(formattedZh);
        JsonNode enNode = MAPPER.readTree(formattedEn);
        assertAll("正常结构 testConnectionResult 经 formatMessageIfNeed 正确输出",
                () -> assertNotNull(zhNode.at("/data/result/response_body/validate_details/0/item_exception/message").asText()),
                () -> assertNotNull(enNode.at("/data/result/response_body/validate_details/0/item_exception/message").asText())
        );

        // 2. 缺失 response_body 时 formatMessageIfNeed 判空原样返回而不抛 NPE
        String missingBodyJson = MAPPER.writeValueAsString(Map.of(
                "type", "pipe",
                "data", Map.of(
                        "type", "testConnectionResult",
                        "result", Map.of("status", "invalid")
                )
        ));
        assertEquals(missingBodyJson, WebSocketManager.formatMessageIfNeed(missingBodyJson, enSession),
                "缺失 response_body 时应原样返回而不抛 NPE");

        String nonMapDetailJson = MAPPER.writeValueAsString(Map.of(
                "type", "pipe",
                "data", Map.of(
                        "type", "testConnectionResult",
                        "result", Map.of("response_body", Map.of("validate_details", List.of("bad-detail")))
                )
        ));
        assertDoesNotThrow(() -> WebSocketManager.formatMessageIfNeed(nonMapDetailJson, enSession),
                "validate_details 含非 Map 元素时不得抛 ClassCastException");

        String plainLogWithKeyword = "engine log line mentioning testConnectionResult raw text";
        assertEquals(plainLogWithKeyword, WebSocketManager.formatMessageIfNeed(plainLogWithKeyword, enSession),
                "非 JSON 日志文本含关键字时应原样返回而不抛异常");

        // 3. autoCloseAgentSession 仅关闭并移除带 agentId 的引擎会话，无 agentId 的浏览器会话保持在线
        String engineAgent = "ws-auto-eng-" + tag;
        try (MinimalEngineClient engineClient = MinimalEngineClient.connect(
                MinimalEngineClient.ConnectOptions.forAgent(localPort, engineAgent).bearerToken(admin.accessToken()));
             MinimalEngineClient browserClient = connectBrowserWithoutAgentId(admin.accessToken())) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(engineAgent) != null, "engineAgent 未上线");
            awaitUntil(Duration.ofSeconds(5),
                    () -> WebSocketManager.getConnectCount().values().stream()
                            .anyMatch(w -> w.getAgentId() == null && admin.user().getUserId().equals(w.getUserId())),
                    "无 agentId 浏览器会话未上线");

            WebSocketInfo browserInfo = WebSocketManager.getConnectCount().values().stream()
                    .filter(w -> w.getAgentId() == null && admin.user().getUserId().equals(w.getUserId()))
                    .findFirst()
                    .orElseThrow();

            WebSocketManager.autoCloseAgentSession();

            assertNotNull(engineClient.awaitClosed(Duration.ofSeconds(5)), "带 agentId 的引擎会话必须被 autoCloseAgentSession 关闭");
            assertNull(WebSocketManager.getSessionByUid(engineAgent), "引擎会话必须已从 wsCache 移除");
            assertTrue(WebSocketManager.containsSessionId(browserInfo.getId()), "无 agentId 的浏览器会话必须保持在 wsCache 中");
            assertTrue(browserInfo.getSession().isOpen(), "无 agentId 的浏览器会话必须保持打开");
            assertFalse(browserClient.isClosed(), "浏览器客户端不应收到断连");
        }
    }

    private java.net.Socket openRawWebSocketWithoutPong(String agentId, String bearerToken) throws IOException {
        java.net.Socket socket = new java.net.Socket("127.0.0.1", localPort);
        socket.setSoTimeout(5000);
        String key = java.util.Base64.getEncoder().encodeToString(
                UUID.randomUUID().toString().substring(0, 16).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        String req = "GET /ws/agent?agentId=" + agentId + " HTTP/1.1\r\n"
                + "Host: 127.0.0.1:" + localPort + "\r\n"
                + "Upgrade: websocket\r\n"
                + "Connection: Upgrade\r\n"
                + "Sec-WebSocket-Key: " + key + "\r\n"
                + "Sec-WebSocket-Version: 13\r\n"
                + "Authorization: Bearer " + bearerToken + "\r\n\r\n";
        socket.getOutputStream().write(req.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
        java.io.BufferedReader reader = new java.io.BufferedReader(
                new java.io.InputStreamReader(socket.getInputStream(), java.nio.charset.StandardCharsets.UTF_8));
        String status = reader.readLine();
        assertNotNull(status);
        assertTrue(status.contains("101"), "原始 WS 升级必须返回 101，实际: " + status);
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            // drain upgrade headers
        }
        return socket;
    }

    private MinimalEngineClient connectBrowserWithoutAgentId(String token) {
        URI uri = URI.create("ws://127.0.0.1:" + localPort + "/ws/agent");
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        WebSocket ws = client.newWebSocketBuilder()
                .header("Authorization", "Bearer " + token)
                .buildAsync(uri, new WebSocket.Listener() {
                    @Override
                    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                        webSocket.request(1);
                        return CompletableFuture.completedFuture(null);
                    }
                }).join();
        try {
            var ctor = MinimalEngineClient.class.getDeclaredConstructor(WebSocket.class);
            ctor.setAccessible(true);
            return ctor.newInstance(ws);
        } catch (Exception e) {
            ws.abort();
            throw new IllegalStateException(e);
        }
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
