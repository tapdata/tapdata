package com.tapdata.tm.schedule;

import com.tapdata.tm.messagequeue.InMemoryMessageQueueMongo;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.repository.MessageQueueRepository;
import com.tapdata.tm.messagequeue.service.MessageQueueServiceImpl;
import com.tapdata.tm.ws.dto.WebSocketInfo;
import com.tapdata.tm.ws.endpoint.WebSocketClusterServer;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import com.tapdata.tm.ws.enums.MessageType;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * L2 多 TM 组件级集成测试：使用真实 MessageQueueRepository、MessageQueueServiceImpl、MessageQueueWatch
 * 与 WebSocketManager 验证双 TM 切换、超窗历史积压与并发轮询下不重放、不重复投递。
 */
@Timeout(15)
class MessageQueueWatchMultiTmIT {

    private static final Instant T0 = Instant.parse("2026-12-03T02:00:00Z");
    private static final Instant T_TWO_WEEKS_LATER = Instant.parse("2026-12-17T01:24:20Z");

    private InMemoryMessageQueueMongo sharedMongo;
    private MessageQueueServiceImpl serviceTm1;
    private MessageQueueServiceImpl serviceTm2;
    private MessageQueueWatch tm1Watch;
    private MessageQueueWatch tm2Watch;
    private final List<String> registeredSessionIds = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        WebSocketClusterServer.agentMap.clear();
        sharedMongo = new InMemoryMessageQueueMongo();
        MessageQueueRepository repoTm1 = new MessageQueueRepository(sharedMongo.template());
        MessageQueueRepository repoTm2 = new MessageQueueRepository(sharedMongo.template());
        serviceTm1 = new MessageQueueServiceImpl(repoTm1);
        serviceTm2 = new MessageQueueServiceImpl(repoTm2);

        tm1Watch = new MessageQueueWatch();
        tm1Watch.setMessageQueueService(serviceTm1);
        tm1Watch.setWebSocketServer(mock(WebSocketServer.class));
        tm1Watch.setClock(Clock.fixed(T0, ZoneOffset.UTC));

        tm2Watch = new MessageQueueWatch();
        tm2Watch.setMessageQueueService(serviceTm2);
        tm2Watch.setWebSocketServer(mock(WebSocketServer.class));
        tm2Watch.setClock(Clock.fixed(T0, ZoneOffset.UTC));
    }

    @AfterEach
    void tearDown() {
        for (String sid : registeredSessionIds) {
            WebSocketManager.removeSession(sid);
        }
        registeredSessionIds.clear();
        WebSocketClusterServer.agentMap.clear();
    }

    @Test
    @DisplayName("双TM切换不重放：TM-1消费历史testConnection消息后下线，Engine切至TM-2不会重放旧消息")
    void should_not_replay_consumed_or_stale_test_connection_when_engine_fails_over_to_standby_tm() throws Exception {
        List<String> deliveredToEngine = new CopyOnWriteArrayList<>();
        List<String> deliveredToBrowser = new CopyOnWriteArrayList<>();

        // 1. Two weeks ago: TM-2 holds an unrelated browser session (used to freeze TM-2 offset)
        String browserSession = registerClient("browser-standby", null, deliveredToBrowser);
        tm2Watch.fetchNewMessage();

        // 2. Old-password testConnection messages enqueued for engine-a and delivered by TM-1
        enqueueTestConnection(serviceTm2, "engine-a", "old-password-1", Date.from(T0.minusSeconds(5)));
        enqueueTestConnection(serviceTm2, "engine-a", "old-password-2", Date.from(T0.minusSeconds(3)));

        String engineSessionOnTm1 = registerClient("ws-engine-a-1", "engine-a", deliveredToEngine);
        tm1Watch.fetchNewMessage();
        assertEquals(2, deliveredToEngine.size(), "TM-1 should deliver both fresh messages once");
        assertEquals(0L, sharedMongo.countDocuments(), "Claimed messages must be removed from MessageQueue");

        // 3. Also simulate a legacy pre-upgrade stale document still sitting in Mongo from two weeks ago
        sharedMongo.insertRawDocument(new Document("_id", new ObjectId())
                .append("type", MessageType.PIPE.getType())
                .append("receiver", "engine-a")
                .append("createTime", Date.from(T0))
                .append("data", new HashMap<>(Map.of("type", "testConnection", "password", "legacy-stale-password"))));

        // 4. Two weeks later: TM-1 exits, engine-a reconnects to TM-2
        WebSocketManager.removeSession(engineSessionOnTm1);
        deliveredToEngine.clear();
        registerClient("ws-engine-a-2", "engine-a", deliveredToEngine);
        tm2Watch.setClock(Clock.fixed(T_TWO_WEEKS_LATER, ZoneOffset.UTC));
        tm2Watch.fetchNewMessage();

        assertTrue(deliveredToEngine.isEmpty(),
                "Failover to standby TM must not replay previously consumed or two-week-old testConnection messages");
        assertTrue(deliveredToBrowser.isEmpty());
        WebSocketManager.removeSession(browserSession);
    }

    @Test
    @DisplayName("超窗口旧消息拦截：超过maxMessageAgeMs未消费的陈旧消息不会在Engine重新上线后重放")
    void should_filter_out_expired_unconsumed_messages_beyond_window() throws Exception {
        List<String> delivered = new CopyOnWriteArrayList<>();
        tm1Watch.setClock(Clock.fixed(T_TWO_WEEKS_LATER, ZoneOffset.UTC));
        tm1Watch.setMaxMessageAgeMs(120_000L);

        // One stale unconsumed message (5 minutes old) and one fresh message (30 seconds old)
        enqueueTestConnection(serviceTm1, "engine-b", "stale-5m-password",
                Date.from(T_TWO_WEEKS_LATER.minusSeconds(300)));
        enqueueTestConnection(serviceTm1, "engine-b", "fresh-30s-password",
                Date.from(T_TWO_WEEKS_LATER.minusSeconds(30)));

        registerClient("ws-engine-b", "engine-b", delivered);
        tm1Watch.fetchNewMessage();

        assertEquals(1, delivered.size());
        assertTrue(delivered.get(0).contains("fresh-30s-password"));
        assertTrue(delivered.stream().noneMatch(m -> m.contains("stale-5m-password")));
    }

    @Test
    @DisplayName("双TM并发切换至多投递一次：窗口内在途新消息在节点切换后正常投递且多TM并发轮询不重复")
    void should_deliver_in_flight_message_at_most_once_across_concurrent_tms() throws Exception {
        int totalMessages = 20;
        tm1Watch.setClock(Clock.fixed(T_TWO_WEEKS_LATER, ZoneOffset.UTC));
        tm2Watch.setClock(Clock.fixed(T_TWO_WEEKS_LATER, ZoneOffset.UTC));

        for (int i = 0; i < totalMessages; i++) {
            enqueueTestConnection(serviceTm1, "engine-c", "fresh-msg-" + i,
                    Date.from(T_TWO_WEEKS_LATER.minusSeconds(10)));
        }

        List<String> deliveredPayloads = new CopyOnWriteArrayList<>();
        registerClient("ws-engine-c", "engine-c", deliveredPayloads);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch start = new CountDownLatch(1);
            Future<?> f1 = pool.submit(() -> {
                awaitQuietly(start);
                tm1Watch.fetchNewMessage();
            });
            Future<?> f2 = pool.submit(() -> {
                awaitQuietly(start);
                tm2Watch.fetchNewMessage();
            });
            start.countDown();
            f1.get(10, TimeUnit.SECONDS);
            f2.get(10, TimeUnit.SECONDS);

            assertEquals(totalMessages, deliveredPayloads.size(),
                    "Every in-flight message must be delivered exactly once across concurrent TMs");
            Set<String> uniquePayloads = new HashSet<>(deliveredPayloads);
            assertEquals(totalMessages, uniquePayloads.size(), "No duplicate delivery permitted");
            assertEquals(0L, sharedMongo.countDocuments(), "All claimed messages must be deleted");
        } finally {
            pool.shutdownNow();
        }
    }

    private String registerClient(String sessionId, String agentId, List<String> sink) throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn(sessionId);
        when(session.isOpen()).thenReturn(true);
        doAnswer(inv -> {
            Object msg = inv.getArgument(0);
            if (msg instanceof TextMessage textMessage) {
                sink.add(textMessage.getPayload());
            }
            return null;
        }).when(session).sendMessage(any());

        WebSocketInfo info = new WebSocketInfo(sessionId, agentId, null, "test-user", session, "127.0.0.1");
        WebSocketManager.addSession(info);
        registeredSessionIds.add(sessionId);
        return sessionId;
    }

    private static void enqueueTestConnection(MessageQueueServiceImpl service, String receiver, String marker, Date createdAt) {
        MessageQueueDto dto = new MessageQueueDto();
        dto.setType(MessageType.PIPE.getType());
        dto.setReceiver(receiver);
        dto.setCreateAt(createdAt);
        dto.setData(new HashMap<>(Map.of("type", "testConnection", "marker", marker)));
        service.save(dto);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
