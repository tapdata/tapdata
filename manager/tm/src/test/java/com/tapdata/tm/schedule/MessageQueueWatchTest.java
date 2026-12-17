package com.tapdata.tm.schedule;

import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.ws.endpoint.WebSocketClusterServer;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import com.tapdata.tm.ws.enums.MessageType;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.springframework.data.mongodb.core.query.Query;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class MessageQueueWatchTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-17T02:00:00Z");

    private MessageQueueService messageQueueService;
    private WebSocketServer webSocketServer;
    private MessageQueueWatch watch;

    @BeforeEach
    void setUp() {
        WebSocketClusterServer.agentMap.clear();
        messageQueueService = mock(MessageQueueService.class);
        webSocketServer = mock(WebSocketServer.class);
        watch = new MessageQueueWatch();
        watch.setMessageQueueService(messageQueueService);
        watch.setWebSocketServer(webSocketServer);
        watch.setClock(Clock.fixed(FIXED_NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void tearDown() {
        WebSocketClusterServer.agentMap.clear();
    }

    @Test
    void fetchNewMessageSkipsQueryWhenNoOnlineClients() {
        try (MockedStatic<WebSocketManager> wsMock = mockStatic(WebSocketManager.class)) {
            wsMock.when(WebSocketManager::getAllClientId).thenReturn(Collections.emptyList());

            watch.fetchNewMessage();

            verify(messageQueueService, never()).findAll(any(Query.class));
        }
    }

    @Test
    void fetchNewMessageAlwaysAppliesTimeWindowAndOnlyDeliversClaimedMessages() {
        ObjectId claimedId = new ObjectId();
        ObjectId alreadyClaimedId = new ObjectId();

        MessageQueueDto claimedMsg = new MessageQueueDto();
        claimedMsg.setId(claimedId);
        claimedMsg.setType(MessageType.PIPE.getType());
        claimedMsg.setReceiver("engine-1");
        claimedMsg.setData(new HashMap<>(Map.of("type", "testConnection")));

        MessageQueueDto racedMsg = new MessageQueueDto();
        racedMsg.setId(alreadyClaimedId);
        racedMsg.setType(MessageType.PIPE.getType());
        racedMsg.setReceiver("engine-1");
        racedMsg.setData(new HashMap<>(Map.of("type", "testConnection")));

        when(messageQueueService.findAll(any(Query.class))).thenReturn(List.of(claimedMsg, racedMsg));
        when(messageQueueService.claimMessage(claimedId)).thenReturn(true);
        when(messageQueueService.claimMessage(alreadyClaimedId)).thenReturn(false);

        try (MockedStatic<WebSocketManager> wsMock = mockStatic(WebSocketManager.class)) {
            wsMock.when(WebSocketManager::getAllClientId).thenReturn(List.of("engine-1"));

            watch.fetchNewMessage();

            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            verify(messageQueueService, times(1)).findAll(queryCaptor.capture());
            Document queryDoc = queryCaptor.getValue().getQueryObject();
            Document createTimeFilter = queryDoc.get("createTime", Document.class);
            assertNotNull(createTimeFilter);
            assertEquals(Date.from(FIXED_NOW.minusMillis(MessageQueueWatch.DEFAULT_MAX_MESSAGE_AGE_MS)),
                    createTimeFilter.getDate("$gte"));

            Document receiverFilter = queryDoc.get("receiver", Document.class);
            assertNotNull(receiverFilter);
            assertEquals(List.of("engine-1"), receiverFilter.get("$in"));

            wsMock.verify(() -> WebSocketManager.sendMessage(eq("engine-1"), anyString()), times(1));
        }
    }

    @Test
    void fetchNewMessageFallsBackToDefaultWindowWhenConfiguredNonPositive() {
        watch.setMaxMessageAgeMs(0L);
        when(messageQueueService.findAll(any(Query.class))).thenReturn(Collections.emptyList());

        try (MockedStatic<WebSocketManager> wsMock = mockStatic(WebSocketManager.class)) {
            wsMock.when(WebSocketManager::getAllClientId).thenReturn(List.of("engine-1"));

            watch.fetchNewMessage();

            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            verify(messageQueueService, times(1)).findAll(queryCaptor.capture());
            Document createTimeFilter = queryCaptor.getValue().getQueryObject().get("createTime", Document.class);
            assertEquals(Date.from(FIXED_NOW.minusMillis(MessageQueueWatch.DEFAULT_MAX_MESSAGE_AGE_MS)),
                    createTimeFilter.getDate("$gte"));
        }
    }
}
