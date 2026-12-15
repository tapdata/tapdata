package com.tapdata.tm.messagequeue.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.websocket.MessageInfo;
import com.tapdata.tm.commons.websocket.ReturnCallback;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.repository.MessageQueueRepository;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.slf4j.LoggerFactory;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class MessageQueueServiceImplTest {
    @Test
    void callbackReceivesOnlyTheDeliveryErrorType() {
        MessageQueueServiceImpl service = new MessageQueueServiceImpl(mock(MessageQueueRepository.class));
        MessageInfo message = mock(MessageInfo.class);
        ReturnCallback<?> callback = mock(ReturnCallback.class);
        try (MockedStatic<WebSocketManager> sockets = mockStatic(WebSocketManager.class)) {
            sockets.when(() -> WebSocketManager.containsSession("agent")).thenReturn(true);
            sockets.when(() -> WebSocketManager.sendMessage("agent", message, callback))
                    .thenThrow(new IllegalStateException("synthetic-payload"));

            ReflectionTestUtils.invokeMethod(service, "sendMessage", "agent", message, callback);

            verify(callback).error("PushMessageFailed", "IllegalStateException");
        }
    }

    @Test
    void formatsDeliveryFailureWithOnlyTheSafeExceptionType() {
        MessageQueueServiceImpl service = new MessageQueueServiceImpl(mock(MessageQueueRepository.class));
        MessageQueueDto delivery = new MessageQueueDto();
        delivery.setReceiver("agent");
        delivery.setSender("browser");

        Logger logger = (Logger) LoggerFactory.getLogger(MessageQueueServiceImpl.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (MockedStatic<WebSocketManager> sockets = mockStatic(WebSocketManager.class)) {
            sockets.when(() -> WebSocketManager.containsSession("agent")).thenReturn(true);
            sockets.when(() -> WebSocketManager.sendMessage(eq("agent"), anyString()))
                    .thenThrow(new IOException("synthetic-sensitive-detail"));

            BizException error = assertThrows(BizException.class, () -> service.sendMessage(delivery));

            assertEquals("SystemError", error.getErrorCode());
            assertTrue(error.getMessage().contains("IOException"), error.getMessage());
            assertFalse(error.getMessage().contains("{0}"));
            assertFalse(error.getMessage().contains("synthetic-sensitive-detail"));
            assertNotNull(error.getCause());
            assertFalse(error.getCause().toString().contains("synthetic-sensitive-detail"));
            assertTrue(error.getCause().getStackTrace().length > 0);
            ILoggingEvent failure = appender.list.stream().filter(event -> event.getThrowableProxy() != null)
                    .findFirst().orElseThrow();
            assertFalse(failure.getFormattedMessage().contains("synthetic-sensitive-detail"));
            assertEquals(IOException.class.getName(), failure.getThrowableProxy().getMessage());
            assertTrue(failure.getThrowableProxy().getStackTraceElementProxyArray().length > 0);
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @ParameterizedTest
    @CsvSource({"nested", "list", "json"})
    void excludesPayloadFromAgentQueueLogsRegardlessOfShape(String shape) {
        MessageQueueServiceImpl service = spy(new MessageQueueServiceImpl(mock(MessageQueueRepository.class)));
        MessageQueueDto delivery = new MessageQueueDto();
        delivery.setType("pipe");
        delivery.setReceiver("agent");
        Map<String, Object> connection = Map.of("config", Map.of("sslKey", "synthetic-queued-key"));
        Object payload = switch (shape) {
            case "nested" -> Map.of("connection", connection);
            case "list" -> Map.of("connections", java.util.List.of(connection));
            case "json" -> "{\"connection\":{\"config\":{\"sslKey\":\"synthetic-queued-key\"}}}";
            default -> throw new AssertionError(shape);
        };
        delivery.setData(payload);
        doNothing().when(service).save(delivery);

        Logger logger = (Logger) LoggerFactory.getLogger(MessageQueueServiceImpl.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (MockedStatic<WebSocketManager> sockets = mockStatic(WebSocketManager.class)) {
            sockets.when(() -> WebSocketManager.containsSession("agent")).thenReturn(false);

            service.sendMessage(delivery);

            verify(service).save(delivery);
            assertTrue(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("agent")));
            assertFalse(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("synthetic-queued-key")));
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @ParameterizedTest
    @CsvSource({"true, false, true", "false, false, true", "true, true, true", "false, true, true",
            "true, true, false", "false, false, false"})
    void excludesConnectionSecretsFromDeliveryLogs(boolean agentConnected, boolean topLevel, boolean ssl) {
        String privateKey = "synthetic-ssl-private-key";
        MessageQueueServiceImpl service = spy(new MessageQueueServiceImpl(mock(MessageQueueRepository.class)));
        MessageQueueDto delivery = new MessageQueueDto();
        delivery.setType("pipe");
        delivery.setReceiver("agent");
        delivery.setSender("browser");
        Map<String, Object> credentials = ssl
                ? Map.of("sslKey", privateKey, "sslPass", "synthetic-passphrase")
                : Map.of("database_password", privateKey, "database_uri", "mongodb://tap:synthetic-passphrase@localhost/db");
        Map<String, Object> data = new java.util.HashMap<>(Map.of("type", "testConnection"));
        if (topLevel) {
            data.putAll(credentials);
        } else {
            data.put("config", credentials);
        }
        delivery.setData(data);
        if (!agentConnected) {
            doNothing().when(service).save(delivery);
        }

        Logger logger = (Logger) LoggerFactory.getLogger(MessageQueueServiceImpl.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (MockedStatic<WebSocketManager> sockets = mockStatic(WebSocketManager.class)) {
            sockets.when(() -> WebSocketManager.containsSession("agent")).thenReturn(agentConnected);

            service.sendMessage(delivery);

            if (agentConnected) {
                sockets.verify(() -> WebSocketManager.sendMessage(eq("agent"), contains(privateKey)));
            } else {
                verify(service).save(delivery);
            }
            assertTrue(appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains("agent")));
            assertFalse(appender.list.stream().map(ILoggingEvent::getFormattedMessage)
                    .anyMatch(message -> message.contains(privateKey) || message.contains("synthetic-passphrase")));
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }
}
