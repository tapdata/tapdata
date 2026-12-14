package com.tapdata.tm.messagequeue.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.repository.MessageQueueRepository;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.slf4j.LoggerFactory;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class MessageQueueServiceImplTest {
    @ParameterizedTest
    @CsvSource({"true, false", "false, false", "true, true", "false, true"})
    void excludesSslPrivateKeyFromDeliveryLogs(boolean agentConnected, boolean topLevel) {
        String privateKey = "synthetic-ssl-private-key";
        MessageQueueServiceImpl service = spy(new MessageQueueServiceImpl(mock(MessageQueueRepository.class)));
        MessageQueueDto delivery = new MessageQueueDto();
        delivery.setType("pipe");
        delivery.setReceiver("agent");
        delivery.setSender("browser");
        Map<String, Object> credentials = Map.of("sslKey", privateKey, "sslPass", "synthetic-passphrase");
        delivery.setData(topLevel ? credentials : Map.of("type", "testConnection", "config", credentials));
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
