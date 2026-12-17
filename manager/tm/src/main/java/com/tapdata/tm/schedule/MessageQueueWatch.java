package com.tapdata.tm.schedule;

import com.tapdata.manager.common.utils.JsonUtil;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.commons.websocket.MessageInfo;
import com.tapdata.tm.commons.websocket.MessageInfoBuilder;
import com.tapdata.tm.commons.websocket.v1.MessageInfoV1;
import com.tapdata.tm.init.patches.daas.V4_26_2_MessageQueue_TTL_Index;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.ws.endpoint.WebSocketClusterServer;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import com.tapdata.tm.ws.enums.MessageType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Clock;
import java.util.*;

/**
 * Watch message queue collection, read and process new document.
 */
@Service
@Slf4j
public class MessageQueueWatch{

    static final long DEFAULT_MAX_MESSAGE_AGE_MS = 120_000L;

    @Autowired
    private WebSocketServer webSocketServer;

    @Autowired
    private MessageQueueService messageQueueService;

    @Value("${tapdata.message-queue.max-age-ms:120000}")
    private long maxMessageAgeMs = DEFAULT_MAX_MESSAGE_AGE_MS;

    private Clock clock = Clock.systemUTC();

    void setWebSocketServer(WebSocketServer webSocketServer) {
        this.webSocketServer = webSocketServer;
    }

    void setMessageQueueService(MessageQueueService messageQueueService) {
        this.messageQueueService = messageQueueService;
    }

    void setMaxMessageAgeMs(long maxMessageAgeMs) {
        this.maxMessageAgeMs = maxMessageAgeMs;
    }

    void setClock(Clock clock) {
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    @Scheduled(fixedDelay = 1000)
    public void fetchNewMessage() {

        List<String> wsClientIds = WebSocketManager.getAllClientId();
        Set<String> agentClientIds = WebSocketClusterServer.agentMap.keySet();

        List<String> clientIds = new ArrayList<>();
        if (wsClientIds != null && !wsClientIds.isEmpty()) {
            clientIds.addAll(wsClientIds);
        }
        if (agentClientIds != null && !agentClientIds.isEmpty()) {
            clientIds.addAll(agentClientIds);
        }

        if (clientIds.isEmpty()) {
            return;
        }

        long windowMs = maxMessageAgeMs > 0 ? maxMessageAgeMs : DEFAULT_MAX_MESSAGE_AGE_MS;
        Date cutoff = Date.from(clock.instant().minusMillis(windowMs));
        Criteria criteria = Criteria.where("createTime").gte(cutoff).and("receiver").in(clientIds);
        Query query = Query.query(criteria);
        query.with(Sort.by(Sort.Order.asc("_id")));

        List<MessageQueueDto> messages = messageQueueService.findAll(query);
        for (MessageQueueDto messageQueueDto : messages) {
            if (messageQueueDto == null || messageQueueDto.getId() == null) {
                continue;
            }
            if (!messageQueueService.claimMessage(messageQueueDto.getId())) {
                continue;
            }
            try {
                dispatchMessage(messageQueueDto);
            } catch (RuntimeException e) {
                log.error("Dispatch message {} to client {} failed",
                        messageQueueDto.getId(), messageQueueDto.getReceiver(), e);
            }
        }
    }

    /**
     * Periodic fallback cleanup for expired messages that lack {@code last_updated}
     * (e.g. written by an older TM node during rolling upgrade or rollback).
     */
    @Scheduled(fixedDelayString = "${tapdata.message-queue.cleanup-interval-ms:600000}")
    public void cleanupExpiredMessages() {
        Date cutoff = Date.from(clock.instant().minusSeconds(V4_26_2_MessageQueue_TTL_Index.TTL_SECONDS));
        Query expiredQuery = Query.query(new Criteria().orOperator(
                Criteria.where("createTime").lt(cutoff),
                Criteria.where("createTime").exists(false)
        ));
        try {
            long deleted = messageQueueService.deleteAll(expiredQuery);
            if (deleted > 0) {
                log.info("Periodic MessageQueue cleanup removed {} expired document(s)", deleted);
            }
        } catch (RuntimeException e) {
            log.warn("Periodic MessageQueue cleanup failed", e);
        }
    }

    private void dispatchMessage(MessageQueueDto messageQueueDto) {
        List<String> types = Lists.newArrayList(MessageType.PIPE.getType(), MessageType.TEST_RUN.getType());

        if (types.contains(messageQueueDto.getType()) && StringUtils.isNotBlank(messageQueueDto.getReceiver())) {
            Object dataObject = messageQueueDto.getData();
            //todo  这个地方需要优化
            // 这里主要是因为  存到messageQueue里，再查出来的话，id会变成ObjectId ,所以做这样的处理
            if (dataObject instanceof Map) {
                if (((Map) dataObject).containsKey("id") && ((Map<?, ?>) dataObject).get("id") instanceof Map
                        && ((Map) ((Map<?, ?>) dataObject).get("id")).containsKey("$oid")) {
                    ((Map) dataObject).put("id", ((Map) ((Map<?, ?>) dataObject).get("id")).get("$oid"));
                }
                messageQueueDto.setData(dataObject);
            }
            try {
                WebSocketManager.sendMessage(messageQueueDto.getReceiver(), JsonUtil.toJsonUseJackson(messageQueueDto));

            } catch (IOException e) {
                log.error("Send message to client {} failed", messageQueueDto.getReceiver(), e);
            }
        } else if (MessageInfoV1.VERSION.equals(messageQueueDto.getType())) {
            Object dataObject = messageQueueDto.getData();
            if (dataObject == null) {
                log.warn("Skip v1 message {} with null data for client {}",
                        messageQueueDto.getId(), messageQueueDto.getReceiver());
                return;
            }
            MessageInfo messageInfo = MessageInfoBuilder.parse(dataObject.toString());
            if (messageInfo != null) {
                if (MessageInfoV1.RETURN_TYPE.equals(((MessageInfoV1) messageInfo).getType())) {
                    if (WebSocketManager.containsResultCallback(messageInfo.getReqId())) {
                        webSocketServer.handlerResult((MessageInfoV1) messageInfo);
                    }
                } else if (StringUtils.isNotBlank(messageQueueDto.getReceiver())) {
                    try {
                        WebSocketManager.sendMessage(messageQueueDto.getReceiver(), messageInfo);
                    } catch (IOException e) {
                        log.error("Send message to client {} failed", messageQueueDto.getReceiver(), e);
                    }
                }
            }
        } else if (MessageType.PIPE_CLUSTER.getType().equals(messageQueueDto.getType())
                && StringUtils.isNotBlank(messageQueueDto.getReceiver())) {
            Object dataObject = messageQueueDto.getData();
            if (dataObject == null) {
                log.warn("Skip cluster message {} with null data for client {}",
                        messageQueueDto.getId(), messageQueueDto.getReceiver());
                return;
            }
            try {
                WebSocketClusterServer.sendMessage(messageQueueDto.getReceiver(), dataObject.toString());
            } catch (IOException e) {
                log.error("Send cluster message to client {} failed", messageQueueDto.getReceiver(), e);
            }
        }
    }

}
