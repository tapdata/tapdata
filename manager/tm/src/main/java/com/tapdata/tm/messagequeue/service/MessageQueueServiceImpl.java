/**
 * @title: MessageQueueService
 * @description:
 * @author lk
 * @date 2021/9/7
 */
package com.tapdata.tm.messagequeue.service;

import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.service.BaseService;
import com.tapdata.tm.commons.websocket.MessageInfo;
import com.tapdata.tm.commons.websocket.ReturnCallback;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.MessageQueue;
import com.tapdata.tm.messagequeue.repository.MessageQueueRepository;
import com.tapdata.tm.ws.dto.WebSocketResult;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import java.io.IOException;
import java.util.Date;

import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class MessageQueueServiceImpl extends MessageQueueService{

	public MessageQueueServiceImpl(MessageQueueRepository repository) {
		super(repository);
	}

	@Override
	protected void beforeSave(MessageQueueDto dto, UserDetail userDetail) {

	}

	public void save(MessageQueueDto dto){
		repository.save(convertToEntity(MessageQueue.class, dto));
	}

	public <T> void sendMessage(String receive, MessageInfo messageInfo){
		sendMessage(receive, messageInfo, null);
	}

	/**
	 * Not yet mature, temporarily not open for use
	 * @param receive
	 * @param messageInfo
	 * @param returnCallback
	 * @param <T>
	 */
	private <T> void sendMessage(String receive, MessageInfo messageInfo, ReturnCallback<T> returnCallback){
		if (messageInfo == null){
			throw new BizException("MessageQueue is null");
		}
		if (WebSocketManager.containsSession(receive)) {
			try {
				WebSocketManager.sendMessage(receive, messageInfo, returnCallback);
			} catch (Exception e) {
				log.error("Send message to WebSocket client failed, receive {}, errorType {}", receive, e.getClass().getSimpleName());
				if (returnCallback != null) {
					returnCallback.error("PushMessageFailed", e.getClass().getSimpleName());
				}
			}
		} else if (StringUtils.isNotBlank(receive)) {
			log.info("WebSocket client not found, save message data to queue, receive: {}", receive);
			MessageQueueDto messageQueueDto = new MessageQueueDto();
			messageQueueDto.setReceiver(receive);
			messageQueueDto.setType("v1");
			messageQueueDto.setData(messageInfo.toTextMessage());
			messageQueueDto.setCreateAt(new Date());
			save(messageQueueDto);
			WebSocketManager.cacheReturnCallback(receive, messageInfo, returnCallback);
		}
	}

	// Transport and serialization exceptions can include credential-bearing payloads in their messages.
	private static Exception deliveryDiagnostic(Exception error) {
		Exception diagnostic = new Exception(error.getClass().getName());
		diagnostic.setStackTrace(error.getStackTrace());
		return diagnostic;
	}

	public void sendMessage(MessageQueueDto messageDto){
		if (messageDto == null){
			throw new BizException("MessageQueue is null");
		}
		String logMessage = describeForLog(messageDto);
		log.info("WebSocket handle message, messageQueue: {}", logMessage);
		if(WebSocketManager.containsSession(messageDto.getReceiver())){
			try {
				WebSocketManager.sendMessage(messageDto.getReceiver(), JsonUtil.toJsonUseJackson(messageDto));
			} catch (Exception e) {
				Exception diagnostic = deliveryDiagnostic(e);
				log.error("WebSocket handle message failed, messageQueue: {}", logMessage, diagnostic);
				try {
					WebSocketManager.sendMessage(messageDto.getSender(), WebSocketResult.fail("WebSocket handle message failed"));
				} catch (IOException notificationFailure) {
					log.error("WebSocket send failure notification failed, sender: {}",
							messageDto.getSender(), deliveryDiagnostic(notificationFailure));
				}
				throw new BizException("SystemError", diagnostic, e.getClass().getSimpleName());
			}
		} else if (StringUtils.isNotBlank(messageDto.getReceiver())){
			log.info("SessionId not found, save message data to db, messageQueue: {}", logMessage);
			save(messageDto);
		} else {
			log.warn("SessionId, receiver not found,  save message data to db, messageQueue: {}", logMessage);
			save(messageDto);
		}
	}

	private static String describeForLog(MessageQueueDto message) {
		return "type=" + message.getType() + ", sender=" + message.getSender() + ", receiver=" + message.getReceiver();
	}

	public void sendPipeMessage(Map<String, Object> map, String sender, String receiver) {
		MessageQueueDto queueDto = new MessageQueueDto();
		queueDto.setSender(sender);
		queueDto.setReceiver(receiver);
		queueDto.setData(map);
		queueDto.setType("pipe");
		sendMessage(queueDto);
	}
}
