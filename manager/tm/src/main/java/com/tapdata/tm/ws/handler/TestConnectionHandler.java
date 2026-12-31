/**
 * @title: TestConnectionHandler
 * @description:
 * @author lk
 * @date 2021/9/9
 */
package com.tapdata.tm.ws.handler;

import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.WebSocketAudit;
import org.springframework.beans.factory.annotation.Autowired;

import com.alibaba.fastjson.JSONObject;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.commons.base.dto.SchedulableDto;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.commons.schema.DataSourceEnum;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.AES256Util;
import com.tapdata.tm.utils.FunctionUtils;
import com.tapdata.tm.utils.Lists;
import com.tapdata.tm.utils.MapUtils;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import com.tapdata.tm.ws.annotation.WebSocketMessageHandler;
import com.tapdata.tm.ws.dto.MessageInfo;
import com.tapdata.tm.ws.dto.WebSocketContext;
import com.tapdata.tm.ws.dto.WebSocketResult;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.enums.MessageType;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.URLEncoder;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_KEY_CONFIG_PATH;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_KEY_MASK;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_PASSPHRASE_CONFIG_PATH;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.hasMaskedSslValue;
import static com.tapdata.tm.ds.utils.UriRootConvertUtils.isMaskedMongoUri;
import static com.tapdata.tm.ds.utils.UriRootConvertUtils.restoreMaskedMongoUri;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.restoreSslSecrets;
import static com.tapdata.tm.utils.MongoUtils.toObjectId;

@WebSocketMessageHandler(type = MessageType.TEST_CONNECTION)
@Slf4j
public class TestConnectionHandler implements WebSocketHandler {

	private static final String MONGODB_URI_PREFIX = "mongodb://";

	private final MessageQueueService messageQueueService;

	private final DataSourceService dataSourceService;

	private final DataSourceDefinitionService dataSourceDefinitionService;

	private final UserService userService;

	private final WorkerService workerService;

	private final AgentGroupService agentGroupService;

	@Autowired(required = false)
	private WebSocketAudit webSocketAudit;

	public TestConnectionHandler(AgentGroupService agentGroupService, MessageQueueService messageQueueService, DataSourceService dataSourceService, UserService userService
			, WorkerService workerService, DataSourceDefinitionService dataSourceDefinitionService) {
		this.messageQueueService = messageQueueService;
		this.dataSourceService = dataSourceService;
		this.userService = userService;
		this.workerService = workerService;
		this.dataSourceDefinitionService = dataSourceDefinitionService;
		this.agentGroupService = agentGroupService;
	}
	@Override
	public void handleMessage(WebSocketContext context) throws Exception{
		MessageInfo messageInfo = context.getMessageInfo();
		messageInfo.getData().put("type", messageInfo.getType());
		messageInfo.setType("pipe");
		String userId = context.getUserId();
		if (StringUtils.isBlank(userId)){
			WebSocketManager.sendMessage(context.getSender(), WebSocketResult.fail("UserId is blank"));
			return;
		}
		Map<String, Object> data = messageInfo.getData();

		Map platformInfos = MapUtils.getAsMap(data, "platformInfo");
		List<String> tags = new ArrayList<>();
		if (MapUtils.isNotEmpty(platformInfos)){
			List<String> list = Arrays.asList("region", "zone", "agentType");
			for (Object o : platformInfos.keySet()) {
				if (list.contains(o.toString()) && platformInfos.get(o) != null){
					tags.add(platformInfos.get(o).toString());
				}
				if (platformInfos.get(o) instanceof Boolean && (Boolean)platformInfos.get(o)){
					tags.add("internet");
				}
			}
			data.put("agentTags", tags);
		}

		Object config = data.get("config");
		UserDetail userDetail = userService.loadUserById(toObjectId(userId));
		if (userDetail == null){
			WebSocketManager.sendMessage(context.getSender(), "UserDetail is null");
			return;
		}
		if (webSocketAudit != null) {
			webSocketAudit.testRequested(AuditAction.DATASOURCE_TEST, userDetail, data);
		}
		String id = data.get("id") instanceof String value ? value : null;
		ObjectId connectionId = toObjectId(id);
		if (connectionId == null) {
			boolean needsStoredCredentials = hasMaskedSslValue(data) || isMaskedMongoUri(data.get("database_uri"))
					|| (config instanceof Map<?, ?> fields && isMaskedMongoUri(fields.get("uri")));
			if (StringUtils.isNotBlank(id) && needsStoredCredentials) {
				sendMessage(context.getSender(), context, testConnectErrorData(id, "Invalid connection ID"));
				return;
			}
			data.remove("id");
		}
		if (config != null) {
			String database_type = (String)data.get("database_type");
			if (StringUtils.isBlank(database_type)) {
				String pdkHash = (String) data.get("pdkHash");
				if(StringUtils.isNotBlank(pdkHash)) {
					DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.findByPdkHash(pdkHash, Integer.MAX_VALUE, userDetail, "type");
					database_type = definitionDto.getType();
				}
			}
			JSONObject config1 = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(config), JSONObject.class);
			assert config1 != null;
			String uri = config1.getString("uri");
			boolean mongoType = "gridfs".equalsIgnoreCase(database_type)
					|| (StringUtils.isNotBlank(database_type) && database_type.toLowerCase(Locale.ROOT).contains("mongo"));
			if (mongoType && StringUtils.isNotBlank(uri)) {
				if (isMaskedMongoUri(uri)) {
					DataSourceConnectionDto saved = connectionId == null ? null
							: findViewableConnection(connectionId, null, userDetail);
					if (saved == null) {
						sendMessage(context.getSender(), context, testConnectErrorData(id, "Connection info not found"));
						return;
					}
					Object stored = saved.getConfig() == null ? null : saved.getConfig().get("uri");
					try {
						config1.put("uri", restoreMaskedMongoUri(uri, data.get("database_uri"), stored, saved.getDatabase_uri()));
					} catch (BizException error) {
						sendMessage(context.getSender(), context, testConnectErrorData(id, error.getMessage()));
						return;
					}
					data.put("config", config1);
				}
			} else {
				if (connectionId != null) {
					DataSourceConnectionDto dataSourceConnectionDto = findViewableConnection(connectionId, null, userDetail);
					if (dataSourceConnectionDto == null) {
						sendConnectionUnavailable(context, connectionId);
						return;
					}
					dataSourceService.generatePasswordTag(dataSourceConnectionDto, userDetail);
					Map<String, Object> dataSourceConfig = dataSourceConnectionDto.getConfig();
					if (dataSourceConfig != null && CollectionUtils.isNotEmpty(dataSourceConnectionDto.getPasswordTag())) {
						boolean editTest = Boolean.TRUE.equals(data.get("editTest"));
						dataSourceConnectionDto.getPasswordTag().forEach(tag -> {
							Object submitted = config1.get(tag);
							if ((submitted == null || (editTest && "".equals(submitted))) && dataSourceConfig.containsKey(tag)) {
								config1.put(tag, dataSourceConfig.get(tag));
							}
						});
					}
					data.put("config", config1);
				}
			}
		}

		AtomicReference<String> receiver = new AtomicReference<>("");
		try {
			boolean accessNodeTypeEmpty = (Boolean) data.getOrDefault("accessNodeTypeEmpty", false);
			Object accessNodeType = data.get("accessNodeType");
			FunctionUtils.isTureOrFalse(accessNodeTypeEmpty ||
							AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name().equals(accessNodeType))
					.trueOrFalseHandle(() -> {
						SchedulableDto schedulableDto = new SchedulableDto();
						schedulableDto.setAgentTags(tags);
						schedulableDto.setUserId(userDetail.getUserId());
						CalculationEngineVo calculationEngineVo = workerService.scheduleTaskToEngine(schedulableDto, userDetail, "testConnection", "testConnection");
						receiver.set(calculationEngineVo.getProcessId());
					}, () -> {
						Object accessNodeProcessId = data.get("accessNodeProcessId");
						FunctionUtils.isTureOrFalse(Objects.nonNull(accessNodeProcessId)).trueOrFalseHandle(() -> {
							String processId = accessNodeProcessId.toString();


							List<Worker> availableAgents = workerService.findAvailableAgentByAccessNode(userDetail, agentGroupService.getProcessNodeListByGroupId(Lists.newArrayList(processId), String.valueOf(accessNodeType), userDetail));
							availableAgents = checkPriorityEngine(availableAgents,(String) data.get("priorityProcessId"));
							if (CollectionUtils.isEmpty(availableAgents)) {
								data.put("status", "error");
								data.put("msg", "Worker " + processId + " not available, receiver is blank");
								return;
							}
							receiver.set(availableAgents.get(0).getProcessId());
						}, () -> {
							data.put("status", "error");
							data.put("msg", "Worker set error, receiver is blank");
						});
					});
		} catch (Exception e) {
			log.error("error {}", e.getMessage());
		}

		String agentId = receiver.get();
		if(StringUtils.isBlank(agentId)){
			log.warn("Receiver is blank, sessionId: {}", context.getSessionId());
			data.put("status", "error");
			data.putIfAbsent("msg", "Worker not found, receiver is blank");
		}

		if (Objects.nonNull(data.get("msg"))){
			Map<String, Object> msg = testConnectErrorData(connectionId == null ? null : connectionId.toHexString(), data.get("msg").toString());
			context.getMessageInfo().setData(msg);

			sendMessage(context.getSender(), context);
			return;
		}

		handleData(agentId, context, userDetail, connectionId);
	}
		protected void handleData(String receiver, WebSocketContext context, UserDetail userDetail, ObjectId connectionId) {
			Map<String, Object> data = context.getMessageInfo().getData();
			String database_type = MapUtils.getAsString(data, "database_type");
			String database_uri = MapUtils.getAsString(data, "database_uri");
			boolean containsDatabaseType = Arrays.asList("mongodb", "gridfs").contains(database_type);
			if (containsDatabaseType && StringUtils.isNotBlank(database_uri)) {
				sendToAgent(receiver, context, userDetail, connectionId);
				return;
			}
			Field field = new Field();
			field.put("database_password", 1);
			field.put("database_uri", 1);
			field.put("database_username", 1);
			if (connectionId != null) {
				DataSourceConnectionDto connectionDto = findViewableConnection(connectionId, field, userDetail);
				if (connectionDto != null) {
					Boolean justTest = MapUtils.getAsBoolean(data, "justTest");
					String database_username = MapUtils.getAsString(data, "database_username");
					String database_password = MapUtils.getAsString(data, "database_password");
					String plain_password = MapUtils.getAsString(data, "plain_password");
					if ((justTest != null && justTest && containsDatabaseType) || (StringUtils.isNotBlank(database_username) && StringUtils.isBlank(database_password)
							&& StringUtils.isBlank(connectionDto.getDatabase_name()) && StringUtils.isBlank(connectionDto.getDatabase_password()) && containsDatabaseType)) {

						// 兼容老数据，充填mongodb uri
						data.put("database_uri", connectionDto.getDatabase_uri());

						sendToAgent(receiver, context, userDetail, connectionId);
					} else {
						if (StringUtils.isNotBlank(database_username) && StringUtils.isBlank(plain_password)) {
							// 由于脱敏，如果是编辑，前端不会传回来密码，使用从中间库查出来的密码
							data.put("database_password", connectionDto.getDatabase_password());
						} else if (StringUtils.isNotBlank(database_username) && StringUtils.isNotBlank(plain_password)) {
							data.put("database_password", AES256Util.Aes256Encode(plain_password));
							data.remove("plain_password");
						}
						Boolean isUrl = MapUtils.getAsBoolean(data, "isUrl");
						if (containsDatabaseType && (isUrl == null || !isUrl)) {
							constructURI(data);
						}

						sendToAgent(receiver, context, userDetail, connectionId);
					}
				} else {
					sendConnectionUnavailable(context, connectionId);
				}

			} else {
				Boolean isUrl = MapUtils.getAsBoolean(data, "isUrl");
				if (containsDatabaseType && (isUrl == null || !isUrl)) {
					constructURI(data);
				}
				String database_username = MapUtils.getAsString(data, "database_username");
				String plain_password = MapUtils.getAsString(data, "plain_password");
				if (StringUtils.isNotBlank(database_username) && StringUtils.isNotBlank(plain_password)) {
					data.put("database_password", AES256Util.Aes256Encode(plain_password));

					data.remove("plain_password");
				}

				log.info("Handler message start, sessionId: {}, receiver: {}", context.getSessionId(), receiver);
				sendToAgent(receiver, context, userDetail, connectionId);
				log.info("Handler message end,sessionId: {}", context.getSessionId());
			}


		}

	private void constructURI(Map<String, Object> data) {
		if (MapUtils.isEmpty(data)) {
			return;
		}
		String uri = "";

		String database_type = MapUtils.getAsString(data, "database_type");
		if (DataSourceEnum.isMongoDB(database_type)) {
			uri = MONGODB_URI_PREFIX;
			String database_username = MapUtils.getAsString(data, "database_username");
			String database_password = MapUtils.getAsString(data, "database_password");
			if (StringUtils.isNotBlank(database_username) && StringUtils.isNotBlank(database_password)) {
				uri += specialCharHandle(database_username);
				String plain_password;
				try {
					plain_password = AES256Util.Aes256Decode(database_password);
				} catch (Exception e) {
					log.error("Decode failed,message: {}", e.getMessage());
					plain_password = database_password;
				}
				uri += ":" + specialCharHandle(plain_password) + "@";
			}
			uri += MapUtils.getAsString(data, "database_host") + "/";
			uri += MapUtils.getAsString(data, "database_name");
			String additionalString = MapUtils.getAsString(data, "additionalString");
			uri += StringUtils.isNotBlank(additionalString) ? ("?" + additionalString) : "";

			data.put("database_uri", uri);
		}
	}

	private String specialCharHandle(String str) {
		if (StringUtils.isNotBlank(str)){
			try {
				return URLEncoder.encode(str, "UTF-8");
			} catch (Exception e) {
				log.error("Url encode error,message: {}", e.getMessage());
			}
		}
		return str;
	}

	private void sendToAgent(String receiver, WebSocketContext context, UserDetail userDetail, ObjectId connectionId) {
		Map<String, Object> data = context.getMessageInfo().getData();
		Map<?, ?> config = data.get("config") instanceof Map<?, ?> fields ? fields : Collections.emptyMap();
		boolean maskedConfig = hasMaskedSslValue(config);
		boolean restoreConfigUri = isMaskedMongoUri(config.get("uri"));
		String databaseUri = data.get("database_uri") instanceof String uri ? uri : null;
		boolean restoreUri = isMaskedMongoUri(databaseUri);
		boolean restoreKey = SSL_KEY_MASK.equals(data.get(SSL_KEY_CONFIG_PATH));
		boolean restorePassphrase = SSL_KEY_MASK.equals(data.get(SSL_PASSPHRASE_CONFIG_PATH));
		if (!maskedConfig && !restoreKey && !restorePassphrase && !restoreUri && !restoreConfigUri) {
			sendMessage(receiver, context);
			return;
		}

		Field field = new Field();
		field.put("config", 1);
		field.put("encryptConfig", 1);
		field.put("database_uri", 1);
		field.put(SSL_KEY_CONFIG_PATH, 1);
		field.put(SSL_PASSPHRASE_CONFIG_PATH, 1);
		String id = connectionId == null ? null : connectionId.toHexString();
		DataSourceConnectionDto saved = connectionId == null ? null : findViewableConnection(connectionId, field, userDetail);
		if (saved == null) {
			sendMessage(context.getSender(), context,
					testConnectErrorData(id, restoreUri ? "Connection info not found" : "Stored SSL credential is unavailable"));
			return;
		}

		Map<String, Object> storedConfig = saved.getConfig() == null
				? new LinkedHashMap<>() : new LinkedHashMap<>(saved.getConfig());
		storedConfig.putIfAbsent(SSL_KEY_CONFIG_PATH, saved.getSslKey());
		storedConfig.putIfAbsent(SSL_PASSPHRASE_CONFIG_PATH, saved.getSslPass());
		Object key = resolveSslMirrorForTest(config.get(SSL_KEY_CONFIG_PATH),
				saved.getSslKey() == null ? storedConfig.get(SSL_KEY_CONFIG_PATH) : saved.getSslKey());
		Object passphrase = resolveSslMirrorForTest(config.get(SSL_PASSPHRASE_CONFIG_PATH),
				saved.getSslPass() == null ? storedConfig.get(SSL_PASSPHRASE_CONFIG_PATH) : saved.getSslPass());
		Map<String, Object> agentConfig = maskedConfig ? restoreSslSecrets(config, storedConfig) : null;
		if (hasMaskedSslValue(agentConfig)
				|| (restoreKey && key == null)
				|| (restorePassphrase && passphrase == null)) {
			sendMessage(context.getSender(), context,
					testConnectErrorData(id, "Stored SSL credential is unavailable"));
			return;
		}

		// Only the agent payload needs the stored credentials.
		Map<String, Object> agentData = new LinkedHashMap<>(data);
		if (maskedConfig) {
			agentData.put("config", agentConfig);
		}
		try {
			if (restoreConfigUri) {
				Map<Object, Object> resolved = new LinkedHashMap<>(maskedConfig ? agentConfig : config);
				resolved.put("uri", restoreMaskedMongoUri((String) config.get("uri"), databaseUri,
						storedConfig.get("uri"), saved.getDatabase_uri()));
				agentData.put("config", resolved);
			}
			if (restoreUri) {
				agentData.put("database_uri", restoreMaskedMongoUri(databaseUri, config.get("uri"),
						saved.getDatabase_uri(), storedConfig.get("uri")));
			}
		} catch (BizException error) {
			sendMessage(context.getSender(), context, testConnectErrorData(id, error.getMessage()));
			return;
		}
		if (restoreKey) {
			agentData.put(SSL_KEY_CONFIG_PATH, key);
		}
		if (restorePassphrase) {
			agentData.put(SSL_PASSPHRASE_CONFIG_PATH, passphrase);
		}
		sendMessage(receiver, context, agentData);
	}

	private DataSourceConnectionDto findViewableConnection(ObjectId id, Field fields, UserDetail user) {
		return DataPermissionHelper.check(user, DataPermissionMenuEnums.Connections, DataPermissionActionEnums.View,
				DataPermissionMenuEnums.Connections.getDataType(), id.toHexString(),
				() -> fields == null ? dataSourceService.findById(id, user) : dataSourceService.findById(id, fields, user),
				() -> null);
	}

	private void sendConnectionUnavailable(WebSocketContext context, ObjectId id) {
		sendMessage(context.getSender(), context, testConnectErrorData(id.toHexString(), "Connection info not found"));
	}

	private static Object resolveSslMirrorForTest(Object submitted, Object stored) {
		return submitted != null && !SSL_KEY_MASK.equals(submitted) ? submitted : stored;
	}

	private void sendMessage(String receiver, WebSocketContext context) {
		sendMessage(receiver, context, context.getMessageInfo().getData());
	}

	private void sendMessage(String receiver, WebSocketContext context, Map<String, Object> data) {
		MessageQueueDto messageQueueDto = new MessageQueueDto();
		messageQueueDto.setSender(context.getSender());
		messageQueueDto.setReceiver(receiver);
		messageQueueDto.setData(data);
		messageQueueDto.setType(context.getMessageInfo().getType());
		messageQueueService.sendMessage(messageQueueDto);
	}

	private Map<String, Object> testConnectErrorData(String id, String failMessage) {
		Map<String, Object> validateDetails = Map.of(
				"status", "failed", "show_msg", "Connection error", "fail_message", failMessage);
		Map<String, Object> responseBody = Map.of("validate_details", Collections.singletonList(validateDetails));
		Map<String, Object> result = new LinkedHashMap<>();
		if (id != null) {
			result.put("id", id);
		}
		result.put("response_body", responseBody);
		result.put("status", "invalid");
		return Map.of("type", "testConnectionResult", "result", result, "status", "SUCCESS");
	}

	protected List<Worker> checkPriorityEngine(List<Worker> availableAgents,String priorityProcessId){
		List<String> processIds = availableAgents.stream().map(Worker::getProcessId).collect(Collectors.toList());
		if(org.apache.commons.lang3.StringUtils.isNotEmpty(priorityProcessId) && processIds.contains(priorityProcessId)){
			return availableAgents.stream().filter(worker -> worker.getProcessId().equals(priorityProcessId)).collect(Collectors.toList());
		}
		return availableAgents;
	}
}
