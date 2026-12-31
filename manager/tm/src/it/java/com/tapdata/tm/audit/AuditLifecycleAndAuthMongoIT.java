package com.tapdata.tm.audit;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.accessToken.entity.AccessTokenEntity;
import com.tapdata.tm.accessToken.repository.AccessTokenRepository;
import com.tapdata.tm.accessToken.service.AccessTokenServiceImpl;
import com.tapdata.tm.audit.query.AuditOperationVo;
import com.tapdata.tm.audit.query.AuditQuery;
import com.tapdata.tm.audit.query.AuditQueryService;
import com.tapdata.tm.audit.service.AuditEventServiceImpl;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.user.controller.UserController;
import com.tapdata.tm.user.service.UserServiceImpl;
import com.tapdata.tm.userLog.entity.UserLogs;
import com.tapdata.tm.userLog.repository.UserLogRepository;
import com.tapdata.tm.userLog.service.UserLogServiceImpl;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.aop.aspectj.annotation.AnnotationAwareAspectJAutoProxyCreator;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-16-1-13、TM-16-1-14 与 TM-16-1-15：
 * 在真实 MongoDB 上验证 ServiceLifecycleAudit（AuditServiceStates 原子 findAndModify 与 detectLost）、
 * 真实登出 TAP-13378 与登录失败上下文归因、以及 AuditObjectResolver 跨集合对象名称解析与缺失兜底。
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class AuditLifecycleAndAuthMongoIT {

	@AfterEach
	void tearDown() {
		AuditWebContext.end();
	}

	@Test
	@DisplayName("TM-16-1-13: ServiceLifecycleAudit 在真实 AuditServiceStates 上的原子状态跃迁幂等与 detectLost 失联检测")
	void should_transition_service_states_atomically_and_detect_lost_workers_on_real_mongo() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_lifecycle_states");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl auditService = new AuditEventServiceImpl(mongo);
				ServiceLifecycleAudit tmNode1 = new ServiceLifecycleAudit(auditService, mongo);
				ServiceLifecycleAudit tmNode2 = new ServiceLifecycleAudit(auditService, mongo);

				// 1) 首次心跳记录 SERVICE_START；同实例及另一 TM 实例重复心跳幂等，不重复写事件
				tmNode1.onHeartbeat("connector", "eng-01", "engine-host-1", "10.30.0.1");
				tmNode1.onHeartbeat("connector", "eng-01", "engine-host-1", "10.30.0.1");
				tmNode2.onHeartbeat("connector", "eng-01", "engine-host-1", "10.30.0.1");

				// 启动另一台健康 Engine 与一台 API Server
				tmNode1.onHeartbeat("connector", "eng-healthy", "engine-host-2", "10.30.0.2");
				tmNode1.onHeartbeat("api-server", "api-01", "api-host-1", "10.30.0.3");

				long now = System.currentTimeMillis();
				mongo.getCollection("Workers").insertMany(List.of(
						new Document("_id", new ObjectId()).append("process_id", "eng-01").append("worker_type", "connector")
								.append("ping_time", now - 120_000L).append("isDeleted", false),
						new Document("_id", new ObjectId()).append("process_id", "eng-healthy").append("worker_type", "connector")
								.append("ping_time", now).append("isDeleted", false),
						new Document("_id", new ObjectId()).append("process_id", "api-01").append("worker_type", "api-server")
								.append("ping_time", now).append("isDeleted", false)));

				// 2) detectLost 仅把超时 eng-01 跃迁为 lost 并记录 SERVICE_DISCONNECT；健康节点保持 up
				tmNode2.detectLost();
				tmNode2.detectLost(); // 幂等

				Document lostState = mongo.getCollection(ServiceLifecycleAudit.COLLECTION)
						.find(new Document("_id", "connector:eng-01")).first();
				assertThat(lostState).isNotNull();
				assertThat(lostState.getString("state")).isEqualTo("lost");

				Document healthyState = mongo.getCollection(ServiceLifecycleAudit.COLLECTION)
						.find(new Document("_id", "connector:eng-healthy")).first();
				assertThat(healthyState).isNotNull();
				assertThat(healthyState.getString("state")).isEqualTo("up");

				// 3) 即使 tmNode1 本地缓存曾记 knownUp=true，失联后恢复心跳仍须走数据库跃迁并记 SERVICE_RECONNECT
				tmNode1.onHeartbeat("connector", "eng-01", "engine-host-1", "10.30.0.1");
				Document reconnectedState = mongo.getCollection(ServiceLifecycleAudit.COLLECTION)
						.find(new Document("_id", "connector:eng-01")).first();
				assertThat(reconnectedState).isNotNull();
				assertThat(reconnectedState.getString("state")).isEqualTo("up");

				// 4) 主动停止幂等记录 SERVICE_STOP
				tmNode1.onStopped("api-server", "api-01", "api-host-1", "10.30.0.3");
				tmNode2.onStopped("api-server", "api-01", "api-host-1", "10.30.0.3");
				Document stoppedState = mongo.getCollection(ServiceLifecycleAudit.COLLECTION)
						.find(new Document("_id", "api-server:api-01")).first();
				assertThat(stoppedState).isNotNull();
				assertThat(stoppedState.getString("state")).isEqualTo("down");

				List<UserLogs> starts = mongo.find(Query.query(Criteria.where("action").is(AuditAction.SERVICE_START.getKey())), UserLogs.class);
				List<UserLogs> disconnects = mongo.find(Query.query(Criteria.where("action").is(AuditAction.SERVICE_DISCONNECT.getKey())), UserLogs.class);
				List<UserLogs> reconnects = mongo.find(Query.query(Criteria.where("action").is(AuditAction.SERVICE_RECONNECT.getKey())), UserLogs.class);
				List<UserLogs> stops = mongo.find(Query.query(Criteria.where("action").is(AuditAction.SERVICE_STOP.getKey())), UserLogs.class);

				assertThat(starts).hasSize(3);
				assertThat(disconnects).singleElement().satisfies(e -> {
					assertThat(e.getObjectId()).isEqualTo("eng-01");
					assertThat(e.getOutcome()).isEqualTo("FAILED");
					assertThat(e.getReason()).isEqualTo("audit_reason_heartbeat_timeout");
					assertThat(e.getUserId()).isEqualTo(AuditValues.SYSTEM);
				});
				assertThat(reconnects).singleElement().satisfies(e -> {
					assertThat(e.getObjectId()).isEqualTo("eng-01");
					assertThat(e.getOutcome()).isEqualTo("SUCCESS");
				});
				assertThat(stops).singleElement().satisfies(e -> {
					assertThat(e.getObjectId()).isEqualTo("api-01");
					assertThat(e.getOutcome()).isEqualTo("SUCCESS");
				});
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-14: TAP-13378 真实登出 AUTH 审计与登录失败上下文（来源 IP、User-Agent、操作人归属）真库落盘")
	void should_persist_real_logout_and_login_failure_audit_with_context_attribution() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_auth_logout");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl auditService = new AuditEventServiceImpl(mongo);
				AuditObjectResolver resolver = new AuditObjectResolver(mongo);
				AuditOperationRegistry registry = new AuditOperationRegistry(mongo);
				UserLogRepository userLogRepository = mock(UserLogRepository.class);
				UserLogServiceImpl userLogService = new UserLogServiceImpl(userLogRepository);
				ReflectionTestUtils.setField(userLogService, "userLogRepository", userLogRepository);
				ReflectionTestUtils.setField(userLogService, "auditEventService", auditService);

				AccessTokenRepository tokenRepository = mock(AccessTokenRepository.class);
				when(tokenRepository.getMongoOperations()).thenReturn(mongo);
				AccessTokenServiceImpl accessTokenService = new AccessTokenServiceImpl();
				ReflectionTestUtils.setField(accessTokenService, "accessTokenRepository", tokenRepository);
				ReflectionTestUtils.setField(accessTokenService, "userLogService", userLogService);
				ReflectionTestUtils.setField(accessTokenService, "userService", mock(UserServiceImpl.class));

				String userId = new ObjectId().toHexString();
				UserDetail user = AuditItFixture.user(userId, "logout-user@corp.com", AuthType.USERNAME_LOGIN.getValue());
				String tokenId = "it-token-0000000000000000";
				mongo.getCollection(mongo.getCollectionName(AccessTokenEntity.class))
						.insertOne(new Document("_id", tokenId).append("userId", new ObjectId(userId)));

				// 1) 真实登出经 AuditAspect + AccessTokenServiceImpl 真库删 token 并落库 AUTH/auth.logout
				try (GenericApplicationContext ctx = logoutAspectContext(auditService, resolver, registry, accessTokenService)) {
					UserController controller = ctx.getBean(LogoutUserController.class);
					MockHttpServletRequest logoutReq = AuditWebContext.begin("10.0.0.1", "10.0.0.1", "198.51.100.77", user);
					logoutReq.setRequestURI("/api/users/logout");

					ResponseMessage<Long> firstResp = controller.logout(logoutReq);
					assertThat(firstResp.getCode()).isEqualTo(ResponseMessage.OK);
					assertThat(firstResp.getData()).isEqualTo(1L);
					AuditWebContext.end();

					// 重复登出同一已删 token：deletedCount=0，不得写第二条虚假 SUCCESS 登出事件
					MockHttpServletRequest duplicateReq = AuditWebContext.begin("10.0.0.1", "10.0.0.1", "198.51.100.77", user);
					duplicateReq.setRequestURI("/api/users/logout");
					ResponseMessage<Long> secondResp = controller.logout(duplicateReq);
					assertThat(secondResp.getData()).isEqualTo(0L);
					AuditWebContext.end();
				}

				// 2) 登录失败上下文归因（可信代理 IP、User-Agent、脱敏尝试账号、UNAUTHENTICATED）
				LoginAuditRecorder loginRecorder = new LoginAuditRecorder(auditService, null);
				MockHttpServletRequest loginReq = AuditWebContext.begin("10.0.0.1", "10.0.0.1", "198.51.100.88", null);
				loginReq.addHeader("User-Agent", "TapData-Auth-Client/2.0");
				AuditRequestContext.set(new AuditContextFilter("10.0.0.1").build(loginReq));
				loginRecorder.failed("victim@corp.com", LoginAuditRecorder.METHOD_LOCAL, "Incorrect.Password", AuditSource.UI);
				AuditWebContext.end();

				// 经真实 AuditQueryService 按 eventType=AUTH 查询验证两类认证事件
				AuditQueryService queryService = new AuditQueryService(mongo, userLogService);
				AuditQuery authQuery = new AuditQuery();
				authQuery.setEventType(AuditEventType.AUTH.name());
				Page<AuditOperationVo> authPage = queryService.list(authQuery, null);
				assertThat(authPage.getTotal()).isEqualTo(2L);

				UserLogs logoutLog = mongo.findOne(Query.query(Criteria.where("action").is(AuditAction.LOGOUT.getKey())), UserLogs.class);
				assertThat(logoutLog).isNotNull();
				assertThat(logoutLog.getEventType()).isEqualTo("AUTH");
				assertThat(logoutLog.getOutcome()).isEqualTo("SUCCESS");
				assertThat(logoutLog.getUserId()).isEqualTo(userId);
				assertThat(logoutLog.getUsername()).isEqualTo("logout-user@corp.com");
				assertThat(logoutLog.getSourceIp()).isEqualTo("198.51.100.77");
				assertThat(logoutLog.getUserAgent()).contains("Mozilla/5.0");
				assertThat(logoutLog.getObjectType()).isEqualTo("session");
				assertThat(logoutLog.getObjectId()).isEqualTo(userId);

				UserLogs loginFailLog = mongo.findOne(Query.query(Criteria.where("action").is(AuditAction.LOGIN.getKey())), UserLogs.class);
				assertThat(loginFailLog).isNotNull();
				assertThat(loginFailLog.getOutcome()).isEqualTo("FAILED");
				assertThat(loginFailLog.getUserId()).isEqualTo(AuditValues.UNAUTHENTICATED);
				assertThat(loginFailLog.getSourceIp()).isEqualTo("198.51.100.88");
				assertThat(loginFailLog.getUserAgent()).contains("Mozilla/5.0");
				assertThat(loginFailLog.getAttemptedAccount()).isEqualTo("v****m@corp.com").doesNotContain("victim");
				assertThat(loginFailLog.getReason()).isEqualTo("Incorrect.Password");
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-15: AuditObjectResolver 真 MongoDB 跨集合对象名称解析与缺失/删除兜底")
	void should_resolve_object_names_across_real_mongo_collections_and_handle_missing_safely() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_object_resolver");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditObjectResolver resolver = new AuditObjectResolver(mongo);

				ObjectId taskId = new ObjectId();
				ObjectId connId = new ObjectId();
				ObjectId roleId = new ObjectId();
				ObjectId userId = new ObjectId();
				ObjectId appId = new ObjectId();
				ObjectId clusterId = new ObjectId();

				mongo.getCollection("Task").insertOne(new Document("_id", taskId).append("name", "sync-orders"));
				mongo.getCollection("Connections").insertOne(new Document("_id", connId).append("name", "mysql-primary"));
				mongo.getCollection("Role").insertOne(new Document("_id", roleId).append("name", "AuditAdmin"));
				mongo.getCollection("User").insertOne(new Document("_id", userId).append("email", "ops@corp.com"));
				mongo.getCollection("Application").insertOne(new Document("_id", appId).append("clientName", "analytics-sdk"));
				mongo.getCollection("ClusterState").insertOne(
						new Document("_id", clusterId).append("systemInfo", new Document("hostname", "engine-node-01")));
				mongo.getCollection("DatabaseTypes").insertMany(List.of(
						new Document("_id", new ObjectId()).append("pdkId", "mysql-pdk").append("name", "MySQL").append("is_deleted", false),
						new Document("_id", new ObjectId()).append("pdkId", "deleted-pdk").append("name", "OldDB").append("is_deleted", true)));

				assertThat(resolver.resolveName("task", taskId.toHexString())).isEqualTo("sync-orders");
				assertThat(resolver.resolveName("datasource", connId.toHexString())).isEqualTo("mysql-primary");
				assertThat(resolver.resolveName("role", roleId.toHexString())).isEqualTo("AuditAdmin");
				assertThat(resolver.resolveName("user", userId.toHexString())).isEqualTo("ops@corp.com");
				assertThat(resolver.resolveName("api_client", appId.toHexString())).isEqualTo("analytics-sdk");
				assertThat(resolver.resolveName("service", clusterId.toHexString())).isEqualTo("engine-node-01");
				assertThat(resolver.resolveConnectorName("mysql-pdk")).isEqualTo("MySQL");
				assertThat(resolver.resolveConnectorName("deleted-pdk")).isNull();

				// 删除记录后按 ID 解析返回 null 兜底，不抛空指针
				mongo.getCollection("Task").deleteOne(new Document("_id", taskId));
				assertThat(resolver.resolveName("task", taskId.toHexString())).isNull();
				assertThat(resolver.resolveName("task", "not-an-object-id")).isNull();
				assertThat(resolver.resolveName("unknown_type", connId.toHexString())).isNull();
				assertThat(resolver.resolveName("task", null)).isNull();
				assertThat(resolver.resolveConnectorName(null)).isNull();
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	private static GenericApplicationContext logoutAspectContext(
			AuditEventServiceImpl auditService,
			AuditObjectResolver resolver,
			AuditOperationRegistry registry,
			AccessTokenServiceImpl accessTokenService) {
		GenericApplicationContext context = new GenericApplicationContext();
		context.registerBean(AnnotationAwareAspectJAutoProxyCreator.class);
		context.registerBean(AuditAspect.class, () -> new AuditAspect(auditService, resolver, registry));
		context.registerBean(LogoutUserController.class, () -> {
			LogoutUserController controller = new LogoutUserController();
			ReflectionTestUtils.setField(controller, "accessTokenService", accessTokenService);
			return controller;
		});
		context.refresh();
		return context;
	}

	static class LogoutUserController extends UserController {
		@Override
		public UserDetail getLoginUser() {
			return AuditAspect.loginUser();
		}
	}
}
