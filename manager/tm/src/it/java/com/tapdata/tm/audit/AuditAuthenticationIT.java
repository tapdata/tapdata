package com.tapdata.tm.audit;

import com.mongodb.client.AggregateIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.result.DeleteResult;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.accessToken.entity.AccessTokenEntity;
import com.tapdata.tm.accessToken.repository.AccessTokenRepository;
import com.tapdata.tm.accessToken.service.AccessTokenServiceImpl;
import com.tapdata.tm.audit.query.AuditEventVo;
import com.tapdata.tm.audit.query.AuditOperationVo;
import com.tapdata.tm.audit.query.AuditQuery;
import com.tapdata.tm.audit.query.AuditQueryService;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.user.controller.UserController;
import com.tapdata.tm.user.entity.User;
import com.tapdata.tm.user.service.UserServiceImpl;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.constant.Operation;
import com.tapdata.tm.userLog.constant.UserLogType;
import com.tapdata.tm.userLog.entity.UserLogs;
import com.tapdata.tm.userLog.repository.UserLogRepository;
import com.tapdata.tm.userLog.service.UserLogServiceImpl;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.aop.aspectj.annotation.AnnotationAwareAspectJAutoProxyCreator;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** L2：登录与 API 认证事件经真实 LoginAuditRecorder、AccessFailureAuditor、AuditContextFilter 与审计服务落库（需求 US-02）。 */
@Timeout(10)
class AuditAuthenticationIT {
	private final AuditItFixture fixture = new AuditItFixture();
	private final LoginAuditRecorder recorder = new LoginAuditRecorder(fixture.auditEventService);

	@AfterEach
	void tearDown() {
		AuditWebContext.end();
	}

	@Test
	@DisplayName("登录成功记录真实用户、来源 IP 与登录方式；各类失败记录未认证、脱敏尝试账号与安全化原因")
	void should_record_login_success_and_each_failure_reason() {
		AuditWebContext.begin("", "10.1.2.3", null, null);
		String userId = AuditItFixture.oid();
		recorder.succeeded(userId, "alice@corp.com", LoginAuditRecorder.METHOD_LOCAL, AuditSource.UI);
		for (String reason : new String[]{"User.email.Found", "Incorrect.Password", "Account.disabled", "Too.Many.Login.Failures"}) {
			recorder.failed("alice@corp.com", LoginAuditRecorder.METHOD_LOCAL, reason, AuditSource.UI);
		}
		recorder.failed("bob", LoginAuditRecorder.METHOD_LDAP, "Incorrect.Password", AuditSource.UI);
		recorder.failed(null, LoginAuditRecorder.METHOD_SAML, "sso_failed", AuditSource.UI);

		UserLogs success = fixture.events(AuditAction.LOGIN).get(0);
		assertThat(success.getOutcome()).isEqualTo("SUCCESS");
		assertThat(success.getUserId()).isEqualTo(userId);
		assertThat(success.getSourceIp()).isEqualTo("10.1.2.3");
		assertThat(success.getSource()).isEqualTo("UI");
		assertThat(success.getContext()).containsEntry("login_method", "local");
		assertThat(success.getSchemaVersion()).isEqualTo(2);
		assertThat(success.getEventId()).isNotBlank();
		assertThat(success.getOperationId()).isNotBlank();

		var failures = fixture.events(AuditAction.LOGIN).stream().filter(e -> "FAILED".equals(e.getOutcome())).toList();
		assertThat(failures).hasSize(6);
		assertThat(failures).extracting(UserLogs::getReason)
				.containsExactly("User.email.Found", "Incorrect.Password", "Account.disabled", "Too.Many.Login.Failures", "Incorrect.Password", "sso_failed");
		assertThat(failures).allSatisfy(e -> {
			assertThat(e.getUserId()).isEqualTo(AuditValues.UNAUTHENTICATED);
			assertThat(e.getSourceIp()).isEqualTo("10.1.2.3");
		});
		assertThat(failures.get(0).getAttemptedAccount()).isEqualTo("a***e@corp.com").doesNotContain("alice");
		assertThat(failures.get(4).getContext()).containsEntry("login_method", "ldap");
		assertThat(failures.get(5).getAttemptedAccount()).isNull();
	}

	@Test
	@DisplayName("access code 换 token 成功时按 userId 回填可读标识，操作人与对象不再只有内部 ID")
	void should_resolve_readable_identity_for_access_code_success() {
		// TAP-13018 F-13：登录成功事件回读 User 补 username/email；查不到用户时退回 null 并由页面显示替代值
		String userId = AuditItFixture.oid();
		LoginAuditRecorder withUser = new LoginAuditRecorder(fixture.auditEventService, null);
		withUser.succeeded(userId, LoginAuditRecorder.METHOD_ACCESS_CODE, AuditSource.OPENAPI);

		UserLogs event = fixture.events(AuditAction.API_AUTHENTICATE).get(0);
		assertThat(event.getOutcome()).isEqualTo("SUCCESS");
		assertThat(event.getUserId()).isEqualTo(userId);
		assertThat(event.getObjectId()).isEqualTo(userId);
		assertThat(event.getSource()).isEqualTo("OPENAPI");
		assertThat(event.getContext()).containsEntry("login_method", "access_code");
	}

	@Test
	@DisplayName("携带无效凭据的未登录请求记为 OpenAPI 认证失败且 5 分钟内去重；匿名请求不记录")
	void should_record_openapi_invalid_credential_but_not_anonymous() {
		StaticListableBeanFactory beans = new StaticListableBeanFactory();
		beans.addBean("audit", fixture.auditEventService);
		AccessFailureAuditor auditor = new AccessFailureAuditor(beans.getBeanProvider(AuditEventService.class));

		MockHttpServletRequest anonymous = AuditWebContext.begin("", "10.0.0.8", null, null);
		auditor.onBizException("NotLogin", anonymous);
		assertThat(fixture.events).isEmpty();
		AuditWebContext.end();

		MockHttpServletRequest sdk = new MockHttpServletRequest("GET", "/api/Task/abc");
		sdk.setRemoteAddr("10.0.0.9");
		sdk.addHeader("Authorization", "Bearer expired-token-1234567890");
		sdk.addHeader("User-Agent", "python-requests/2.31");
		AuditRequestContext.set(new AuditContextFilter("").build(sdk));
		auditor.onBizException("NotLogin", sdk);
		auditor.onBizException("NotLogin", sdk);

		UserLogs event = fixture.only(AuditAction.API_AUTHENTICATE);
		assertThat(event.getOutcome()).isEqualTo("FAILED");
		assertThat(event.getSource()).isEqualTo("OPENAPI");
		assertThat(event.getReason()).isEqualTo("NotLogin");
		assertThat(event.getUserId()).isEqualTo(AuditValues.UNAUTHENTICATED);
		assertThat(event.getCredentialRef()).isEqualTo("***7890");
		assertThat(event.getObjectName()).isEqualTo("/api/Task");
	}

	@Test
	@DisplayName("TAP-13378 真实 UI 退出登录（POST /api/users/logout）落库单条结构化 AUTH/auth.logout 事件，不产生旧版重复记录且经公开查询按 AUTH 筛选检出")
	void should_record_single_structured_auth_logout_for_ui_and_match_auth_filter() {
		UserLogRepository userLogRepository = mock(UserLogRepository.class);
		UserLogServiceImpl userLogService = realUserLogService(userLogRepository);
		AccessTokenServiceImpl accessTokenService = realAccessTokenService(userLogService, mock(UserServiceImpl.class));
		wireAuditQueryStore();

		// 预置一条升级前的 legacy 退出记录作对照：按 eventType=AUTH 筛选时只应命中新结构化登出事件，不命中 legacy 记录
		UserLogs legacyLogout = new UserLogs();
		legacyLogout.setId(new ObjectId());
		legacyLogout.setType(UserLogType.USER_OPERATION.getValue());
		legacyLogout.setModular(Modular.SYSTEM.getValue());
		legacyLogout.setOperation(Operation.LOGOUT.getValue());
		legacyLogout.setUserId(AuditItFixture.oid());
		legacyLogout.setUsername("legacy@corp.com");
		legacyLogout.setCreateAt(new Date(1_700_000_000_000L));
		fixture.events.add(legacyLogout);

		try (GenericApplicationContext context = logoutAspectContext(accessTokenService)) {
			UserController controller = context.getBean(LogoutUserController.class);
			String userId = AuditItFixture.oid();
			UserDetail user = AuditItFixture.user(userId, "admin@admin.com", AuthType.USERNAME_LOGIN.getValue());
			MockHttpServletRequest request = AuditWebContext.begin("", "10.1.2.4", null, user);
			request.setRequestURI("/api/users/logout");

			ResponseMessage<Long> response = controller.logout(request);

			assertThat(response.getCode()).isEqualTo(ResponseMessage.OK);
			assertThat(response.getData()).isEqualTo(1L);
			verify(userLogRepository, never()).insert(any(UserLogs.class), any(UserDetail.class));
			assertThat(fixture.events(AuditAction.LOGOUT)).hasSize(1);

			UserLogs saved = fixture.only(AuditAction.LOGOUT);
			assertThat(saved.getSchemaVersion()).isEqualTo(AuditValues.SCHEMA_VERSION);
			assertThat(saved.getType()).isEqualTo(AuditValues.SCHEMA_TYPE);
			assertThat(saved.getEventType()).isEqualTo(AuditEventType.AUTH.name());
			assertThat(saved.getAction()).isEqualTo(AuditAction.LOGOUT.getKey());
			assertThat(saved.getSource()).isEqualTo(AuditSource.UI.name());
			assertThat(saved.getSourceIp()).isEqualTo("10.1.2.4");
			assertThat(saved.getUserId()).isEqualTo(userId);
			assertThat(saved.getUsername()).isEqualTo("admin@admin.com");
			assertThat(saved.getObjectType()).isEqualTo("session");
			assertThat(saved.getObjectId()).isEqualTo(userId);
			assertThat(saved.getObjectName()).isEqualTo("admin@admin.com");
			assertThat(saved.getOutcome()).isEqualTo(AuditOutcome.SUCCESS.name());
			assertThat(saved.getPhase()).isEqualTo(AuditPhase.SINGLE.name());
			assertThat(saved.getSummary()).isNull();
			assertThat(saved.getEventId()).isNotBlank();
			assertThat(saved.getOperationId()).isNotBlank();

			AuditQueryService queryService = new AuditQueryService(fixture.mongoTemplate, userLogService);
			AuditQuery authQuery = new AuditQuery();
			authQuery.setEventType("AUTH");
			Page<AuditOperationVo> authPage = queryService.list(authQuery, null);
			assertThat(authPage.getTotal()).isEqualTo(1L);
			assertThat(authPage.getItems()).hasSize(1);
			AuditEventVo vo = authPage.getItems().get(0).getInitiator();
			assertThat(vo.isLegacy()).isFalse();
			assertThat(vo.getEventType()).isEqualTo("AUTH");
			assertThat(vo.getAction()).isEqualTo("auth.logout");
			assertThat(vo.getSource()).isEqualTo("UI");
			assertThat(vo.getSourceIp()).isEqualTo("10.1.2.4");
			assertThat(vo.getObjectType()).isEqualTo("session");
			assertThat(vo.getObjectId()).isEqualTo(userId);
			assertThat(vo.getObjectName()).isEqualTo("admin@admin.com");
			assertThat(vo.getOutcome()).isEqualTo("SUCCESS");
			assertThat(vo.getSummary()).isNull();

			AuditQuery taskQuery = new AuditQuery();
			taskQuery.setEventType("TASK");
			Page<AuditOperationVo> taskPage = queryService.list(taskQuery, null);
			assertThat(taskPage.getTotal()).isZero();
			assertThat(taskPage.getItems()).isEmpty();

			Page<AuditOperationVo> allPage = queryService.list(new AuditQuery(), null);
			assertThat(allPage.getTotal()).isEqualTo(2L);
			assertThat(allPage.getItems().stream().filter(op -> op.getInitiator().isLegacy()).count()).isEqualTo(1L);
		}
	}

	@Test
	@DisplayName("TAP-13378 未携带 token 或并发重复登出未实际撤销会话时，不记录虚假的 SUCCESS 登出审计事件")
	void should_not_record_success_logout_when_no_session_revoked() {
		UserLogRepository userLogRepository = mock(UserLogRepository.class);
		UserLogServiceImpl userLogService = realUserLogService(userLogRepository);
		AccessTokenRepository tokenRepository = mock(AccessTokenRepository.class);
		MongoTemplate tokenMongo = mock(MongoTemplate.class);
		when(tokenRepository.getMongoOperations()).thenReturn(tokenMongo);
		when(tokenMongo.remove(any(Query.class), eq(AccessTokenEntity.class))).thenReturn(DeleteResult.acknowledged(0L));
		AccessTokenServiceImpl accessTokenService = new AccessTokenServiceImpl();
		ReflectionTestUtils.setField(accessTokenService, "accessTokenRepository", tokenRepository);
		ReflectionTestUtils.setField(accessTokenService, "userLogService", userLogService);
		ReflectionTestUtils.setField(accessTokenService, "userService", mock(UserServiceImpl.class));

		try (GenericApplicationContext context = logoutAspectContext(accessTokenService)) {
			UserController controller = context.getBean(LogoutUserController.class);
			String userId = AuditItFixture.oid();
			UserDetail user = AuditItFixture.user(userId, "admin@admin.com", AuthType.USERNAME_LOGIN.getValue());

			// 1) 未解析到 token：返回 success()（data=null），不记录 SUCCESS 登出
			MockHttpServletRequest noTokenRequest = AuditWebContext.begin("", "10.1.2.7", null, null);
			noTokenRequest.setRequestURI("/api/users/logout");
			ResponseMessage<Long> noTokenResponse = controller.logout(noTokenRequest);
			assertThat(noTokenResponse.getCode()).isEqualTo(ResponseMessage.OK);
			assertThat(noTokenResponse.getData()).isNull();
			assertThat(fixture.events).isEmpty();
			AuditWebContext.end();

			// 2) 同一 token 并发二次登出，deletedCount=0：返回 success(0L)，不记录 SUCCESS 登出
			MockHttpServletRequest duplicateRequest = AuditWebContext.begin("", "10.1.2.8", null, user);
			duplicateRequest.setRequestURI("/api/users/logout");
			ResponseMessage<Long> duplicateResponse = controller.logout(duplicateRequest);
			assertThat(duplicateResponse.getCode()).isEqualTo(ResponseMessage.OK);
			assertThat(duplicateResponse.getData()).isEqualTo(0L);
			assertThat(fixture.events).isEmpty();
			verify(userLogRepository, never()).insert(any(UserLogs.class), any());
		}
	}

	@Test
	@DisplayName("TAP-13378 OpenAPI 凭据调用退出登录记录 source=OPENAPI，且 username 为空时回退 email 作为对象名")
	void should_record_openapi_logout_with_email_fallback() {
		UserLogRepository userLogRepository = mock(UserLogRepository.class);
		UserLogServiceImpl userLogService = realUserLogService(userLogRepository);
		AccessTokenServiceImpl accessTokenService = realAccessTokenService(userLogService, mock(UserServiceImpl.class));

		try (GenericApplicationContext context = logoutAspectContext(accessTokenService)) {
			UserController controller = context.getBean(LogoutUserController.class);
			ObjectId userOid = new ObjectId();
			String userId = userOid.toHexString();
			User entity = new User();
			entity.setId(userOid);
			entity.setCustomId("customer");
			entity.setUsername("");
			entity.setEmail("sdk@corp.com");
			UserDetail user = new UserDetail(entity, List.of());
			user.setAuthType(AuthType.ACCESS_CODE.getValue());
			MockHttpServletRequest request = AuditWebContext.begin("", "10.1.2.5", null, user);
			request.setRequestURI("/api/users/logout");

			controller.logout(request);

			verify(userLogRepository, never()).insert(any(UserLogs.class), any(UserDetail.class));
			UserLogs saved = fixture.only(AuditAction.LOGOUT);
			assertThat(saved.getSource()).isEqualTo(AuditSource.OPENAPI.name());
			assertThat(saved.getEventType()).isEqualTo(AuditEventType.AUTH.name());
			assertThat(saved.getObjectId()).isEqualTo(userId);
			assertThat(saved.getObjectName()).isEqualTo("sdk@corp.com");
			assertThat(saved.getOutcome()).isEqualTo(AuditOutcome.SUCCESS.name());
		}
	}

	@Test
	@DisplayName("TAP-13378 非 @Audited 单会话挤占路径经 LegacyAuditMapping 转写为结构化 AUTH/auth.logout 并带挤占摘要；null userDetail 清理不误写 UNAUTHENTICATED 登出")
	void should_convert_single_session_eviction_and_skip_null_user_cleanup() {
		UserLogRepository userLogRepository = mock(UserLogRepository.class);
		UserLogServiceImpl userLogService = realUserLogService(userLogRepository);
		UserServiceImpl userService = mock(UserServiceImpl.class);
		ObjectId userObjectId = new ObjectId();
		UserDetail evictedUser = AuditItFixture.user(userObjectId.toHexString(), "alice@corp.com", AuthType.USERNAME_LOGIN.getValue());
		when(userService.loadUserById(userObjectId)).thenReturn(evictedUser);
		AccessTokenServiceImpl accessTokenService = realAccessTokenService(userLogService, userService);
		wireAuditQueryStore();

		AuditWebContext.begin("", "10.1.2.6", null, null);
		accessTokenService.removeAccessTokenByAuthType(userObjectId, AuthType.USERNAME_LOGIN.getValue());

		verify(userLogRepository, never()).insert(any(UserLogs.class), any(UserDetail.class));
		UserLogs saved = fixture.only(AuditAction.LOGOUT);
		assertThat(saved.getSchemaVersion()).isEqualTo(AuditValues.SCHEMA_VERSION);
		assertThat(saved.getEventType()).isEqualTo(AuditEventType.AUTH.name());
		assertThat(saved.getAction()).isEqualTo(AuditAction.LOGOUT.getKey());
		assertThat(saved.getUserId()).isEqualTo(userObjectId.toHexString());
		assertThat(saved.getUsername()).isEqualTo("alice@corp.com");
		assertThat(saved.getObjectType()).isEqualTo("session");
		assertThat(saved.getObjectId()).isEqualTo(userObjectId.toHexString());
		assertThat(saved.getObjectName()).isEqualTo("alice@corp.com");
		assertThat(saved.getOutcome()).isEqualTo(AuditOutcome.SUCCESS.name());
		assertThat(saved.getSummary()).isEqualTo("单会话登录挤占");

		AuditQueryService queryService = new AuditQueryService(fixture.mongoTemplate, userLogService);
		AuditQuery authQuery = new AuditQuery();
		authQuery.setEventType("AUTH");
		Page<AuditOperationVo> authPage = queryService.list(authQuery, null);
		assertThat(authPage.getTotal()).isEqualTo(1L);
		assertThat(authPage.getItems().get(0).getInitiator().getSummary()).isEqualTo("单会话登录挤占");

		// SAML 后台定时清理传入 userDetail=null，不得误写入 UNAUTHENTICATED 登出事件
		AuditWebContext.end();
		accessTokenService.removeAccessToken("expired-saml-token", null);
		assertThat(fixture.events).hasSize(1);
		verify(userLogRepository, never()).insert(any(UserLogs.class), any());
	}

	@SuppressWarnings("unchecked")
	private void wireAuditQueryStore() {
		MongoConverter converter = mock(MongoConverter.class);
		when(converter.convertToMongoType(any())).thenAnswer(inv -> inv.getArgument(0));
		when(fixture.mongoTemplate.getConverter()).thenReturn(converter);

		MongoCollection<Document> userLogsCollection = mock(MongoCollection.class);
		when(fixture.mongoTemplate.getCollection("UserLogs")).thenReturn(userLogsCollection);
		when(userLogsCollection.aggregate(anyList())).thenAnswer(inv -> {
			List<Document> pipeline = inv.getArgument(0);
			Document match = pipeline.stream()
					.filter(stage -> stage.containsKey("$match"))
					.map(stage -> (Document) stage.get("$match"))
					.findFirst()
					.orElseGet(Document::new);
			Map<String, Date> grouped = new LinkedHashMap<>();
			for (UserLogs event : fixture.events) {
				Document doc = toUserLogDocument(event);
				if (!matchesCriteria(doc, match)) {
					continue;
				}
				String key = (event.getSchemaVersion() != null && event.getOperationId() != null)
						? event.getOperationId() + "|" + event.getAction()
						: (event.getId() == null ? "" : event.getId().toHexString());
				Date ts = event.getTimestamp() != null ? event.getTimestamp() : event.getCreateAt();
				grouped.merge(key, ts == null ? new Date(0L) : ts, (a, b) -> a.after(b) ? a : b);
			}
			List<Document> items = grouped.entrySet().stream()
					.sorted((a, b) -> {
						int cmp = b.getValue().compareTo(a.getValue());
						return cmp != 0 ? cmp : b.getKey().compareTo(a.getKey());
					})
					.map(e -> new Document("_id", e.getKey()).append("ts", e.getValue()))
					.toList();
			List<Document> total = items.isEmpty() ? List.of() : List.of(new Document("count", items.size()));
			Document facetResult = new Document("items", items).append("total", total);

			AggregateIterable<Document> iterable = mock(AggregateIterable.class);
			when(iterable.allowDiskUse(anyBoolean())).thenReturn(iterable);
			when(iterable.first()).thenReturn(facetResult);
			return iterable;
		});

		when(fixture.mongoTemplate.find(any(Query.class), eq(UserLogs.class))).thenAnswer(inv -> {
			Document criteria = inv.getArgument(0, Query.class).getQueryObject();
			return fixture.events.stream()
					.filter(event -> matchesCriteria(toUserLogDocument(event), criteria))
					.toList();
		});
	}

	private static Document toUserLogDocument(UserLogs event) {
		Document doc = new Document();
		if (event.getId() != null) doc.put("_id", event.getId());
		if (event.getType() != null) doc.put("type", event.getType());
		if (event.getSchemaVersion() != null) doc.put("schemaVersion", event.getSchemaVersion());
		if (event.getEventType() != null) doc.put("eventType", event.getEventType());
		if (event.getAction() != null) doc.put("action", event.getAction());
		if (event.getOperationId() != null) doc.put("operationId", event.getOperationId());
		if (event.getEventId() != null) doc.put("eventId", event.getEventId());
		if (event.getUserId() != null) doc.put("user_id", event.getUserId());
		if (event.getUsername() != null) doc.put("username", event.getUsername());
		if (event.getSource() != null) doc.put("source", event.getSource());
		if (event.getSourceIp() != null) doc.put("sourceIp", event.getSourceIp());
		if (event.getObjectType() != null) doc.put("objectType", event.getObjectType());
		if (event.getObjectId() != null) doc.put("objectId", event.getObjectId());
		if (event.getObjectName() != null) doc.put("objectName", event.getObjectName());
		if (event.getOutcome() != null) doc.put("outcome", event.getOutcome());
		if (event.getPhase() != null) doc.put("phase", event.getPhase());
		if (event.getSummary() != null) doc.put("summary", event.getSummary());
		if (event.getTimestamp() != null) doc.put("timestamp", event.getTimestamp());
		if (event.getCreateAt() != null) doc.put("createTime", event.getCreateAt());
		return doc;
	}

	@SuppressWarnings("unchecked")
	private static boolean matchesCriteria(Document doc, Document criteria) {
		for (Map.Entry<String, Object> entry : criteria.entrySet()) {
			String key = entry.getKey();
			Object expected = entry.getValue();
			if ("$and".equals(key)) {
				for (Document sub : (List<Document>) expected) {
					if (!matchesCriteria(doc, sub)) {
						return false;
					}
				}
			} else if ("$or".equals(key)) {
				boolean anyMatch = false;
				for (Document sub : (List<Document>) expected) {
					if (matchesCriteria(doc, sub)) {
						anyMatch = true;
						break;
					}
				}
				if (!anyMatch) {
					return false;
				}
			} else {
				Object actual = doc.get(key);
				if (expected instanceof Document operator && operator.containsKey("$in")) {
					if (!((Collection<?>) operator.get("$in")).contains(actual)) {
						return false;
					}
				} else if (!Objects.equals(actual, expected)) {
					return false;
				}
			}
		}
		return true;
	}

	private UserLogServiceImpl realUserLogService(UserLogRepository userLogRepository) {
		UserLogServiceImpl service = new UserLogServiceImpl(userLogRepository);
		ReflectionTestUtils.setField(service, "userLogRepository", userLogRepository);
		ReflectionTestUtils.setField(service, "auditEventService", fixture.auditEventService);
		return service;
	}

	private AccessTokenServiceImpl realAccessTokenService(UserLogServiceImpl userLogService, UserServiceImpl userService) {
		AccessTokenServiceImpl service = new AccessTokenServiceImpl();
		AccessTokenRepository tokenRepository = mock(AccessTokenRepository.class);
		MongoTemplate tokenMongo = mock(MongoTemplate.class);
		when(tokenRepository.getMongoOperations()).thenReturn(tokenMongo);
		when(tokenMongo.remove(any(Query.class), eq(AccessTokenEntity.class))).thenReturn(DeleteResult.acknowledged(1L));
		ReflectionTestUtils.setField(service, "accessTokenRepository", tokenRepository);
		ReflectionTestUtils.setField(service, "userLogService", userLogService);
		ReflectionTestUtils.setField(service, "userService", userService);
		return service;
	}

	private GenericApplicationContext logoutAspectContext(AccessTokenServiceImpl accessTokenService) {
		GenericApplicationContext context = new GenericApplicationContext();
		context.registerBean(AnnotationAwareAspectJAutoProxyCreator.class);
		context.registerBean(AuditAspect.class, () -> new AuditAspect(fixture.auditEventService, fixture.objectResolver, fixture.registry));
		context.registerBean(LogoutUserController.class, () -> {
			LogoutUserController controller = new LogoutUserController();
			ReflectionTestUtils.setField(controller, "accessTokenService", accessTokenService);
			return controller;
		});
		context.refresh();
		return context;
	}

	/** 复用生产 UserController，经请求属性读取由 LoginUserInterceptor 缓存的当前登录用户。 */
	static class LogoutUserController extends UserController {
		@Override
		public UserDetail getLoginUser() {
			return AuditAspect.loginUser();
		}
	}
}
