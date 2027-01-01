package com.tapdata.tm.audit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.audit.query.AuditEventController;
import com.tapdata.tm.audit.query.AuditQuery;
import com.tapdata.tm.audit.query.AuditQueryService;
import com.tapdata.tm.audit.service.AuditEventServiceImpl;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.userLog.entity.UserLogs;
import com.tapdata.tm.userLog.repository.UserLogRepository;
import com.tapdata.tm.userLog.service.UserLogServiceImpl;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import jakarta.servlet.http.HttpServletRequest;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-13-02（CSV 导出完整性）及 TM-16-1-09、TM-16-1-10：
 * 通过 MockMvc 真实驱动 AuditEventController 全部 4 个端点、权限校验、拒权审计、CSV 23 列/BOM/公式注入转义、时区格式化、超限拦截与 AUDIT_EXPORT 自审计。
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class AuditEventControllerMongoIT {

	private static final ObjectMapper JSON = new ObjectMapper();

	@AfterEach
	void tearDown() {
		AuditWebContext.end();
	}

	@Test
	@DisplayName("TM-16-1-09: AuditEventController 列表、详情与状态端点契约、v2_audit_log 权限拦截与拒权审计落库")
	void should_serve_list_detail_status_and_audit_access_denial() throws Exception {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_ctrl_query");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl auditService = new AuditEventServiceImpl(mongo);
				AuditQueryService queryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));
				AuditRetentionManager retentionManager = new AuditRetentionManager(mongo);
				mongo.getCollection("Settings").insertOne(new Document("key", AuditRetentionManager.SETTING_KEY).append("value", 120));

				String auditorId = new ObjectId().toHexString();
				String unauthorizedId = new ObjectId().toHexString();
				UserDetail auditor = AuditItFixture.user(auditorId, "auditor@corp.com", AuthType.USERNAME_LOGIN.getValue());
				UserDetail unauthorized = AuditItFixture.user(unauthorizedId, "guest@corp.com", AuthType.USERNAME_LOGIN.getValue());

				PermissionService permissionService = mock(PermissionService.class);
				SettingsService settingsService = mock(SettingsService.class);
				when(settingsService.isCloud()).thenReturn(false);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG, auditorId)).thenReturn(true);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT, auditorId)).thenReturn(false);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG, unauthorizedId)).thenReturn(false);
				ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);

				StaticListableBeanFactory beans = new StaticListableBeanFactory();
				beans.addBean("audit", auditService);
				AccessFailureAuditor failureAuditor = new AccessFailureAuditor(beans.getBeanProvider(AuditEventService.class));

				AuditEvent seed = AuditEvent.of(AuditAction.TASK_CREATE, AuditOutcome.SUCCESS);
				seed.setOperationId("op-ctrl-seed");
				seed.object(new ObjectId().toHexString(), "controller-test-task");
				seed.setSource(AuditSource.UI);
				seed.setSourceIp("10.5.0.1");
				String seedEventId = auditService.record(seed, auditor);

				AuditEventController controller = spy(new AuditEventController(queryService, auditService, moduleAccess, retentionManager));
				doReturn(auditor).when(controller).getLoginUser();
				MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
						.setControllerAdvice(new AuditBizExceptionAdvice(failureAuditor))
						.addFilters(new AuditContextFilter(""))
						.build();

				// 1) GET /api/audit-events
				String listBody = mvc.perform(get("/api/audit-events").param("page", "1").param("size", "10"))
						.andExpect(status().isOk())
						.andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
				JsonNode listJson = JSON.readTree(listBody);
				assertThat(listJson.path("code").asText()).isEqualTo(ResponseMessage.OK);
				assertThat(listJson.path("data").path("total").asLong()).isEqualTo(1L);
				assertThat(listJson.path("data").path("items").get(0).path("operationId").asText()).isEqualTo("op-ctrl-seed");

				// 2) GET /api/audit-events/{id}
				String detailBody = mvc.perform(get("/api/audit-events/{id}", seedEventId))
						.andExpect(status().isOk())
						.andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
				JsonNode detailJson = JSON.readTree(detailBody);
				assertThat(detailJson.path("code").asText()).isEqualTo(ResponseMessage.OK);
				assertThat(detailJson.path("data").size()).isEqualTo(1);
				assertThat(detailJson.path("data").get(0).path("initiator").path("eventId").asText()).isEqualTo(seedEventId);

				// 3) GET /api/audit-events/status
				String statusBody = mvc.perform(get("/api/audit-events/status"))
						.andExpect(status().isOk())
						.andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
				JsonNode statusData = JSON.readTree(statusBody).path("data");
				assertThat(statusData.path("retentionDays").asInt()).isEqualTo(120);
				assertThat(statusData.path("maxExport").asInt()).isEqualTo(AuditQueryService.MAX_EXPORT);
				assertThat(statusData.path("exportAllowed").asBoolean()).isFalse();
				assertThat(statusData.path("writeFailures").asLong()).isZero();

				// 4) 无 v2_audit_log 权限访问返回拒绝并落库 AUDIT_ACCESS_DENIED
				doReturn(unauthorized).when(controller).getLoginUser();
				String deniedBody = mvc.perform(get("/api/audit-events")
								.requestAttr(LoginUserResolver.LOGIN_USER_ATTRIBUTE, unauthorized))
						.andExpect(status().isForbidden())
						.andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
				assertThat(JSON.readTree(deniedBody).path("code").asText()).isEqualTo("NotAuthorized");

				UserLogs deniedLog = mongo.findOne(
						Query.query(Criteria.where("action").is(AuditAction.AUDIT_ACCESS_DENIED.getKey())),
						UserLogs.class);
				assertThat(deniedLog).isNotNull();
				assertThat(deniedLog.getOutcome()).isEqualTo("FAILED");
				assertThat(deniedLog.getUserId()).isEqualTo(unauthorizedId);
				assertThat(deniedLog.getReason()).isEqualTo("NotAuthorized");
				assertThat(deniedLog.getObjectName()).isEqualTo("/api/audit-events");
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-13-02 & TM-16-1-10: CSV 导出 23 列/BOM/公式注入转义、时区解析、超限拦截与成功/拒权/失败三分支 AUDIT_EXPORT 自审计")
	void should_export_csv_with_escaping_timezone_limit_and_three_branch_self_audit() throws Exception {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_ctrl_export");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl auditService = new AuditEventServiceImpl(mongo);
				AuditQueryService realQueryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));
				AuditRetentionManager retentionManager = new AuditRetentionManager(mongo);

				String exporterId = new ObjectId().toHexString();
				String viewerOnlyId = new ObjectId().toHexString();
				UserDetail exporter = AuditItFixture.user(exporterId, "exporter@corp.com", AuthType.USERNAME_LOGIN.getValue());
				UserDetail viewerOnly = AuditItFixture.user(viewerOnlyId, "viewer@corp.com", AuthType.USERNAME_LOGIN.getValue());

				PermissionService permissionService = mock(PermissionService.class);
				SettingsService settingsService = mock(SettingsService.class);
				when(settingsService.isCloud()).thenReturn(false);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG, exporterId)).thenReturn(true);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT, exporterId)).thenReturn(true);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG, viewerOnlyId)).thenReturn(true);
				when(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_AUDIT_LOG_EXPORT, viewerOnlyId)).thenReturn(false);
				ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);

				// 构造含逗号、双引号与公式注入前缀（= / + / @）的真实审计文档
				AuditEvent special = AuditEvent.of(AuditAction.TASK_CREATE, AuditOutcome.SUCCESS);
				special.setOperationId("op-csv-special");
				special.setTimestamp(Date.from(Instant.parse("2026-06-15T01:02:03Z")));
				special.object(new ObjectId().toHexString(), "=CMD('calc'), \"quoted\"");
				special.setSummary("+SUM(A1:A2)");
				special.setReason("@evil");
				special.setSource(AuditSource.UI);
				special.setSourceIp("10.6.0.1");
				auditService.record(special, exporter);

				AuditEventController controller = spy(new AuditEventController(realQueryService, auditService, moduleAccess, retentionManager));
				doReturn(exporter).when(controller).getLoginUser();
				MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
						.setControllerAdvice(new AuditBizExceptionAdvice(null))
						.addFilters(new AuditContextFilter(""))
						.build();

				// 1) 成功分支：校验 UTF-8 BOM、23 列头、响应头、Asia/Shanghai +08:00 时区与公式/逗号/引号转义
				MvcResult exportResult = mvc.perform(get("/api/audit-events/export")
								.param("timeZone", "Asia/Shanghai")
								.param("action", AuditAction.TASK_CREATE.getKey()))
						.andExpect(status().isOk())
						.andExpect(header().string("Content-Type", org.hamcrest.Matchers.containsString("text/csv")))
						.andExpect(header().string("Content-Disposition", org.hamcrest.Matchers.containsString("attachment; filename=\"audit-logs-")))
						.andReturn();

				byte[] bytes = exportResult.getResponse().getContentAsByteArray();
				assertThat(bytes.length).isGreaterThan(3);
				assertThat(bytes[0]).isEqualTo((byte) 0xEF);
				assertThat(bytes[1]).isEqualTo((byte) 0xBB);
				assertThat(bytes[2]).isEqualTo((byte) 0xBF);

				String csv = new String(bytes, StandardCharsets.UTF_8);
				String[] lines = csv.substring(1).split("\r\n");
				assertThat(lines).hasSize(2);
				assertThat(lines[0].split(",", -1)).hasSize(23);
				assertThat(lines[1]).contains("2026-06-15T09:02:03+08:00");
				assertThat(lines[1]).contains("\"'=CMD('calc'), \"\"quoted\"\"\"");
				assertThat(lines[1]).contains("'+SUM(A1:A2)");
				assertThat(lines[1]).contains("'@evil");

				// 2) 拒权分支：仅有 v2_audit_log 但无 v2_audit_log_export
				doReturn(viewerOnly).when(controller).getLoginUser();
				String deniedExportBody = mvc.perform(get("/api/audit-events/export"))
						.andExpect(status().isForbidden())
						.andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
				assertThat(JSON.readTree(deniedExportBody).path("code").asText()).isEqualTo("NotAuthorized");

				// 3) 超限分支：count > MAX_EXPORT 抛出 Audit.Export.TooMany 并写入失败自审计
				AuditQueryService spiedQuery = spy(realQueryService);
				doReturn(AuditQueryService.MAX_EXPORT + 1L).when(spiedQuery).count(any(AuditQuery.class), any());
				AuditEventController overLimitController = spy(new AuditEventController(spiedQuery, auditService, moduleAccess, retentionManager));
				doReturn(exporter).when(overLimitController).getLoginUser();
				MockMvc overLimitMvc = MockMvcBuilders.standaloneSetup(overLimitController)
						.setControllerAdvice(new AuditBizExceptionAdvice(null))
						.addFilters(new AuditContextFilter(""))
						.build();

				String tooManyBody = overLimitMvc.perform(get("/api/audit-events/export").param("action", AuditAction.TASK_CREATE.getKey()))
						.andExpect(status().isBadRequest())
						.andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);
				assertThat(JSON.readTree(tooManyBody).path("code").asText()).isEqualTo("Audit.Export.TooMany");

				// 验证三分支均写入 AUDIT_EXPORT 自审计记录到真 MongoDB
				List<UserLogs> selfAudits = mongo.find(
						Query.query(Criteria.where("action").is(AuditAction.AUDIT_EXPORT.getKey())),
						UserLogs.class);
				assertThat(selfAudits).hasSize(3);

				UserLogs successAudit = selfAudits.stream().filter(e -> "SUCCESS".equals(e.getOutcome())).findFirst().orElseThrow();
				assertThat(successAudit.getUserId()).isEqualTo(exporterId);
				assertThat(successAudit.getContext()).containsEntry("record_count", "1");
				assertThat(successAudit.getSummary()).contains("action=task.create");

				UserLogs deniedAudit = selfAudits.stream()
						.filter(e -> "FAILED".equals(e.getOutcome()) && "NotAuthorized".equals(e.getReason()))
						.findFirst().orElseThrow();
				assertThat(deniedAudit.getUserId()).isEqualTo(viewerOnlyId);

				UserLogs tooManyAudit = selfAudits.stream()
						.filter(e -> "FAILED".equals(e.getOutcome()) && "Audit.Export.TooMany".equals(e.getReason()))
						.findFirst().orElseThrow();
				assertThat(tooManyAudit.getUserId()).isEqualTo(exporterId);
				assertThat(tooManyAudit.getContext()).containsEntry("record_count", "0");
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@RestControllerAdvice
	static class AuditBizExceptionAdvice {
		private final AccessFailureAuditor failureAuditor;

		AuditBizExceptionAdvice(AccessFailureAuditor failureAuditor) {
			this.failureAuditor = failureAuditor;
		}

		@ExceptionHandler(BizException.class)
		ResponseEntity<ResponseMessage<Void>> handleBiz(BizException ex, HttpServletRequest request) {
			if (failureAuditor != null) {
				failureAuditor.onBizException(ex.getErrorCode(), request);
			}
			ResponseMessage<Void> body = new ResponseMessage<>();
			body.setCode(ex.getErrorCode());
			body.setMessage(ex.getMessage());
			HttpStatus status = "NotAuthorized".equals(ex.getErrorCode()) ? HttpStatus.FORBIDDEN : HttpStatus.BAD_REQUEST;
			return ResponseEntity.status(status).body(body);
		}
	}
}
