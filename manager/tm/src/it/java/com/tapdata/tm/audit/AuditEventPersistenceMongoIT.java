package com.tapdata.tm.audit;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.audit.service.AuditEventServiceImpl;
import com.tapdata.tm.base.dto.MutiResponseMessage;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.userLog.entity.UserLogs;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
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

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * TM-13-01（写入映射）与 TM-16-1-03：真实 MongoDB 上验证 AuditEventServiceImpl、AuditAspect、AuditRedactor 与 BaseEntity BSON 映射。
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class AuditEventPersistenceMongoIT {

	@AfterEach
	void tearDown() {
		AuditWebContext.end();
	}

	@Test
	@DisplayName("TM-13-01: 核心审计事件写入真实 MongoDB UserLogs，验证 BaseEntity BSON 字段映射（createTime/last_updated/user_id/customId）")
	void should_persist_audit_event_with_real_base_entity_bson_field_mappings() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_persist_bson");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl service = new AuditEventServiceImpl(mongo);
				String userId = new ObjectId().toHexString();
				String taskId = new ObjectId().toHexString();
				UserDetail user = new UserDetail(userId, "tenant-alpha", "alice@corp.com", "unused", List.of());
				user.setEmail("alice@corp.com");
				user.setAuthType(AuthType.USERNAME_LOGIN.getValue());

				AuditWebContext.begin("10.0.0.1", "10.0.0.1", "203.0.113.42", user);

				AuditEvent event = AuditEvent.of(AuditAction.TASK_CREATE, AuditOutcome.SUCCESS);
				event.object(taskId, "orders-sync");
				event.setSummary("created sync task");
				String eventId = service.record(event, user);

				assertThat(eventId).isNotBlank();
				Document raw = mongo.getCollection("UserLogs").find(new Document("eventId", eventId)).first();
				assertThat(raw).isNotNull();
				assertThat(raw.getInteger("schemaVersion")).isEqualTo(AuditValues.SCHEMA_VERSION);
				assertThat(raw.getString("type")).isEqualTo(AuditValues.SCHEMA_TYPE);
				assertThat(raw.getString("user_id")).isEqualTo(userId);
				assertThat(raw.getString("customId")).isEqualTo("tenant-alpha");
				assertThat(raw.getString("username")).isEqualTo("alice@corp.com");
				assertThat(raw.getDate("createTime")).isNotNull();
				assertThat(raw.getDate("last_updated")).isNotNull();
				assertThat(raw.getDate("timestamp")).isNotNull();
				assertThat(raw.get("createAt")).isNull();
				assertThat(raw.get("lastUpdAt")).isNull();
				assertThat(raw.get("userId")).isNull();
				assertThat(raw.getString("source")).isEqualTo("UI");
				assertThat(raw.getString("sourceIp")).isEqualTo("203.0.113.42");
				assertThat(raw.getString("action")).isEqualTo(AuditAction.TASK_CREATE.getKey());
				assertThat(raw.getString("objectType")).isEqualTo("task");
				assertThat(raw.getString("objectId")).isEqualTo(taskId);
				assertThat(raw.getString("objectName")).isEqualTo("orders-sync");
				assertThat(raw.getObjectId("sourceId")).isEqualTo(new ObjectId(taskId));
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-03: 同步、异步与批量操作经真实 AuditAspect 代理落库 UserLogs 并关联 AuditFinalizer 终态")
	void should_persist_sync_async_and_batch_operations_via_real_audit_aspect_on_mongo() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_persist_aspect");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl auditService = new AuditEventServiceImpl(mongo);
				AuditObjectResolver resolver = new AuditObjectResolver(mongo);
				AuditOperationRegistry registry = new AuditOperationRegistry(mongo);
				AuditFinalizer finalizer = new AuditFinalizer(auditService, registry);

				ObjectId dsId = new ObjectId();
				ObjectId task1 = new ObjectId();
				ObjectId task2 = new ObjectId();
				mongo.getCollection("Connections").insertOne(new Document("_id", dsId).append("name", "mysql-prod"));
				mongo.getCollection("Task").insertMany(List.of(
						new Document("_id", task1).append("name", "task-orders"),
						new Document("_id", task2).append("name", "task-payments")));

				UserDetail user = AuditItFixture.user(new ObjectId().toHexString(), "ops@corp.com", AuthType.USERNAME_LOGIN.getValue());

				try (GenericApplicationContext ctx = aspectContext(auditService, resolver, registry)) {
					AuditDemoController controller = ctx.getBean(AuditDemoController.class);

					// 1) 同步创建
					AuditWebContext.begin("", "10.1.0.10", null, user);
					controller.create("new-task", Map.of());
					AuditWebContext.end();

					// 2) 删除前预取名称，即使业务执行时删库文档也能保留原名
					AuditWebContext.begin("", "10.1.0.11", null, user);
					controller.setDeleteHook(() -> mongo.getCollection("Connections").deleteOne(new Document("_id", dsId)));
					controller.delete(dsId.toHexString());
					AuditWebContext.end();

					// 3) 同步失败（BizException）记录 FAILED 与错误码
					AuditWebContext.begin("", "10.1.0.12", null, user);
					assertThatThrownBy(() -> controller.update(dsId.toHexString(), Map.of()))
							.isInstanceOf(BizException.class);
					AuditWebContext.end();

					// 4) 异步启动 + AuditFinalizer 落 SYSTEM FINAL
					AuditWebContext.begin("", "10.1.0.13", null, user);
					controller.start(task1.toHexString());
					AuditWebContext.end();
					finalizer.onTaskStatus("task", task1.toHexString(), "task-orders", "running");

					// 5) 批量异步启动：部分成功（task1 ACCEPTED）+ 部分失败（task2 FAILED）
					AuditWebContext.begin("", "10.1.0.14", null, user);
					ResponseMessage<List<MutiResponseMessage>> batchResp = controller.batchStart(
							List.of(task1.toHexString(), task2.toHexString()), List.of(task2.toHexString()));
					assertThat(batchResp.getData()).hasSize(2);
					AuditWebContext.end();
				}

				List<UserLogs> all = mongo.findAll(UserLogs.class, "UserLogs");
				assertThat(all).hasSize(6);

				UserLogs createLog = mongo.findOne(Query.query(Criteria.where("action").is("task.create")), UserLogs.class);
				assertThat(createLog).isNotNull();
				assertThat(createLog.getPhase()).isEqualTo("SINGLE");
				assertThat(createLog.getOutcome()).isEqualTo("SUCCESS");
				assertThat(createLog.getObjectName()).isEqualTo("new-task");

				UserLogs deleteLog = mongo.findOne(Query.query(Criteria.where("action").is("datasource.delete")), UserLogs.class);
				assertThat(deleteLog).isNotNull();
				assertThat(deleteLog.getObjectName()).isEqualTo("mysql-prod");

				UserLogs failLog = mongo.findOne(Query.query(Criteria.where("action").is("datasource.update")), UserLogs.class);
				assertThat(failLog).isNotNull();
				assertThat(failLog.getOutcome()).isEqualTo("FAILED");
				assertThat(failLog.getReason()).isEqualTo("Datasource.NotFound");

				List<UserLogs> taskStartLogs = mongo.find(Query.query(Criteria.where("action").is("task.start")), UserLogs.class);
				assertThat(taskStartLogs).hasSize(3);
				UserLogs reqLog = taskStartLogs.stream()
						.filter(e -> "REQUEST".equals(e.getPhase()) && e.getBatch() == null)
						.findFirst().orElseThrow();
				UserLogs finalLog = taskStartLogs.stream()
						.filter(e -> "FINAL".equals(e.getPhase()))
						.findFirst().orElseThrow();
				assertThat(finalLog.getOperationId()).isEqualTo(reqLog.getOperationId());
				assertThat(finalLog.getUserId()).isEqualTo(AuditValues.SYSTEM);
				assertThat(finalLog.getOutcome()).isEqualTo("SUCCESS");

				UserLogs batchLog = taskStartLogs.stream()
						.filter(e -> e.getBatch() != null)
						.findFirst().orElseThrow();
				assertThat(batchLog.getOutcome()).isEqualTo("PARTIAL");
				assertThat(batchLog.getBatch().getTotal()).isEqualTo(2);
				assertThat(batchLog.getBatch().getSuccess()).isEqualTo(1);
				assertThat(batchLog.getBatch().getFailed()).isEqualTo(1);
				assertThat(batchLog.getBatch().getItems()).hasSize(2);
				// 批量中失败的 task2 登记应已撤销，不残留 pending
				assertThat(registry.pendingOperations("task", task2.toHexString())).isEmpty();
				assertThat(registry.pendingOperations("task", task1.toHexString())).hasSize(1);
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-03: AuditRedactor 在真 MongoDB 落库前脱敏密码/Token/Secret 变更前后值、上下文与批量明细")
	void should_redact_secrets_before_persisting_to_real_mongodb() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_persist_redact");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl service = new AuditEventServiceImpl(mongo);
				UserDetail user = AuditItFixture.user(new ObjectId().toHexString(), "sec@corp.com", AuthType.USERNAME_LOGIN.getValue());
				AuditWebContext.begin("", "10.2.0.5", null, user);

				String oldPwd = "OldSuperSecretPwd!2026";
				String newPwd = "NewSuperSecretPwd#9999";
				String bearerToken = "eyJhbGciOiJIUzI1NiJ9.secretpayloadtokenvalue.signature123";
				String apiSecret = "sk_live_verySensitiveApiSecret98765";

				AuditEvent event = AuditEvent.of(AuditAction.SETTINGS_UPDATE, AuditOutcome.SUCCESS);
				event.object(new ObjectId().toHexString(), "jdbc:mysql://admin:" + oldPwd + "@db.internal:3306/app");
				event.setReason("Authorization: Bearer " + bearerToken);
				event.setSummary("password=" + newPwd + " token=" + apiSecret);
				event.setChanges(List.of(
						new AuditChange("smtp.password", oldPwd, newPwd, null),
						new AuditChange("oauth.clientSecret", null, apiSecret, null),
						new AuditChange("mail.host", "smtp-old.corp.com", "smtp-new.corp.com", null)));
				event.getContext().put("accessToken", bearerToken);
				event.getContext().put("clientSecret", apiSecret);
				event.getContext().put("note", "Bearer " + bearerToken);

				AuditBatch batch = new AuditBatch();
				batch.add(new AuditBatchItem(new ObjectId().toHexString(), "conn password=" + oldPwd,
						AuditOutcome.FAILED, "token=" + apiSecret));
				event.setBatch(batch);

				String eventId = service.record(event, user);
				assertThat(eventId).isNotBlank();

				Document raw = mongo.getCollection("UserLogs").find(new Document("eventId", eventId)).first();
				assertThat(raw).isNotNull();
				String rawJson = raw.toJson();
				ItAssertions.assertNoSecretLeaked(rawJson, oldPwd, newPwd, bearerToken, apiSecret);

				UserLogs persisted = mongo.findOne(Query.query(Criteria.where("eventId").is(eventId)), UserLogs.class);
				assertThat(persisted).isNotNull();
				assertThat(persisted.getChanges()).hasSize(3);
				assertThat(persisted.getChanges().get(0).getSecretState()).isEqualTo("REPLACED");
				assertThat(persisted.getChanges().get(0).getBefore()).isNull();
				assertThat(persisted.getChanges().get(0).getAfter()).isNull();
				assertThat(persisted.getChanges().get(1).getSecretState()).isEqualTo("SET");
				assertThat(persisted.getChanges().get(2).getBefore()).isEqualTo("smtp-old.corp.com");
				assertThat(persisted.getChanges().get(2).getAfter()).isEqualTo("smtp-new.corp.com");
				assertThat(persisted.getContext()).containsEntry("accessToken", AuditRedactor.MASK);
				assertThat(persisted.getContext()).containsEntry("clientSecret", AuditRedactor.MASK);
				assertThat(persisted.getBatch().getItems()).hasSize(1);
				assertThat(persisted.getBatch().getItems().get(0).getReason()).doesNotContain(apiSecret);
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	private static GenericApplicationContext aspectContext(
			AuditEventServiceImpl auditService,
			AuditObjectResolver resolver,
			AuditOperationRegistry registry) {
		GenericApplicationContext context = new GenericApplicationContext();
		context.registerBean(AnnotationAwareAspectJAutoProxyCreator.class);
		context.registerBean(AuditAspect.class, () -> new AuditAspect(auditService, resolver, registry));
		context.registerBean(AuditDemoController.class);
		context.refresh();
		return context;
	}
}
