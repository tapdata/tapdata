package com.tapdata.tm.audit;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.audit.query.AuditEventVo;
import com.tapdata.tm.audit.query.AuditOperationVo;
import com.tapdata.tm.audit.query.AuditQuery;
import com.tapdata.tm.audit.query.AuditQueryService;
import com.tapdata.tm.audit.service.AuditEventServiceImpl;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.constant.Operation;
import com.tapdata.tm.userLog.constant.UserLogType;
import com.tapdata.tm.userLog.entity.UserLogs;
import com.tapdata.tm.userLog.repository.UserLogRepository;
import com.tapdata.tm.userLog.service.UserLogServiceImpl;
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
import org.springframework.data.mongodb.core.MongoTemplate;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * TM-13-01（聚合查询与多租户隔离）及 TM-16-1-04 至 TM-16-1-08：
 * 直接在真实 MongoDB 上驱动 AuditQueryService 的 $facet 聚合、新旧混排、detail 可见性边界与两处受限用户已知缺陷锁定。
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class AuditQueryAggregationMongoIT {

	@AfterEach
	void tearDown() {
		AuditWebContext.end();
	}

	@Test
	@DisplayName("TM-13-01 & TM-16-1-04: 真 MongoDB $facet 聚合多维筛选、中英文关键字检索、分页总数与稳定倒序排序及多租户隔离")
	void should_aggregate_filter_paginate_and_isolate_restricted_users_on_real_mongo() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_query_facet");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl writer = new AuditEventServiceImpl(mongo);
				AuditQueryService queryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));

				String userA = new ObjectId().toHexString();
				String userB = new ObjectId().toHexString();
				UserDetail detailA = AuditItFixture.user(userA, "alice@tenant-a.com", AuthType.USERNAME_LOGIN.getValue());
				UserDetail detailB = AuditItFixture.user(userB, "bob@tenant-b.com", AuthType.ACCESS_CODE.getValue());

				long base = 1_735_000_000_000L;
				String opAsyncA = "op-async-a";
				String taskIdA = new ObjectId().toHexString();
				// 用户 A 的异步启动操作（REQUEST + SYSTEM FINAL 同 operationId 应聚合为 1 条操作）
				recordAt(writer, detailA, AuditAction.TASK_START, AuditOutcome.ACCEPTED, AuditPhase.REQUEST,
						opAsyncA, taskIdA, "orders-pipeline", "10.10.1.1", new Date(base + 1_000L));
				recordSystemFinalAt(writer, AuditAction.TASK_START, AuditOutcome.SUCCESS,
						opAsyncA, taskIdA, "orders-pipeline", new Date(base + 2_000L));

				// 用户 A 的同步创建数据源操作
				String dsIdA = new ObjectId().toHexString();
				recordAt(writer, detailA, AuditAction.DATASOURCE_CREATE, AuditOutcome.SUCCESS, AuditPhase.SINGLE,
						"op-ds-a", dsIdA, "pg-analytics", "10.10.1.2", new Date(base + 3_000L));

				// 用户 B 的操作（与用户 A 严格隔离）
				String taskIdB = new ObjectId().toHexString();
				recordAt(writer, detailB, AuditAction.TASK_STOP, AuditOutcome.SUCCESS, AuditPhase.SINGLE,
						"op-stop-b", taskIdB, "billing-job", "10.20.2.2", new Date(base + 4_000L));

				// 1) 全量管理员查询：4 条原始文档聚合为 3 条逻辑操作，按 ts desc 排序
				AuditQuery all = new AuditQuery();
				all.setPage(1);
				all.setSize(2);
				Page<AuditOperationVo> page1 = queryService.list(all, null);
				assertThat(page1.getTotal()).isEqualTo(3L);
				assertThat(page1.getItems()).hasSize(2);
				assertThat(page1.getItems().get(0).getOperationId()).isEqualTo("op-stop-b");
				assertThat(page1.getItems().get(1).getOperationId()).isEqualTo("op-ds-a");

				all.setPage(2);
				Page<AuditOperationVo> page2 = queryService.list(all, null);
				assertThat(page2.getTotal()).isEqualTo(3L);
				assertThat(page2.getItems()).hasSize(1);
				AuditOperationVo asyncOp = page2.getItems().get(0);
				assertThat(asyncOp.getOperationId()).isEqualTo(opAsyncA);
				assertThat(asyncOp.getEvents()).hasSize(2);
				assertThat(asyncOp.getOutcome()).isEqualTo("SUCCESS");
				assertThat(asyncOp.isPending()).isFalse();

				// 2) 多维筛选：时间区间 + eventType + action + object + source
				AuditQuery filtered = new AuditQuery();
				filtered.setStart(base + 2_500L);
				filtered.setEnd(base + 3_500L);
				filtered.setEventType(AuditEventType.DATASOURCE.name());
				filtered.setAction(AuditAction.DATASOURCE_CREATE.getKey());
				filtered.setObject("pg-analytics");
				filtered.setSource(AuditSource.UI.name());
				Page<AuditOperationVo> filteredPage = queryService.list(filtered, null);
				assertThat(filteredPage.getTotal()).isEqualTo(1L);
				assertThat(filteredPage.getItems().get(0).getOperationId()).isEqualTo("op-ds-a");

				// 3) 本地化关键字检索：中英文 action 名称与对象名
				AuditQuery zhKeyword = new AuditQuery();
				zhKeyword.setKeyword("启动任务");
				Page<AuditOperationVo> zhPage = queryService.list(zhKeyword, null);
				assertThat(zhPage.getTotal()).isEqualTo(1L);
				assertThat(zhPage.getItems().get(0).getOperationId()).isEqualTo(opAsyncA);

				AuditQuery enKeyword = new AuditQuery();
				enKeyword.setKeyword("Start task");
				Page<AuditOperationVo> enPage = queryService.list(enKeyword, null);
				assertThat(enPage.getTotal()).isEqualTo(1L);
				assertThat(enPage.getItems().get(0).getOperationId()).isEqualTo(opAsyncA);

				// 4) 受限用户隔离：userA 仅见自身 2 条操作，绝不可见 userB 操作
				Page<AuditOperationVo> scopedA = queryService.list(new AuditQuery(), userA);
				assertThat(scopedA.getTotal()).isEqualTo(2L);
				assertThat(scopedA.getItems()).extracting(AuditOperationVo::getOperationId)
						.containsExactly("op-ds-a", opAsyncA);

				Page<AuditOperationVo> scopedB = queryService.list(new AuditQuery(), userB);
				assertThat(scopedB.getTotal()).isEqualTo(1L);
				assertThat(scopedB.getItems().get(0).getOperationId()).isEqualTo("op-stop-b");
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-05: 新记录（含 timestamp）与历史遗留记录（仅含 createTime）混排兼容及凭据读取脱敏")
	void should_mix_new_and_legacy_records_with_ifnull_sorting_and_legacy_fallback() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_query_legacy");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl writer = new AuditEventServiceImpl(mongo);
				AuditQueryService queryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));

				String userId = new ObjectId().toHexString();
				UserDetail user = AuditItFixture.user(userId, "legacy-tester@corp.com", AuthType.USERNAME_LOGIN.getValue());
				long base = 1_736_000_000_000L;

				// 较早的新记录（带 timestamp）
				recordAt(writer, user, AuditAction.TASK_CREATE, AuditOutcome.SUCCESS, AuditPhase.SINGLE,
						"op-new-early", new ObjectId().toHexString(), "new-task-early", "10.0.0.1", new Date(base + 1_000L));

				// 居中时间的历史遗留记录（无 schemaVersion、无 timestamp，仅含 createTime）
				ObjectId legacyId = new ObjectId();
				mongo.getCollection("UserLogs").insertOne(new Document("_id", legacyId)
						.append("type", UserLogType.USER_OPERATION.getValue())
						.append("modular", Modular.CONNECTION.getValue())
						.append("operation", Operation.UPDATE.getValue())
						.append("parameter1", "legacy-mysql")
						.append("parameter2", "password=LegacyPlainSecret999")
						.append("user_id", userId)
						.append("username", "legacy-tester@corp.com")
						.append("createTime", new Date(base + 2_000L)));

				// 最新的新记录（带 timestamp）
				recordAt(writer, user, AuditAction.TASK_START, AuditOutcome.SUCCESS, AuditPhase.SINGLE,
						"op-new-late", new ObjectId().toHexString(), "new-task-late", "10.0.0.2", new Date(base + 3_000L));

				AuditQuery rangeQuery = new AuditQuery();
				rangeQuery.setStart(base);
				rangeQuery.setEnd(base + 4_000L);
				Page<AuditOperationVo> page = queryService.list(rangeQuery, null);

				assertThat(page.getTotal()).isEqualTo(3L);
				assertThat(page.getItems()).hasSize(3);
				assertThat(page.getItems().get(0).getOperationId()).isEqualTo("op-new-late");
				assertThat(page.getItems().get(1).getInitiator().isLegacy()).isTrue();
				assertThat(page.getItems().get(1).getInitiator().getEventId()).isEqualTo(legacyId.toHexString());
				assertThat(page.getItems().get(1).getInitiator().getTimestamp()).isEqualTo(new Date(base + 2_000L));
				assertThat(page.getItems().get(1).getInitiator().getLegacyFields().get("parameter2"))
						.doesNotContain("LegacyPlainSecret999");
				assertThat(page.getItems().get(2).getOperationId()).isEqualTo("op-new-early");

				// 按遗留 _id 查询详情兼容不报错
				List<AuditOperationVo> legacyDetail = queryService.detail(legacyId.toHexString(), userId);
				assertThat(legacyDetail).hasSize(1);
				assertThat(legacyDetail.get(0).getInitiator().isLegacy()).isTrue();
				assertThat(legacyDetail.get(0).getInitiator().getObjectName()).isEqualTo("legacy-mysql");
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-06: 按 eventId/operationId/_id 查询详情与 visibleOperation 跨用户冲突 OperationId 隔离边界")
	void should_query_detail_by_ids_and_enforce_visible_operation_boundary() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_query_detail");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl writer = new AuditEventServiceImpl(mongo);
				AuditQueryService queryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));

				String userA = new ObjectId().toHexString();
				String userB = new ObjectId().toHexString();
				UserDetail detailA = AuditItFixture.user(userA, "alice@corp.com", AuthType.USERNAME_LOGIN.getValue());
				UserDetail detailB = AuditItFixture.user(userB, "bob@corp.com", AuthType.USERNAME_LOGIN.getValue());

				String sharedOpId = "legacy-colliding-op-id";
				String taskA = new ObjectId().toHexString();
				String taskB = new ObjectId().toHexString();
				long base = 1_737_000_000_000L;

				String reqEventIdA = recordAt(writer, detailA, AuditAction.TASK_START, AuditOutcome.ACCEPTED, AuditPhase.REQUEST,
						sharedOpId, taskA, "task-of-alice", "10.0.1.1", new Date(base + 1_000L));
				String finalEventIdA = recordSystemFinalAt(writer, AuditAction.TASK_START, AuditOutcome.SUCCESS,
						sharedOpId, taskA, "task-of-alice", new Date(base + 2_000L));
				recordAt(writer, detailB, AuditAction.TASK_START, AuditOutcome.ACCEPTED, AuditPhase.REQUEST,
						sharedOpId, taskB, "task-of-bob", "10.0.1.2", new Date(base + 3_000L));
				recordSystemFinalAt(writer, AuditAction.TASK_START, AuditOutcome.SUCCESS,
						sharedOpId, taskB, "task-of-bob", new Date(base + 4_000L));

				// 1) 按 operationId 查受限用户 A：仅保留 A 的 REQUEST 与归属 A 的 SYSTEM FINAL，屏蔽 B 的全部事件
				List<AuditOperationVo> byOpA = queryService.detail(sharedOpId, userA);
				assertThat(byOpA).hasSize(1);
				assertThat(byOpA.get(0).getEvents()).hasSize(2);
				assertThat(byOpA.get(0).getEvents()).extracting(AuditEventVo::getEventId)
						.containsExactly(reqEventIdA, finalEventIdA);
				assertThat(byOpA.get(0).getEvents()).noneMatch(e -> userB.equals(e.getUserId()) || taskB.equals(e.getObjectId()));

				// 2) 按 eventId（包含 SYSTEM FINAL 的 eventId）查受限用户 A 同样可见完整时间线
				List<AuditOperationVo> byFinalEventA = queryService.detail(finalEventIdA, userA);
				assertThat(byFinalEventA).hasSize(1);
				assertThat(byFinalEventA.get(0).getEvents()).extracting(AuditEventVo::getPhase)
						.containsExactly("REQUEST", "FINAL");

				// 3) 按文档 _id 查受限用户 A 也可命中
				Document rawReqA = mongo.getCollection("UserLogs").find(new Document("eventId", reqEventIdA)).first();
				assertThat(rawReqA).isNotNull();
				List<AuditOperationVo> byObjectIdA = queryService.detail(rawReqA.getObjectId("_id").toHexString(), userA);
				assertThat(byObjectIdA).hasSize(1);
				assertThat(byObjectIdA.get(0).getEvents()).hasSize(2);
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-07: 受限用户按 outcome=SUCCESS/FAILED 筛选异步操作终态的已知缺陷锁定（Strict XFAIL）")
	void should_lock_known_defect_when_restricted_user_filters_async_operations_by_outcome() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_query_outcome_defect");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl writer = new AuditEventServiceImpl(mongo);
				AuditQueryService queryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));

				String restrictedUserId = new ObjectId().toHexString();
				UserDetail restrictedUser = AuditItFixture.user(restrictedUserId, "cloud-user@corp.com", AuthType.USERNAME_LOGIN.getValue());
				long base = 1_738_000_000_000L;

				// 异步成功操作：REQUEST(user_id=restricted, outcome=ACCEPTED) + FINAL(user_id=SYSTEM, outcome=SUCCESS)
				String taskOk = new ObjectId().toHexString();
				recordAt(writer, restrictedUser, AuditAction.TASK_START, AuditOutcome.ACCEPTED, AuditPhase.REQUEST,
						"op-async-ok", taskOk, "sync-ok", "10.0.2.1", new Date(base + 1_000L));
				recordSystemFinalAt(writer, AuditAction.TASK_START, AuditOutcome.SUCCESS,
						"op-async-ok", taskOk, "sync-ok", new Date(base + 2_000L));

				// 异步失败操作：REQUEST(user_id=restricted, outcome=ACCEPTED) + FINAL(user_id=SYSTEM, outcome=FAILED)
				String taskFail = new ObjectId().toHexString();
				recordAt(writer, restrictedUser, AuditAction.TASK_START, AuditOutcome.ACCEPTED, AuditPhase.REQUEST,
						"op-async-fail", taskFail, "sync-fail", "10.0.2.2", new Date(base + 3_000L));
				recordSystemFinalAt(writer, AuditAction.TASK_START, AuditOutcome.FAILED,
						"op-async-fail", taskFail, "sync-fail", new Date(base + 4_000L));

				// 管理员对照组（scopeUserId=null）：按 outcome=SUCCESS 与 FAILED 均可正常命中
				AuditQuery successQuery = new AuditQuery();
				successQuery.setOutcome(AuditOutcome.SUCCESS.name());
				Page<AuditOperationVo> adminSuccess = queryService.list(successQuery, null);
				assertThat(adminSuccess.getTotal()).isEqualTo(1L);
				assertThat(adminSuccess.getItems().get(0).getOperationId()).isEqualTo("op-async-ok");

				AuditQuery failedQuery = new AuditQuery();
				failedQuery.setOutcome(AuditOutcome.FAILED.name());
				Page<AuditOperationVo> adminFailed = queryService.list(failedQuery, null);
				assertThat(adminFailed.getTotal()).isEqualTo(1L);
				assertThat(adminFailed.getItems().get(0).getOperationId()).isEqualTo("op-async-fail");

				// 生产调用放在 XFAIL 包装之外，仅包裹严格断言
				Page<AuditOperationVo> restrictedSuccess = queryService.list(successQuery, restrictedUserId);
				Page<AuditOperationVo> restrictedFailed = queryService.list(failedQuery, restrictedUserId);

				ItAssertions.expectKnownDefectAssertion(
						"tapdata/tapdata-baseit#82/TM-DEF-1601",
						"AuditQueryService.list 前置 $match 同时过滤 user_id 与 outcome 导致受限用户按 outcome=SUCCESS 漏报异步操作",
						"expected: 1L",
						() -> assertThat(restrictedSuccess.getTotal())
								.as("restricted user filtering outcome=SUCCESS should see completed async op")
								.isEqualTo(1L));

				ItAssertions.expectKnownDefectAssertion(
						"tapdata/tapdata-baseit#82/TM-DEF-1601",
						"AuditQueryService.list 前置 $match 同时过滤 user_id 与 outcome 导致受限用户按 outcome=FAILED 漏报异步操作",
						"expected: 1L",
						() -> assertThat(restrictedFailed.getTotal())
								.as("restricted user filtering outcome=FAILED should see failed async op")
								.isEqualTo(1L));
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-08: 受限用户流式导出遗漏 SYSTEM FINAL 事件的已知缺陷锁定（Strict XFAIL）")
	void should_lock_known_defect_when_restricted_user_exports_missing_system_final_events() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_query_export_defect");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditEventServiceImpl writer = new AuditEventServiceImpl(mongo);
				AuditQueryService queryService = new AuditQueryService(mongo, new UserLogServiceImpl(mock(UserLogRepository.class)));

				String restrictedUserId = new ObjectId().toHexString();
				UserDetail restrictedUser = AuditItFixture.user(restrictedUserId, "tenant-export@corp.com", AuthType.USERNAME_LOGIN.getValue());
				String taskId = new ObjectId().toHexString();
				String opId = "op-export-async";
				long base = 1_739_000_000_000L;

				recordAt(writer, restrictedUser, AuditAction.TASK_START, AuditOutcome.ACCEPTED, AuditPhase.REQUEST,
						opId, taskId, "export-target-task", "10.0.3.1", new Date(base + 1_000L));
				recordSystemFinalAt(writer, AuditAction.TASK_START, AuditOutcome.SUCCESS,
						opId, taskId, "export-target-task", new Date(base + 2_000L));

				// 对照：detail 接口为该受限用户完整返回 REQUEST + SYSTEM FINAL
				List<AuditOperationVo> detail = queryService.detail(opId, restrictedUserId);
				assertThat(detail).hasSize(1);
				assertThat(detail.get(0).getEvents()).extracting(AuditEventVo::getPhase)
						.containsExactly("REQUEST", "FINAL");

				// 生产调用放在 XFAIL 包装之外
				List<AuditEventVo> exported = new ArrayList<>();
				queryService.export(new AuditQuery(), restrictedUserId, exported::add);
				assertThat(exported).extracting(AuditEventVo::getPhase).contains("REQUEST");

				ItAssertions.expectKnownDefectAssertion(
						"tapdata/tapdata-baseit#82/TM-DEF-1602",
						"AuditQueryService.export 对受限用户直接按 user_id=scopeUserId 过滤导致遗漏归属自身的 SYSTEM FINAL 事件",
						"FINAL",
						() -> assertThat(exported)
								.as("restricted user export should include correlated SYSTEM FINAL event")
								.extracting(AuditEventVo::getPhase)
								.contains("REQUEST", "FINAL"));
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	private static String recordAt(
			AuditEventServiceImpl writer,
			UserDetail user,
			AuditAction action,
			AuditOutcome outcome,
			AuditPhase phase,
			String operationId,
			String objectId,
			String objectName,
			String sourceIp,
			Date timestamp) {
		AuditEvent event = AuditEvent.of(action, outcome);
		event.setPhase(phase);
		event.setOperationId(operationId);
		event.object(objectId, objectName);
		event.setSourceIp(sourceIp);
		event.setSource(AuthType.ACCESS_CODE.getValue().equals(user.getAuthType()) ? AuditSource.OPENAPI : AuditSource.UI);
		event.setTimestamp(timestamp);
		return writer.record(event, user);
	}

	private static String recordSystemFinalAt(
			AuditEventServiceImpl writer,
			AuditAction action,
			AuditOutcome outcome,
			String operationId,
			String objectId,
			String objectName,
			Date timestamp) {
		AuditEvent event = AuditEvent.of(action, outcome).system();
		event.setPhase(AuditPhase.FINAL);
		event.setOperationId(operationId);
		event.object(objectId, objectName);
		event.setTimestamp(timestamp);
		return writer.record(event, null);
	}
}
