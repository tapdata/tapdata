package com.tapdata.tm.audit;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.dto.SettingsDto;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.audit.service.AuditEventServiceImpl;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.userLog.entity.UserLogs;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-13-02（MongoDB TTL 索引留存生命周期）及 TM-16-1-11、TM-16-1-12：
 * 在真实 MongoDB 上验证 UserLogs.last_updated_1 的 collMod、索引缺失回退 createIndexes、启动 reconcile、
 * parseDays 边界校验与 SettingsChangeAudit 保存失败自动 safeRevert 回滚。
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class AuditRetentionAndSettingsMongoIT {

	@AfterEach
	void tearDown() {
		AuditWebContext.end();
	}

	@Test
	@DisplayName("TM-13-02 & TM-16-1-11: 真 MongoDB UserLogs.last_updated_1 TTL 索引 collMod、索引缺失回退 createIndexes、reconcile 与 parseDays 边界校验")
	void should_manage_ttl_index_via_collmod_createindexes_fallback_and_reconcile_on_real_mongo() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_retention_ttl");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				AuditRetentionManager manager = new AuditRetentionManager(mongo);

				// 1) parseDays 边界校验
				assertThat(AuditRetentionManager.parseDays(30)).isEqualTo(30);
				assertThat(AuditRetentionManager.parseDays("3650")).isEqualTo(3650);
				for (Object invalid : List.of(29, 3651, "30.5", "not-a-number", -1)) {
					assertThatThrownBy(() -> AuditRetentionManager.parseDays(invalid))
							.isInstanceOf(BizException.class)
							.extracting(e -> ((BizException) e).getErrorCode())
							.isEqualTo("Audit.Retention.OutOfRange");
				}

				// 2) 集合存在但 last_updated_1 索引缺失：apply 触发 collMod IndexNotFound 后自动回退 createIndexes
				mongo.createCollection(AuditRetentionManager.COLLECTION);
				assertThat(findTtlIndex(mongo)).isNull();

				manager.apply(120);
				Document created = findTtlIndex(mongo);
				assertThat(created).isNotNull();
				assertThat(((Number) created.get("expireAfterSeconds")).longValue()).isEqualTo(120L * 24L * 3600L);

				// 3) 索引已存在时 apply 走 collMod 调整 expireAfterSeconds，且不产生任何清理审计事件
				manager.apply(180);
				Document modified = findTtlIndex(mongo);
				assertThat(modified).isNotNull();
				assertThat(((Number) modified.get("expireAfterSeconds")).longValue()).isEqualTo(180L * 24L * 3600L);
				assertThat(mongo.getCollection(AuditRetentionManager.COLLECTION).countDocuments()).isZero();

				// 4) 启动 reconcile 以 Settings 表中 audit.log.retention.days 为准对齐 TTL
				mongo.getCollection("Settings").insertOne(
						new Document("category", "System")
								.append("key", AuditRetentionManager.SETTING_KEY)
								.append("value", 60));
				assertThat(manager.currentDays()).isEqualTo(60);
				manager.reconcile();
				Document reconciled = findTtlIndex(mongo);
				assertThat(reconciled).isNotNull();
				assertThat(((Number) reconciled.get("expireAfterSeconds")).longValue()).isEqualTo(60L * 24L * 3600L);
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	@Test
	@DisplayName("TM-16-1-12: SettingsChangeAudit 留存天数变更审计、预检拦截与保存失败 safeRevert 恢复原 TTL")
	void should_audit_retention_changes_and_revert_ttl_index_when_settings_save_fails() {
		String mongoUri = MongoTestGate.requireMongoUri();
		String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "audit_retention_settings");
		try (MongoClient client = MongoClients.create(mongoUri)) {
			MongoTemplate mongo = new MongoTemplate(client, dbName);
			try {
				mongo.createCollection(AuditRetentionManager.COLLECTION);
				AuditRetentionManager retentionManager = new AuditRetentionManager(mongo);
				AuditEventServiceImpl auditService = new AuditEventServiceImpl(mongo);

				String adminId = new ObjectId().toHexString();
				String guestId = new ObjectId().toHexString();
				UserDetail admin = AuditItFixture.user(adminId, "admin@corp.com", AuthType.USERNAME_LOGIN.getValue());
				UserDetail guest = AuditItFixture.user(guestId, "guest@corp.com", AuthType.USERNAME_LOGIN.getValue());

				PermissionService permissionService = mock(PermissionService.class);
				SettingsService settingsService = mock(SettingsService.class);
				when(settingsService.isCloud()).thenReturn(false);
				when(permissionService.checkCurrentUserHasPermission(SettingsChangeAudit.SETTINGS_PERMISSION, adminId)).thenReturn(true);
				when(permissionService.checkCurrentUserHasPermission(SettingsChangeAudit.SETTINGS_PERMISSION, guestId)).thenReturn(false);
				ModuleAccess moduleAccess = new ModuleAccess(permissionService, settingsService);

				SettingsChangeAudit settingsAudit = new SettingsChangeAudit(auditService, mongo, retentionManager, moduleAccess);

				// 初始化 Settings 与 TTL 索引为 90 天
				mongo.getCollection("Settings").insertOne(
						new Document("category", "System")
								.append("key", AuditRetentionManager.SETTING_KEY)
								.append("value", 90)
								.append("key_label", "Audit Log Retention Days"));
				retentionManager.apply(90);
				assertThat(ttlSeconds(mongo)).isEqualTo(90L * 24L * 3600L);

				// 1) 无权限用户尝试修改留存期：预检失败、TTL 不变、写入 AUDIT_RETENTION_UPDATE FAILED
				AuditWebContext.begin("", "10.8.0.1", null, guest);
				assertThatThrownBy(() -> settingsAudit.save(List.of(retentionDto(180)), guest, () -> {
					throw new AssertionError("save callback must not run when permission check fails");
				}))
						.isInstanceOf(BizException.class)
						.extracting(e -> ((BizException) e).getErrorCode())
						.isEqualTo("NotAuthorized");
				assertThat(ttlSeconds(mongo)).isEqualTo(90L * 24L * 3600L);
				AuditWebContext.end();

				// 2) 合法修改 90 -> 180 并持久化 Settings：TTL 更新为 180 天并写入 AUDIT_RETENTION_UPDATE SUCCESS
				AuditWebContext.begin("", "10.8.0.2", null, admin);
				settingsAudit.save(List.of(retentionDto(180)), admin, () -> mongo.getCollection("Settings").updateOne(
						new Document("key", AuditRetentionManager.SETTING_KEY),
						new Document("$set", new Document("value", 180))));
				assertThat(ttlSeconds(mongo)).isEqualTo(180L * 24L * 3600L);
				AuditWebContext.end();

				// 3) 尝试修改 180 -> 365，但 save 落库抛异常：safeRevert 必须把真库 TTL 恢复为 180 天并记录 SETTINGS_UPDATE FAILED
				AuditWebContext.begin("", "10.8.0.3", null, admin);
				assertThatThrownBy(() -> settingsAudit.save(List.of(retentionDto(365)), admin, () -> {
					// 此时 TTL 已被前置 apply 改为 365 天
					assertThat(ttlSeconds(mongo)).isEqualTo(365L * 24L * 3600L);
					throw new IllegalStateException("settings db write failed");
				}))
						.isInstanceOf(IllegalStateException.class)
						.hasMessageContaining("settings db write failed");
				// safeRevert 已将真实 MongoDB 索引回滚到 180 天
				assertThat(ttlSeconds(mongo)).isEqualTo(180L * 24L * 3600L);
				AuditWebContext.end();

				List<UserLogs> retentionAudits = mongo.find(
						Query.query(Criteria.where("action").is(AuditAction.AUDIT_RETENTION_UPDATE.getKey())),
						UserLogs.class);
				assertThat(retentionAudits).hasSize(2);
				assertThat(retentionAudits).anySatisfy(e -> {
					assertThat(e.getOutcome()).isEqualTo("FAILED");
					assertThat(e.getReason()).isEqualTo("NotAuthorized");
					assertThat(e.getUserId()).isEqualTo(guestId);
				});
				assertThat(retentionAudits).anySatisfy(e -> {
					assertThat(e.getOutcome()).isEqualTo("SUCCESS");
					assertThat(e.getChanges()).singleElement().satisfies(c -> {
						assertThat(c.getField()).isEqualTo(AuditRetentionManager.SETTING_KEY);
						assertThat(c.getBefore()).isEqualTo("90");
						assertThat(c.getAfter()).isEqualTo("180");
					});
				});

				UserLogs failedSaveAudit = mongo.findOne(
						Query.query(Criteria.where("action").is(AuditAction.SETTINGS_UPDATE.getKey())),
						UserLogs.class);
				assertThat(failedSaveAudit).isNotNull();
				assertThat(failedSaveAudit.getOutcome()).isEqualTo("FAILED");
				assertThat(failedSaveAudit.getReason()).isEqualTo("IllegalStateException");
			} finally {
				MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
			}
		}
	}

	private static SettingsDto retentionDto(Object value) {
		SettingsDto dto = new SettingsDto();
		dto.setCategory("System");
		dto.setKey(AuditRetentionManager.SETTING_KEY);
		dto.setValue(value);
		return dto;
	}

	private static Document findTtlIndex(MongoTemplate mongo) {
		List<Document> indexes = mongo.getCollection(AuditRetentionManager.COLLECTION).listIndexes().into(new ArrayList<>());
		return indexes.stream()
				.filter(idx -> AuditRetentionManager.TTL_INDEX.equals(idx.getString("name")))
				.findFirst()
				.orElse(null);
	}

	private static long ttlSeconds(MongoTemplate mongo) {
		Document idx = findTtlIndex(mongo);
		assertThat(idx).as("UserLogs.last_updated_1 TTL index").isNotNull();
		return ((Number) idx.get("expireAfterSeconds")).longValue();
	}
}
