package com.tapdata.tm.init;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.IndexOptions;
import com.tapdata.tm.init.patches.AbsPatch;
import com.tapdata.tm.init.patches.daas.V4_25_3_AuditAndRecovery;
import com.tapdata.tm.init.patches.daas.V4_25_3_DashboardMetricsIndexes;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.utils.SpringContextHelper;
import com.tapdata.tm.v2.api.monitor.main.entity.ApiMetricsRaw;
import com.tapdata.tm.verison.repository.VersionRepository;
import com.tapdata.tm.verison.service.VersionService;
import io.tapdata.utils.AppType;
import io.tapdata.utils.UnitTestUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.MockedStatic;
import org.springframework.context.ApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;

/** L1：真实 MongoDB 验证 4.25-2/4.25-3 存量升级、用户配置保留与 executedPatches 防跳过/防重跑契约。 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
class PatchesRunnerIT {

    private static final String ADMIN_ROLE_OID = "5b9a0a383fcba02649524bf1";
    private static final PatchVersion TARGET_VERSION = PatchVersion.valueOf("4.25-5");
    private static final String AUDIT_RECOVERY_PATCH_ID = "java:" + V4_25_3_AuditAndRecovery.class.getName() + ":4.25-3";
    private static final String SCRIPT_4254_ID = "script:4.25-4.json";
    private static final String DASHBOARD_PATCH_ID = "java:" + V4_25_3_DashboardMetricsIndexes.class.getName() + ":4.25-5";
    private static final List<String> PATCH_TOUCHED_COLLECTIONS = List.of(
            "Version",
            "UserLogs",
            "AuditOperations",
            "Permission",
            "RoleMapping",
            "Settings",
            "AlarmInfo",
            "ConcurrentPatchAudit",
            MongoUtils.getCollectionName(ApiMetricsRaw.class),
            MeasurementEntity.COLLECTION_NAME
    );

    private static String mongoUri() {
        return MongoTestGate.requireMongoUri();
    }

    @Test
    @DisplayName("4.25-2 存量库升级到 4.25-5：自动补齐脱敏、导出权限、管理员授权、90天保留期及审计与仪表盘索引")
    void shouldRepairMissingAuditSeedAndIndexesWhenUpgradingFrom4_25_2() throws Exception {
        withIsolatedMongo((uri, defaultTemplate, obsTemplate) -> {
            ObjectId userLogId = new ObjectId();
            defaultTemplate.getCollection("Version").insertOne(new Document()
                    .append("type", "daas_script_version")
                    .append("version", "4.25-2"));
            defaultTemplate.getCollection("UserLogs").insertOne(new Document()
                    .append("_id", userLogId)
                    .append("parameter1", "/mcp?accessCode=synthetic-secret"));

            prepareDashboardCollections(defaultTemplate, obsTemplate);

            PatchesRunner runner = buildRunner(uri, defaultTemplate);
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                runner.run(null);
            }

            awaitIndex(obsTemplate, MeasurementEntity.COLLECTION_NAME, "idx_task_dashboard_dirty");
            awaitIndex(defaultTemplate, MongoUtils.getCollectionName(ApiMetricsRaw.class), "api_metrics_node_trend");

            // 1. Version 水位线与 executedPatches 精确落库
            Document versionDoc = defaultTemplate.getCollection("Version")
                    .find(new Document("type", "daas_script_version")).first();
            assertNotNull(versionDoc);
            assertEquals("4.25-5", versionDoc.getString("version"));
            List<String> executed = versionDoc.getList("executedPatches", String.class);
            assertNotNull(executed);
            assertTrue(executed.contains(AUDIT_RECOVERY_PATCH_ID));
            assertTrue(executed.contains(SCRIPT_4254_ID));
            assertTrue(executed.contains(DASHBOARD_PATCH_ID));

            // 2. V4_25_3_AuditAndRecovery 脱敏生效
            Document sanitizedLog = defaultTemplate.getCollection("UserLogs")
                    .find(new Document("_id", userLogId)).first();
            assertNotNull(sanitizedLog);
            assertEquals("/mcp?accessCode=***", sanitizedLog.getString("parameter1"));

            // 3. 4.25-4.json Permission / RoleMapping / Settings / Indexes 完整落库
            assertNotNull(defaultTemplate.getCollection("Permission")
                    .find(new Document("name", "v2_audit_log_export")).first());
            assertNotNull(defaultTemplate.getCollection("Permission")
                    .find(new Document("name", "v2_audit_log")).first());
            assertNotNull(defaultTemplate.getCollection("Permission")
                    .find(new Document("name", "v2_audit_log_list")).first());
            Document exportRoleMapping = defaultTemplate.getCollection("RoleMapping").find(new Document()
                    .append("principalId", "v2_audit_log_export")
                    .append("principalType", "PERMISSION")
                    .append("roleId", new ObjectId(ADMIN_ROLE_OID))).first();
            assertNotNull(exportRoleMapping);

            Document retentionSetting = defaultTemplate.getCollection("Settings")
                    .find(new Document("key", "audit.log.retention.days")).first();
            assertNotNull(retentionSetting);
            assertEquals(90, ((Number) retentionSetting.get("value")).intValue());
            assertEquals(0, ((Number) retentionSetting.get("last_update")).intValue());
            assertEquals("", retentionSetting.getString("last_update_by"));

            Set<String> userLogIndexes = indexNames(defaultTemplate, "UserLogs");
            assertTrue(userLogIndexes.containsAll(List.of(
                    "eventId_1", "operationId_1_timestamp_1", "type_1_timestamp_-1_eventId_-1")));
            assertTrue(indexNames(defaultTemplate, "AuditOperations").contains("createdAt_ttl"));
            assertTrue(indexNames(obsTemplate, MeasurementEntity.COLLECTION_NAME).contains("measurement_date_ttl"));
        });
    }

    @Test
    @DisplayName("4.25-3 存量库升级到 4.25-5：保留用户已修改的保留期设置与更新时间，同时补跑遗漏的 4.25-3 脱敏并补齐权限与索引")
    void shouldPreserveExistingRetentionSettingWhenUpgradingFrom4_25_3() throws Exception {
        withIsolatedMongo((uri, defaultTemplate, obsTemplate) -> {
            ObjectId unsanitizedLogId = new ObjectId();
            defaultTemplate.getCollection("Version").insertOne(new Document()
                    .append("type", "daas_script_version")
                    .append("version", "4.25-3"));
            defaultTemplate.getCollection("UserLogs").insertOne(new Document()
                    .append("_id", unsanitizedLogId)
                    .append("parameter1", "/mcp?accessCode=synthetic-4253-secret"));
            defaultTemplate.getCollection("Settings").insertOne(new Document()
                    .append("key", "audit.log.retention.days")
                    .append("category", "Log")
                    .append("value", 180)
                    .append("last_update", 1700000001234L)
                    .append("last_update_by", "admin-custom"));
            prepareDashboardCollections(defaultTemplate, obsTemplate);

            PatchesRunner runner = buildRunner(uri, defaultTemplate);
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                runner.run(null);
            }

            awaitIndex(obsTemplate, MeasurementEntity.COLLECTION_NAME, "idx_task_dashboard_dirty");

            assertEquals(1L, defaultTemplate.getCollection("Settings")
                    .countDocuments(new Document("key", "audit.log.retention.days")));
            Document setting = defaultTemplate.getCollection("Settings")
                    .find(new Document("key", "audit.log.retention.days")).first();
            assertNotNull(setting);
            assertEquals(180, ((Number) setting.get("value")).intValue());
            assertEquals(1700000001234L, ((Number) setting.get("last_update")).longValue());
            assertEquals("admin-custom", setting.getString("last_update_by"));
            Document sanitizedLog = defaultTemplate.getCollection("UserLogs")
                    .find(new Document("_id", unsanitizedLogId)).first();
            assertNotNull(sanitizedLog);
            assertEquals("/mcp?accessCode=***", sanitizedLog.getString("parameter1"));
            assertNotNull(defaultTemplate.getCollection("Permission")
                    .find(new Document("name", "v2_audit_log_export")).first());
            Document versionDoc = defaultTemplate.getCollection("Version")
                    .find(new Document("type", "daas_script_version")).first();
            assertNotNull(versionDoc);
            assertEquals("4.25-5", versionDoc.getString("version"));
            assertTrue(versionDoc.getList("executedPatches", String.class)
                    .containsAll(List.of(AUDIT_RECOVERY_PATCH_ID, SCRIPT_4254_ID, DASHBOARD_PATCH_ID)));
        });
    }

    @Test
    @DisplayName("已升级至 4.25-5 后重复启动不重跑，且同版本号新增补丁可精准补跑并写入 executedPatches")
    void shouldSkipAlreadyRecordedPatchesAndRunMissingSameVersionPatchOnRestart() throws Exception {
        withIsolatedMongo((uri, defaultTemplate, obsTemplate) -> {
            defaultTemplate.getCollection("Version").insertOne(new Document()
                    .append("type", "daas_script_version")
                    .append("version", "4.25-3"));
            prepareDashboardCollections(defaultTemplate, obsTemplate);

            PatchesRunner initialRunner = buildRunner(uri, defaultTemplate);
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                initialRunner.run(null);
            }
            awaitIndex(obsTemplate, MeasurementEntity.COLLECTION_NAME, "idx_task_dashboard_dirty");

            AtomicInteger legacyCount = new AtomicInteger();
            AtomicInteger concurrentCount = new AtomicInteger();
            String concurrentPatchId = "java:com.tapdata.tm.init.patches.daas.SimulatedConcurrent4255Patch:4.25-5";

            PatchesRunner restartNoopRunner = buildRunnerWithExtraPatch(
                    uri, defaultTemplate, legacyCount, concurrentCount, concurrentPatchId, false);
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                restartNoopRunner.run(null);
            }
            assertEquals(0, legacyCount.get());
            assertEquals(0, concurrentCount.get());

            PatchesRunner sameVersionNewPatchRunner = buildRunnerWithExtraPatch(
                    uri, defaultTemplate, legacyCount, concurrentCount, concurrentPatchId, true);
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                sameVersionNewPatchRunner.run(null);
            }
            assertEquals(0, legacyCount.get(), "Already recorded patches must not re-run");
            assertEquals(1, concurrentCount.get(), "Missing same-version patch must execute once");
            assertEquals(1L, defaultTemplate.getCollection("ConcurrentPatchAudit")
                    .countDocuments(new Document("marker", "concurrent-ok")));

            Document versionDoc = defaultTemplate.getCollection("Version")
                    .find(new Document("type", "daas_script_version")).first();
            assertNotNull(versionDoc);
            assertEquals("4.25-5", versionDoc.getString("version"));
            List<String> executed = versionDoc.getList("executedPatches", String.class);
            assertTrue(executed.containsAll(List.of(AUDIT_RECOVERY_PATCH_ID, SCRIPT_4254_ID, DASHBOARD_PATCH_ID, concurrentPatchId)));
        });
    }

    @Test
    @DisplayName("已有等价审计索引重跑 4.25-4.json 时不触发 dropIndexes 或重建索引")
    void shouldNotDropOrRecreateEquivalentAuditIndexesWhenUpgradingFrom4_25_3() throws Exception {
        withIsolatedMongo((uri, defaultTemplate, obsTemplate) -> {
            defaultTemplate.getCollection("Version").insertOne(new Document()
                    .append("type", "daas_script_version")
                    .append("version", "4.25-3"));
            defaultTemplate.getCollection("UserLogs").createIndex(
                    new Document("eventId", 1),
                    new IndexOptions().name("eventId_1").sparse(true));
            defaultTemplate.getCollection("UserLogs").createIndex(
                    new Document("operationId", 1).append("timestamp", 1),
                    new IndexOptions().name("operationId_1_timestamp_1").sparse(true));
            defaultTemplate.getCollection("UserLogs").createIndex(
                    new Document("type", 1).append("timestamp", -1).append("eventId", -1),
                    new IndexOptions().name("type_1_timestamp_-1_eventId_-1"));
            defaultTemplate.getCollection("AuditOperations").createIndex(
                    new Document("createdAt", 1),
                    new IndexOptions().name("createdAt_ttl").expireAfter(604800L, TimeUnit.SECONDS));
            prepareDashboardCollections(defaultTemplate, obsTemplate);

            List<String> executedCommands = runPatchesAndCaptureCommands(uri, defaultTemplate, obsTemplate);

            assertTrue(executedCommands.stream().noneMatch(cmd -> cmd.contains("dropIndexes")),
                    "Equivalent existing indexes must not be dropped: " + executedCommands);
            assertTrue(executedCommands.stream().noneMatch(cmd ->
                            cmd.contains("createIndexes") && (cmd.contains("\"UserLogs\"") || cmd.contains("\"AuditOperations\""))),
                    "Equivalent existing indexes must not be recreated: " + executedCommands);

            Set<String> userLogIndexes = indexNames(defaultTemplate, "UserLogs");
            assertTrue(userLogIndexes.containsAll(List.of(
                    "eventId_1", "operationId_1_timestamp_1", "type_1_timestamp_-1_eventId_-1")));
            Document ttlIndex = defaultTemplate.getCollection("AuditOperations").listIndexes().into(new ArrayList<>()).stream()
                    .filter(doc -> "createdAt_ttl".equals(doc.getString("name")))
                    .findFirst()
                    .orElse(null);
            assertNotNull(ttlIndex);
            assertEquals(604800L, ((Number) ttlIndex.get("expireAfterSeconds")).longValue());
            assertNotNull(defaultTemplate.getCollection("Permission")
                    .find(new Document("name", "v2_audit_log_export")).first());
            Document versionDoc = defaultTemplate.getCollection("Version")
                    .find(new Document("type", "daas_script_version")).first();
            assertNotNull(versionDoc);
            assertEquals("4.25-5", versionDoc.getString("version"));
            assertTrue(versionDoc.getList("executedPatches", String.class)
                    .containsAll(List.of(AUDIT_RECOVERY_PATCH_ID, SCRIPT_4254_ID)));
        });
    }

    @Test
    @DisplayName("存在同 key 不同名且不同选项的历史索引时，升级 4.25-4.json 保留旧索引且同批无冲突索引仍成功建成")
    void shouldPreserveConflictingSameKeyLegacyIndexesAndCreateRemainingIndexesWhenUpgradingFrom4_25_3() throws Exception {
        withIsolatedMongo((uri, defaultTemplate, obsTemplate) -> {
            defaultTemplate.getCollection("Version").insertOne(new Document()
                    .append("type", "daas_script_version")
                    .append("version", "4.25-3"));
            // 预置真正触发 MongoDB 85 (IndexOptionsConflict) 的同 key 异名历史索引：
            // UserLogs 上同为 sparse:true 但带 expireAfterSeconds=3600 的 eventId，以及 AuditOperations 上无 TTL 的 createdAt_1
            defaultTemplate.getCollection("UserLogs").createIndex(
                    new Document("eventId", 1),
                    new IndexOptions().name("eventId").sparse(true).expireAfter(3600L, TimeUnit.SECONDS));
            defaultTemplate.getCollection("AuditOperations").createIndex(
                    new Document("createdAt", 1),
                    new IndexOptions().name("createdAt_1"));
            prepareDashboardCollections(defaultTemplate, obsTemplate);

            List<String> executedCommands = runPatchesAndCaptureCommands(uri, defaultTemplate, obsTemplate);
            assertTrue(executedCommands.stream().noneMatch(cmd -> cmd.contains("dropIndexes")),
                    "Conflicting different-named existing indexes must not be dropped: " + executedCommands);
            assertTrue(executedCommands.stream()
                    .filter(cmd -> cmd.contains("createIndexes") && cmd.contains("\"UserLogs\""))
                    .count() >= 4, "Batch createIndexes hitting 85 should fall back to per-index execution");

            List<Document> userLogIndexDocs = defaultTemplate.getCollection("UserLogs").listIndexes().into(new ArrayList<>());
            Set<String> userLogIndexNames = userLogIndexDocs.stream().map(d -> d.getString("name")).collect(Collectors.toSet());
            assertTrue(userLogIndexNames.contains("eventId"), "Existing legacy index 'eventId' should be preserved");
            Document preservedEventId = userLogIndexDocs.stream()
                    .filter(d -> "eventId".equals(d.getString("name")))
                    .findFirst()
                    .orElse(null);
            assertNotNull(preservedEventId);
            assertNotNull(preservedEventId.get("expireAfterSeconds"), "Preserved legacy index TTL must remain unchanged");
            assertEquals(3600L, ((Number) preservedEventId.get("expireAfterSeconds")).longValue());
            assertEquals(Boolean.TRUE, preservedEventId.getBoolean("sparse"), "Preserved legacy index options must remain unchanged");
            assertFalse(userLogIndexNames.contains("eventId_1"), "Conflicting target index 'eventId_1' should be skipped");
            // 关键防连坐断言：与 eventId_1 同在一个 createIndexes 数组中的后两条无冲突索引必须真实建成
            assertTrue(userLogIndexNames.containsAll(List.of(
                    "operationId_1_timestamp_1", "type_1_timestamp_-1_eventId_-1")),
                    "Non-conflicting indexes in same batch must still be created: " + userLogIndexNames);

            List<Document> auditOpIndexDocs = defaultTemplate.getCollection("AuditOperations").listIndexes().into(new ArrayList<>());
            Set<String> auditOpIndexNames = auditOpIndexDocs.stream().map(d -> d.getString("name")).collect(Collectors.toSet());
            assertTrue(auditOpIndexNames.contains("createdAt_1"), "Existing legacy index 'createdAt_1' should be preserved");
            Document preservedCreatedAt = auditOpIndexDocs.stream()
                    .filter(d -> "createdAt_1".equals(d.getString("name")))
                    .findFirst()
                    .orElse(null);
            assertNotNull(preservedCreatedAt);
            assertNull(preservedCreatedAt.get("expireAfterSeconds"), "Preserved legacy index must keep original options");
            assertFalse(auditOpIndexNames.contains("createdAt_ttl"), "Conflicting target TTL index should be skipped");

            assertNotNull(defaultTemplate.getCollection("Permission")
                    .find(new Document("name", "v2_audit_log_export")).first());
            Document versionDoc = defaultTemplate.getCollection("Version")
                    .find(new Document("type", "daas_script_version")).first();
            assertNotNull(versionDoc);
            assertEquals("4.25-5", versionDoc.getString("version"));
            assertTrue(versionDoc.getList("executedPatches", String.class)
                    .containsAll(List.of(AUDIT_RECOVERY_PATCH_ID, SCRIPT_4254_ID)));
        });
    }

    private List<String> runPatchesAndCaptureCommands(
            String uri,
            MongoTemplate defaultTemplate,
            MongoTemplate obsTemplate) throws Exception {
        MongoTemplate spyTemplate = spy(defaultTemplate);
        List<String> executedCommands = new ArrayList<>();
        doAnswer(invocation -> {
            executedCommands.add(invocation.getArgument(0, String.class));
            return invocation.callRealMethod();
        }).when(spyTemplate).executeCommand(anyString());

        GenericApplicationContext spyContext = new GenericApplicationContext();
        ApplicationContext outerContext = SpringContextHelper.applicationContext;
        try {
            spyContext.registerBean("mongoTemplate", MongoTemplate.class, () -> spyTemplate);
            spyContext.registerBean("obsMongoTemplate", CompletableFuture.class,
                    () -> CompletableFuture.completedFuture(obsTemplate));
            spyContext.refresh();
            SpringContextHelper.applicationContext = spyContext;

            PatchesRunner runner = buildRunner(uri, spyTemplate);
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                runner.run(null);
            }
            awaitIndex(obsTemplate, MeasurementEntity.COLLECTION_NAME, "idx_task_dashboard_dirty");
        } finally {
            SpringContextHelper.applicationContext = outerContext;
            if (spyContext.isActive()) {
                spyContext.close();
            }
        }
        return executedCommands;
    }

    @Test
    @DisplayName("4.26-1 升级到 4.26-2：幂等写入 v2_cluster-management_operation 且仅默认授予内置 admin 角色")
    void shouldApplyAndReRun4_26_2ClusterOperationPatchIdempotently() throws Exception {
        String patch4261Id = "java:com.tapdata.tm.init.patches.daas.V4_26_1_OracleLogParserAgentProcessSync:4.26-1";
        withIsolatedMongo((uri, defaultTemplate, obsTemplate) -> {
            defaultTemplate.getCollection("Version").insertOne(new Document()
                    .append("type", "daas_script_version")
                    .append("version", "4.26-1")
                    .append("executedPatches", List.of(patch4261Id)));

            PatchesRunner runner = buildRunner(uri, defaultTemplate, PatchVersion.valueOf("4.26-2"));
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                runner.run(null);
            }

            Document versionDoc = defaultTemplate.getCollection("Version")
                    .find(new Document("type", "daas_script_version")).first();
            assertNotNull(versionDoc);
            assertEquals("4.26-2", versionDoc.getString("version"));
            List<String> executed = versionDoc.getList("executedPatches", String.class);
            assertNotNull(executed);
            assertTrue(executed.contains("script:4.26-2.json"));

            Document permFilter = new Document("name", "v2_cluster-management_operation");
            assertEquals(1L, defaultTemplate.getCollection("Permission").countDocuments(permFilter));
            Document perm = defaultTemplate.getCollection("Permission").find(permFilter).first();
            assertNotNull(perm);
            assertEquals("v2_cluster-management_menu", perm.getString("parentId"));
            assertEquals("enable", perm.getString("status"));

            Document mappingFilter = new Document("principalId", "v2_cluster-management_operation")
                    .append("principalType", "PERMISSION");
            assertEquals(1L, defaultTemplate.getCollection("RoleMapping").countDocuments(mappingFilter));
            Document adminMapping = defaultTemplate.getCollection("RoleMapping").find(mappingFilter).first();
            assertNotNull(adminMapping);
            assertEquals(new ObjectId(ADMIN_ROLE_OID), adminMapping.getObjectId("roleId"));

            // 模拟未记录 script:4.26-2.json 时重放 4.26-2.json，验证 upsert 幂等
            defaultTemplate.getCollection("Version").updateOne(
                    new Document("type", "daas_script_version"),
                    new Document("$set", new Document("version", "4.26-1").append("executedPatches", List.of(patch4261Id))));
            try (MockedStatic<InitLogMap> initLogMap = mockStatic(InitLogMap.class)) {
                initLogMap.when(() -> InitLogMap.complete(any())).then(invocation -> null);
                runner.run(null);
            }
            assertEquals(1L, defaultTemplate.getCollection("Permission").countDocuments(permFilter));
            assertEquals(1L, defaultTemplate.getCollection("RoleMapping").countDocuments(mappingFilter));
        });
    }

    private PatchesRunner buildRunner(String uri, MongoTemplate defaultTemplate) {
        return buildRunner(uri, defaultTemplate, TARGET_VERSION);
    }

    private PatchesRunner buildRunner(String uri, MongoTemplate defaultTemplate, PatchVersion targetVersion) {
        PatchesRunner runner = new PatchesRunner() {
            @Override
            protected PatchVersion getCurrentVersion(AppType appType) {
                return targetVersion;
            }
        };
        VersionRepository repository = new VersionRepository(defaultTemplate);
        VersionService versionService = new VersionService(repository);
        UnitTestUtils.injectField(PatchesRunner.class, runner, "versionService", versionService);
        UnitTestUtils.injectField(PatchesRunner.class, runner, "productList", Collections.singletonList("idaas"));
        UnitTestUtils.injectField(PatchesRunner.class, runner, "mongodbUri", uri);
        return runner;
    }

    private PatchesRunner buildRunnerWithExtraPatch(
            String uri,
            MongoTemplate defaultTemplate,
            AtomicInteger legacyCount,
            AtomicInteger concurrentCount,
            String concurrentPatchId,
            boolean includeConcurrentPatch) {
        PatchesRunner runner = new PatchesRunner() {
            @Override
            protected PatchVersion getCurrentVersion(AppType appType) {
                return TARGET_VERSION;
            }

            @Override
            protected List<IPatch> scanPatches(AppType appType, PatchVersion appVersion, PatchVersion softVersion, IPatchScanner... scanners) {
                List<IPatch> list = new ArrayList<>();
                PatchType daasType = new PatchType(AppType.DAAS, PatchTypeEnums.Script);
                list.add(new AbsPatch(daasType, PatchVersion.valueOf("4.25-3")) {
                    @Override
                    public String patchId() {
                        return AUDIT_RECOVERY_PATCH_ID;
                    }

                    @Override
                    public void run() {
                        legacyCount.incrementAndGet();
                    }
                });
                list.add(new AbsPatch(daasType, PatchVersion.valueOf("4.25-4")) {
                    @Override
                    public String patchId() {
                        return SCRIPT_4254_ID;
                    }

                    @Override
                    public void run() {
                        legacyCount.incrementAndGet();
                    }
                });
                list.add(new AbsPatch(daasType, PatchVersion.valueOf("4.25-5")) {
                    @Override
                    public String patchId() {
                        return DASHBOARD_PATCH_ID;
                    }

                    @Override
                    public void run() {
                        legacyCount.incrementAndGet();
                    }
                });
                if (includeConcurrentPatch) {
                    list.add(new AbsPatch(daasType, PatchVersion.valueOf("4.25-5")) {
                        @Override
                        public String patchId() {
                            return concurrentPatchId;
                        }

                        @Override
                        public void run() {
                            concurrentCount.incrementAndGet();
                            defaultTemplate.getCollection("ConcurrentPatchAudit")
                                    .insertOne(new Document("marker", "concurrent-ok"));
                        }
                    });
                }
                return list;
            }
        };
        VersionRepository repository = new VersionRepository(defaultTemplate);
        VersionService versionService = new VersionService(repository);
        UnitTestUtils.injectField(PatchesRunner.class, runner, "versionService", versionService);
        UnitTestUtils.injectField(PatchesRunner.class, runner, "productList", Collections.singletonList("idaas"));
        UnitTestUtils.injectField(PatchesRunner.class, runner, "mongodbUri", uri);
        return runner;
    }

    private void prepareDashboardCollections(MongoTemplate defaultTemplate, MongoTemplate obsTemplate) {
        String apiMetricsCollection = MongoUtils.getCollectionName(ApiMetricsRaw.class);
        if (!defaultTemplate.collectionExists(apiMetricsCollection)) {
            defaultTemplate.createCollection(apiMetricsCollection);
        }
        if (!obsTemplate.collectionExists(MeasurementEntity.COLLECTION_NAME)) {
            obsTemplate.createCollection(MeasurementEntity.COLLECTION_NAME);
        }
        obsTemplate.getCollection(MeasurementEntity.COLLECTION_NAME)
                .insertOne(new Document("date", new Date()).append("tags", new Document()).append("samples", List.of()));
        if (!indexNames(obsTemplate, MeasurementEntity.COLLECTION_NAME).contains("measurement_date_ttl")) {
            obsTemplate.getCollection(MeasurementEntity.COLLECTION_NAME)
                    .createIndex(new Document("date", -1), new IndexOptions()
                            .name("measurement_date_ttl")
                            .expireAfter(7L, TimeUnit.DAYS));
        }
    }

    private void awaitIndex(MongoTemplate template, String collection, String indexName) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (System.currentTimeMillis() < deadline) {
            if (indexNames(template, collection).contains(indexName)) {
                return;
            }
            Thread.sleep(100L);
        }
        throw new IllegalStateException("Index " + indexName + " on " + collection + " was not created within 15s");
    }

    private Set<String> indexNames(MongoTemplate template, String collection) {
        return template.getCollection(collection).listIndexes().into(new ArrayList<>()).stream()
                .map(doc -> doc.getString("name"))
                .collect(Collectors.toSet());
    }

    private void withIsolatedMongo(MongoCallback callback) throws Exception {
        String uri = mongoUri();
        boolean scopedLeaseMode = MongoTestGate.scopedDatabase(uri).isPresent();
        String defaultDb = MongoTestGate.resolveDatabaseName(uri, "tap13351_patches_def");
        String obsDb = MongoTestGate.resolveDatabaseName(uri, "tap13351_patches_obs");
        MongoClient client = MongoClients.create(uri);
        MongoTemplate defaultTemplate = new MongoTemplate(new SimpleMongoClientDatabaseFactory(client, defaultDb));
        MongoTemplate obsTemplate = new MongoTemplate(new SimpleMongoClientDatabaseFactory(client, obsDb));
        GenericApplicationContext applicationContext = new GenericApplicationContext();
        ApplicationContext previousContext = SpringContextHelper.applicationContext;
        Map<String, ScopedCollectionSnapshot> scopedSnapshots = null;
        Set<String> existingScopedCollections = null;
        Throwable failure = null;
        try {
            if (scopedLeaseMode) {
                existingScopedCollections = new LinkedHashSet<>(defaultTemplate.getCollectionNames());
                // 先完整只读快照所有受影响集合的文档与原有索引名，赋值后再统一清理，避免中途异常清空共享租约库
                scopedSnapshots = snapshotTouchedCollections(defaultTemplate, existingScopedCollections);
                clearTouchedCollections(defaultTemplate, scopedSnapshots.keySet());
            }
            applicationContext.registerBean("mongoTemplate", MongoTemplate.class, () -> defaultTemplate);
            applicationContext.registerBean("obsMongoTemplate", CompletableFuture.class,
                    () -> CompletableFuture.completedFuture(obsTemplate));
            applicationContext.refresh();
            SpringContextHelper.applicationContext = applicationContext;

            callback.run(uri, defaultTemplate, obsTemplate);
        } catch (Exception | Error e) {
            failure = e;
            throw e;
        } finally {
            SpringContextHelper.applicationContext = previousContext;
            failure = attemptCleanup(failure, () -> {
                if (applicationContext.isActive()) {
                    applicationContext.close();
                }
            });
            if (scopedLeaseMode) {
                Map<String, ScopedCollectionSnapshot> snapshotsToRestore = scopedSnapshots;
                Set<String> preExisting = existingScopedCollections;
                failure = attemptCleanup(failure, () ->
                        restoreTouchedCollections(defaultTemplate, preExisting, snapshotsToRestore));
            } else {
                failure = attemptCleanup(failure, () -> client.getDatabase(defaultDb).drop());
                if (!obsDb.equals(defaultDb)) {
                    failure = attemptCleanup(failure, () -> client.getDatabase(obsDb).drop());
                }
            }
            failure = attemptCleanup(failure, client::close);
            if (failure instanceof Exception exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
        }
    }

    private Map<String, ScopedCollectionSnapshot> snapshotTouchedCollections(
            MongoTemplate template,
            Set<String> existingCollections) {
        Map<String, ScopedCollectionSnapshot> snapshots = new LinkedHashMap<>();
        for (String collection : PATCH_TOUCHED_COLLECTIONS) {
            if (existingCollections.contains(collection)) {
                List<Document> docs = template.getCollection(collection).find().into(new ArrayList<>());
                Set<String> preIndexes = indexNames(template, collection);
                snapshots.put(collection, new ScopedCollectionSnapshot(docs, preIndexes));
            }
        }
        return snapshots;
    }

    private void clearTouchedCollections(MongoTemplate template, Set<String> snapshottedCollections) {
        for (String collection : snapshottedCollections) {
            template.getCollection(collection).deleteMany(new Document());
        }
    }

    private void restoreTouchedCollections(
            MongoTemplate template,
            Set<String> preExistingCollections,
            Map<String, ScopedCollectionSnapshot> snapshots) {
        if (preExistingCollections == null) {
            return;
        }
        for (String collection : PATCH_TOUCHED_COLLECTIONS) {
            if (!template.collectionExists(collection)) {
                continue;
            }
            if (preExistingCollections.contains(collection)) {
                if (snapshots == null || !snapshots.containsKey(collection)) {
                    continue;
                }
                ScopedCollectionSnapshot snapshot = snapshots.get(collection);
                template.getCollection(collection).deleteMany(new Document());
                if (snapshot.docs() != null && !snapshot.docs().isEmpty()) {
                    template.getCollection(collection).insertMany(snapshot.docs());
                }
                Set<String> preIndexes = snapshot.indexNames() == null ? Set.of() : snapshot.indexNames();
                for (String currentIndex : indexNames(template, collection)) {
                    if (!"_id_".equals(currentIndex) && !preIndexes.contains(currentIndex)) {
                        template.getCollection(collection).dropIndex(currentIndex);
                    }
                }
            } else {
                template.dropCollection(collection);
            }
        }
    }

    private record ScopedCollectionSnapshot(List<Document> docs, Set<String> indexNames) {
    }

    private Throwable attemptCleanup(Throwable failure, Runnable cleanup) {
        try {
            cleanup.run();
        } catch (RuntimeException | Error cleanupFailure) {
            if (failure == null) {
                return cleanupFailure;
            }
            if (failure != cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
        return failure;
    }

    @FunctionalInterface
    private interface MongoCallback {
        void run(String uri, MongoTemplate defaultTemplate, MongoTemplate obsTemplate) throws Exception;
    }
}
