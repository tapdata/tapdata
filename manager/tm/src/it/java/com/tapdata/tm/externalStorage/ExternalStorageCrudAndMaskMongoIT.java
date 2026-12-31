package com.tapdata.tm.externalStorage;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.externalStorage.controller.ExternalStorageController;
import com.tapdata.tm.externalStorage.service.ExternalStorageServiceImpl;
import com.tapdata.tm.init.PatchType;
import com.tapdata.tm.init.PatchTypeEnums;
import com.tapdata.tm.init.PatchVersion;
import io.tapdata.utils.AppType;
import com.tapdata.tm.init.patches.daas.V4_17_1_ExternalStorage_SSL;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.utils.AES256Util;
import com.tapdata.tm.utils.MessageUtil;
import com.tapdata.tm.utils.SpringContextHelper;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.math.BigInteger;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

import static com.tapdata.tm.externalStorage.Stage8BTm09Support.assertHttpOk;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.encodeQuery;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.extractErrorCode;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.findExternalStorageDoc;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.overrideControllerPermissionService;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.parseJson;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.restoreCollection;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.seedRawExternalStorage;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.shortTag;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.snapshotCollection;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.toJson;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@Tag("tm-l1")
@DisplayName("TM-09.1 外存 CRUD、默认唯一性、引用禁删与敏感凭据防串写（L1 真 Mongo）")
class ExternalStorageCrudAndMaskMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private ExternalStorageController externalStorageController;

    @Autowired
    private ExternalStorageServiceImpl externalStorageService;

    @Autowired
    private TaskServiceImpl taskService;

    private MultiTenantAuthFixture.Identity adminId;
    private List<Document> storageSnapshot;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        storageSnapshot = snapshotCollection(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE);
        adminId = auth.admin("tm091-" + shortTag());
        seed.seedUserPermissions(adminId.user(), DataPermissionEnumsName.V2_EXTERNAL_STORAGE_MENU);
    }

    @AfterEach
    void tearDown() {
        restoreCollection(mongoTemplate, TmTestData.COLL_EXTERNAL_STORAGE, storageSnapshot);
    }

    @Test
    @DisplayName("TM-10-01 外存 CRUD（MongoDB/RocksDB/Memory）、继承 Launcher SSL 默认配置与默认唯一性")
    void tm10_01_shouldSupportCrudDefaultUniquenessAndLauncherSslInheritance() throws Exception {
        String mongoName = seed.uniqueName("es-mongo");
        String rocksName = seed.uniqueName("es-rocks");
        String memName = seed.uniqueName("es-mem");
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteMany(new Document());

        HttpResponse<String> mongoResp = httpPostJson("/api/ExternalStorage", toJson(Map.of(
                "name", mongoName,
                "type", "mongodb",
                "uri", "mongodb://u1:secret1@127.0.0.1:27017/es_db",
                "ttlDay", 7,
                "defaultStorage", true
        )), adminId.bearerHeaders());
        JsonNode mongoData = assertHttpOk(mongoResp, "创建 MongoDB 外存");
        String mongoId = mongoData.path("id").asText();

        HttpResponse<String> rocksResp = httpPostJson("/api/ExternalStorage", toJson(Map.of(
                "name", rocksName,
                "type", "rocksdb",
                "uri", "/tmp/it-rocks-" + shortTag(),
                "ttlDay", 5,
                "defaultStorage", true
        )), adminId.bearerHeaders());
        JsonNode rocksData = assertHttpOk(rocksResp, "创建 RocksDB 外存");
        String rocksId = rocksData.path("id").asText();

        HttpResponse<String> memResp = httpPostJson("/api/ExternalStorage", toJson(Map.of(
                "name", memName,
                "type", "memory",
                "ttlDay", 2,
                "defaultStorage", false
        )), adminId.bearerHeaders());
        JsonNode memData = assertHttpOk(memResp, "创建 Memory 外存");
        String memId = memData.path("id").asText();

        assertAll("三类外存落库且默认唯一性生效",
                () -> assertEquals("ready", rocksData.path("status").asText()),
                () -> assertEquals("ready", memData.path("status").asText()),
                () -> assertEquals(1L, mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                        .countDocuments(new Document("defaultStorage", true))),
                () -> assertFalse(findExternalStorageDoc(mongoTemplate, mongoId).getBoolean("defaultStorage", false)),
                () -> assertTrue(findExternalStorageDoc(mongoTemplate, rocksId).getBoolean("defaultStorage", false)));

        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .deleteMany(new Document("name", "Tapdata MongoDB External Storage"));
        Document launcherDoc = new Document("_id", new ObjectId())
                .append("name", "Tapdata MongoDB External Storage")
                .append("type", "mongodb")
                .append("uri", "mongodb://launcher:pass@127.0.0.1:27017/tapdata")
                .append("canEdit", false)
                .append("canDelete", false)
                .append("defaultStorage", false);
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).insertOne(launcherDoc);

        Path tempDir = Files.createTempDirectory("tm091-ssl-");
        try {
            KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
            kpg.initialize(2048);
            KeyPair kp = kpg.generateKeyPair();
            Date notBefore = new Date(System.currentTimeMillis() - 3600_000L);
            Date notAfter = new Date(System.currentTimeMillis() + 3600_000L * 24);
            X500Name dn = new X500Name("CN=tm091-it");
            JcaX509v3CertificateBuilder certBuilder = new JcaX509v3CertificateBuilder(
                    dn, BigInteger.ONE, notBefore, notAfter, dn, kp.getPublic());
            ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA").build(kp.getPrivate());
            X509Certificate cert = new JcaX509CertificateConverter().getCertificate(certBuilder.build(signer));
            String caPem = "-----BEGIN CERTIFICATE-----\n"
                    + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.UTF_8)).encodeToString(cert.getEncoded())
                    + "\n-----END CERTIFICATE-----\n";
            String keyPem = "-----BEGIN PRIVATE KEY-----\n"
                    + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.UTF_8)).encodeToString(kp.getPrivate().getEncoded())
                    + "\n-----END PRIVATE KEY-----\n";
            Path caFile = tempDir.resolve("ca.pem");
            Path keyFile = tempDir.resolve("client.key");
            Files.writeString(caFile, caPem, StandardCharsets.UTF_8);
            Files.writeString(keyFile, keyPem, StandardCharsets.UTF_8);

            MockEnvironment mockEnv = new MockEnvironment()
                    .withProperty("spring.data.mongodb.ssl", "true")
                    .withProperty("spring.data.mongodb.caPath", caFile.toString())
                    .withProperty("spring.data.mongodb.keyPath", keyFile.toString())
                    .withProperty("spring.data.mongodb.sslPass", "launcher-ssl-pass");
            ApplicationContext origCtx = SpringContextHelper.applicationContext;
            ApplicationContext spyCtx = mock(ApplicationContext.class);
            when(spyCtx.getBean(Environment.class)).thenReturn(mockEnv);
            when(spyCtx.getBean(ExternalStorageServiceImpl.class)).thenReturn(externalStorageService);
            when(spyCtx.getBean(com.tapdata.tm.externalStorage.service.ExternalStorageService.class))
                    .thenReturn(externalStorageService);
            SpringContextHelper.applicationContext = spyCtx;
            try {
                new V4_17_1_ExternalStorage_SSL(new PatchType(AppType.DAAS, PatchTypeEnums.Script), PatchVersion.valueOf("4.17-1")).run();
            } finally {
                SpringContextHelper.applicationContext = origCtx;
            }
            Document updatedLauncher = findExternalStorageDoc(mongoTemplate, launcherDoc.getObjectId("_id").toHexString());
            assertAll("默认 Mongo 外存继承 Launcher SSL 配置",
                    () -> assertTrue(updatedLauncher.getBoolean("ssl", false)),
                    () -> assertTrue(updatedLauncher.getBoolean("sslValidate", false)),
                    () -> assertEquals("launcher-ssl-pass", updatedLauncher.getString("sslPass")),
                    () -> assertEquals("ca.pem", updatedLauncher.get("attrs", Document.class).getString("sslCAFile")),
                    () -> assertEquals("client.key", updatedLauncher.get("attrs", Document.class).getString("sslKeyFile")));
        } finally {
            Files.deleteIfExists(tempDir.resolve("ca.pem"));
            Files.deleteIfExists(tempDir.resolve("client.key"));
            Files.deleteIfExists(tempDir);
        }

        assertHttpOk(httpPatchJson("/api/ExternalStorage/" + memId,
                toJson(Map.of("id", memId, "name", memName + "-upd", "type", "memory", "ttlDay", 9)),
                adminId.bearerHeaders()), "更新 Memory 外存");
        assertEquals(9, findExternalStorageDoc(mongoTemplate, memId).getInteger("ttlDay"));
        assertHttpOk(httpRequest("DELETE", "/api/ExternalStorage/" + memId, null, adminId.bearerHeaders()), "删除 Memory 外存");
        assertNull(findExternalStorageDoc(mongoTemplate, memId));
    }

    @Test
    @DisplayName("TM-10-02 外存被挖掘/缓存/合并引用禁删，解除引用后允许删除")
    void tm10_02_shouldBlockDeleteWhenReferencedAndAllowAfterRelease() {
        ObjectId storageId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-ref"))
                .append("type", "rocksdb")
                .append("uri", "/tmp/ref-" + shortTag())
                .append("canDelete", true)
                .append("defaultStorage", false)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        String sid = storageId.toHexString();

        ObjectId logTaskId = seedTaskWithStorageRef(seed.uniqueName("log-ref"), TaskDto.STATUS_RUNNING, false, null, sid);
        ObjectId cacheTaskId = seedTaskWithStorageRef(seed.uniqueName("cache-ref"), TaskDto.STATUS_EDIT, false, sid, null);
        ObjectId mergeTaskId = seedTaskWithStorageRef(seed.uniqueName("merge-ref"), TaskDto.STATUS_STOP, false, sid, null);

        JsonNode usingBefore = assertHttpOk(httpGet("/api/ExternalStorage/" + sid + "/usingTask", adminId.bearerHeaders()),
                "查询引用任务清单");
        assertEquals(3, usingBefore.size());

        HttpResponse<String> blockedDelete = httpRequest("DELETE", "/api/ExternalStorage/" + sid, null, adminId.bearerHeaders());
        assertEquals("External.Storage.Cannot.Delete", extractErrorCode(blockedDelete));
        assertNotNull(findExternalStorageDoc(mongoTemplate, sid));

        mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteMany(new Document("_id",
                new Document("$in", List.of(logTaskId, cacheTaskId, mergeTaskId))));

        assertHttpOk(httpRequest("DELETE", "/api/ExternalStorage/" + sid, null, adminId.bearerHeaders()), "解除引用后删除");
        assertNull(findExternalStorageDoc(mongoTemplate, sid));
    }

    @Test
    @DisplayName("TM-10-04 切换默认外存 A→B 并删除 A 后 default 符号解析至 B")
    void tm10_04_shouldResolveDefaultToNewStorageAfterDeletingOldDefault() {
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteMany(new Document());
        ObjectId idA = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-def-a"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/dbA"))
                .append("canDelete", true)
                .append("defaultStorage", true)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        ObjectId idB = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-def-b"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/dbB"))
                .append("canDelete", true)
                .append("defaultStorage", false)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));

        assertHttpOk(httpPatchJson("/api/ExternalStorage/" + idB.toHexString() + "/default", "{}", adminId.bearerHeaders()),
                "切换默认 A->B");
        assertHttpOk(httpRequest("DELETE", "/api/ExternalStorage/" + idA.toHexString(), null, adminId.bearerHeaders()),
                "删除旧默认 A");

        String resolvedByImport = ReflectionTestUtils.invokeMethod(taskService, "getExternalStorageId", "default", null);
        ExternalStorageDto resolvedShareCache = ReflectionTestUtils.invokeMethod(taskService, "resolveShareCacheStorage", "default");
        assertAll("default 解析至 B",
                () -> assertEquals(idB.toHexString(), resolvedByImport),
                () -> assertNotNull(resolvedShareCache),
                () -> assertEquals(idB, resolvedShareCache.getId()));
    }

    @Test
    @DisplayName("TM-09.1-01 外存保存前置校验矩阵与 ttlDay<=0 回落默认值 3")
    void tm09_1_01_shouldValidateBeforeSaveAndFallbackDefaultTtlDay() {
        String existingName = seed.uniqueName("es-dup");
        seedRawExternalStorage(seed, new Document()
                .append("name", existingName)
                .append("type", "memory")
                .append("canDelete", true)
                .append("defaultStorage", false));

        assertEquals("External.Storage.Name.Blank", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of("name", "  ", "type", "memory")), adminId.bearerHeaders())));
        assertEquals("External.Storage.Name.Exists", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of("name", existingName, "type", "memory")), adminId.bearerHeaders())));
        assertEquals("External.Storage.Type.Blank", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of("name", seed.uniqueName("es-tblank"), "type", "")), adminId.bearerHeaders())));
        assertEquals("External.Storage.Type.Invalid", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of("name", seed.uniqueName("es-tinv"), "type", "redis")), adminId.bearerHeaders())));
        assertEquals("External.Storage.MongoDB.Uri.Blank", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of("name", seed.uniqueName("es-muriblank"), "type", "mongodb")), adminId.bearerHeaders())));
        assertEquals("External.Storage.MongoDB.Database.Blank", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of(
                        "name", seed.uniqueName("es-mudbblank"),
                        "type", "mongodb",
                        "uri", "mongodb://127.0.0.1:27017")), adminId.bearerHeaders())));
        assertEquals("External.Storage.RocksDB.Path.Blank", extractErrorCode(
                httpPostJson("/api/ExternalStorage", toJson(Map.of("name", seed.uniqueName("es-rblank"), "type", "rocksdb")), adminId.bearerHeaders())));

        String ttlNullId = assertHttpOk(httpPostJson("/api/ExternalStorage",
                toJson(Map.of("name", seed.uniqueName("es-ttlnull"), "type", "memory")),
                adminId.bearerHeaders()), "ttlDay=null").path("id").asText();
        String ttlZeroId = assertHttpOk(httpPostJson("/api/ExternalStorage",
                toJson(Map.of("name", seed.uniqueName("es-ttlzero"), "type", "memory", "ttlDay", 0)),
                adminId.bearerHeaders()), "ttlDay=0").path("id").asText();
        String ttlNegId = assertHttpOk(httpPostJson("/api/ExternalStorage",
                toJson(Map.of("name", seed.uniqueName("es-ttlneg"), "type", "memory", "ttlDay", -5)),
                adminId.bearerHeaders()), "ttlDay=-5").path("id").asText();

        assertAll("ttlDay 回落 DEFAULT_TTL_DAY=3",
                () -> assertEquals(ExternalStorageServiceImpl.DEFAULT_TTL_DAY,
                        findExternalStorageDoc(mongoTemplate, ttlNullId).getInteger("ttlDay")),
                () -> assertEquals(ExternalStorageServiceImpl.DEFAULT_TTL_DAY,
                        findExternalStorageDoc(mongoTemplate, ttlZeroId).getInteger("ttlDay")),
                () -> assertEquals(ExternalStorageServiceImpl.DEFAULT_TTL_DAY,
                        findExternalStorageDoc(mongoTemplate, ttlNegId).getInteger("ttlDay")));
    }

    @Test
    @DisplayName("TM-09.1-02 写接口菜单权限拦截、Cloud 放行及列表合并 init 就绪记录与补填 createAt")
    void tm09_1_02_shouldCheckMenuPermissionAndMergeInitReadyRecords() throws Exception {
        PermissionService denyPerm = mock(PermissionService.class);
        when(denyPerm.checkCurrentUserHasPermission(eq(DataPermissionEnumsName.V2_EXTERNAL_STORAGE_MENU), anyString()))
                .thenReturn(false);
        String dummyId = new ObjectId().toHexString();
        try (AutoCloseable ignored = overrideControllerPermissionService(externalStorageController, denyPerm)) {
            assertEquals("NotAuthorized", extractErrorCode(httpPostJson("/api/ExternalStorage",
                    toJson(Map.of("name", seed.uniqueName("es-noauth"), "type", "memory")), adminId.bearerHeaders())));
            assertEquals("NotAuthorized", extractErrorCode(httpPatchJson("/api/ExternalStorage",
                    toJson(Map.of("id", dummyId, "name", "x", "type", "memory")), adminId.bearerHeaders())));
            assertEquals("NotAuthorized", extractErrorCode(httpPatchJson("/api/ExternalStorage/" + dummyId,
                    toJson(Map.of("name", "x", "type", "memory")), adminId.bearerHeaders())));

            seed.forceBuildProfile("DFS");
            String cloudName = seed.uniqueName("es-cloud-ok");
            JsonNode cloudSaved = assertHttpOk(httpPostJson("/api/ExternalStorage",
                    toJson(Map.of("name", cloudName, "type", "memory")), adminId.bearerHeaders()), "Cloud 模式放行");
            assertEquals(cloudName, cloudSaved.path("name").asText());
        } finally {
            seed.forceBuildProfile("DAAS");
        }

        String initReadyName = seed.uniqueName("es-init-ready");
        String initPendingName = seed.uniqueName("es-init-pending");
        ObjectId initReadyId = seedRawExternalStorage(seed, new Document()
                .append("name", initReadyName)
                .append("type", "memory")
                .append("init", true)
                .append("status", "ready")
                .append("customId", "other-tenant-" + shortTag())
                .append("user_id", "other-user-" + shortTag()));
        seedRawExternalStorage(seed, new Document()
                .append("name", initPendingName)
                .append("type", "memory")
                .append("init", true)
                .append("status", "testing")
                .append("customId", "other-tenant-" + shortTag())
                .append("user_id", "other-user-" + shortTag()));

        seed.forceBuildProfile("DFS");
        try {
            for (String endpoint : List.of("/api/ExternalStorage", "/api/ExternalStorage/list")) {
                JsonNode page = assertHttpOk(httpGet(endpoint, adminId.bearerHeaders()), "Cloud 查询 " + endpoint);
                long readyMatchCount = page.path("items").findValuesAsText("name").stream()
                        .filter(initReadyName::equals)
                        .count();
                assertEquals(1L, readyMatchCount, endpoint + " 应按名称去重合并 init+ready 记录");
                assertFalse(page.path("items").findValuesAsText("name").contains(initPendingName),
                        endpoint + " 不应合并非 ready 的 init 记录");
                for (JsonNode item : page.path("items")) {
                    if (initReadyId.toHexString().equals(item.path("id").asText())) {
                        assertFalse(item.path("createTime").isMissingNode() || item.path("createTime").isNull(),
                                endpoint + " 缺失 createAt 应由 ObjectId 时间戳补填");
                    }
                }
            }
            String nonEmptyWhere = encodeQuery(toJson(Map.of("where", Map.of("type", "rocksdb"))));
            JsonNode cloudFiltered = assertHttpOk(httpGet("/api/ExternalStorage?filter=" + nonEmptyWhere,
                    adminId.bearerHeaders()), "Cloud 非空 where 仍合并 init+ready");
            assertEquals(1L, cloudFiltered.path("items").findValuesAsText("name").stream()
                    .filter(initReadyName::equals).count(), "Cloud 非空 where 下仍应合并 init+ready 记录");
        } finally {
            seed.forceBuildProfile("DAAS");
        }
        JsonNode daasPage = assertHttpOk(httpGet("/api/ExternalStorage", adminId.bearerHeaders()), "DAAS 查询");
        assertEquals(1L, daasPage.path("items").findValuesAsText("name").stream()
                .filter(initReadyName::equals).count(), "DAAS 列表应精确合并 1 条 init+ready 记录");
    }

    @Test
    @DisplayName("TM-09.1-03 canDelete=false 禁删、删除默认重选优先级与切默认不存在 ID 风险探测")
    void tm09_1_03_shouldRespectCanDeleteReelectDefaultAndExposeNonAtomicDefaultDefect() {
        ObjectId undeletableId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-nodelete"))
                .append("type", "memory")
                .append("canDelete", false)
                .append("defaultStorage", false));
        assertTrue(externalStorageService.deleteById(undeletableId, adminId.user()));
        assertNotNull(findExternalStorageDoc(mongoTemplate, undeletableId.toHexString()));

        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteMany(new Document());
        ObjectId mongoDefId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-mdef"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/db"))
                .append("canDelete", true)
                .append("defaultStorage", true)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        ObjectId memId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-mem-cand"))
                .append("type", "memory")
                .append("canDelete", true)
                .append("defaultStorage", false)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        ObjectId rocksId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-rocks-cand"))
                .append("type", "rocksdb")
                .append("uri", "/tmp/cand-" + shortTag())
                .append("canDelete", true)
                .append("defaultStorage", false)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));

        assertTrue(externalStorageService.deleteById(mongoDefId, adminId.user()));
        assertAll("同时存在 memory 与 rocksdb 时优先推举 rocksdb",
                () -> assertTrue(findExternalStorageDoc(mongoTemplate, rocksId.toHexString()).getBoolean("defaultStorage", false)),
                () -> assertFalse(findExternalStorageDoc(mongoTemplate, memId.toHexString()).getBoolean("defaultStorage", false)));

        assertTrue(externalStorageService.deleteById(rocksId, adminId.user()));
        assertTrue(findExternalStorageDoc(mongoTemplate, memId.toHexString()).getBoolean("defaultStorage", false),
                "仅剩 memory 时兜底置为默认");

        String missingId = new ObjectId().toHexString();
        assertHttpOk(httpPatchJson("/api/ExternalStorage/" + missingId + "/default", "{}", adminId.bearerHeaders()),
                "传入不存在 ID 切默认");
        long defaultCount = mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE)
                .countDocuments(new Document("defaultStorage", true));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#47/TM-DEF-137",
                "ExternalStorageController#defaultExternalStorage:L314-315 无存在性校验且非事务，传入不存在 id 时先清旧默认导致全局无默认",
                "expected: <1> but was: <0>",
                () -> assertEquals(1L, defaultCount, "全局应保留 1 条 defaultStorage=true 记录，实际=" + defaultCount));
    }

    @Test
    @DisplayName("TM-09.1-04 findUsingTasks 过滤软删/删除中任务与禁删错误参数拼接")
    void tm09_1_04_shouldFilterDeletedOrDeletingTasksAndFormatCannotDeleteError() {
        ObjectId storageId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-using"))
                .append("type", "rocksdb")
                .append("uri", "/tmp/using-" + shortTag())
                .append("canDelete", true)
                .append("defaultStorage", false)
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        String sid = storageId.toHexString();

        seedTaskWithStorageRef(seed.uniqueName("t-deleting"), TaskDto.STATUS_DELETING, false, sid, null);
        seedTaskWithStorageRef(seed.uniqueName("t-del-fail"), TaskDto.STATUS_DELETE_FAILED, false, null, sid);
        seedTaskWithStorageRef(seed.uniqueName("t-soft-del"), TaskDto.STATUS_RUNNING, true, sid, null);

        JsonNode emptyUsing = assertHttpOk(httpGet("/api/ExternalStorage/" + sid + "/usingTask", adminId.bearerHeaders()),
                "仅软删/删除中任务时引用应为空");
        assertTrue(emptyUsing.isNull() || emptyUsing.isEmpty());

        String activeName1 = seed.uniqueName("t-active-1");
        String activeName2 = seed.uniqueName("t-active-2");
        ObjectId a1 = seedTaskWithStorageRef(activeName1, TaskDto.STATUS_RUNNING, false, sid, null);
        ObjectId a2 = seedTaskWithStorageRef(activeName2, TaskDto.STATUS_EDIT, false, null, sid);

        JsonNode usingActive = assertHttpOk(httpGet("/api/ExternalStorage/" + sid + "/usingTask", adminId.bearerHeaders()),
                "查询活跃引用任务");
        assertEquals(2, usingActive.size());

        BizException deleteEx = assertThrows(BizException.class, () -> externalStorageController.delete(sid));
        assertAll("禁删错误码及参数拼接",
                () -> assertEquals("External.Storage.Cannot.Delete", deleteEx.getErrorCode()),
                () -> assertEquals(2, deleteEx.getArgs()[0]),
                () -> {
                    String joined = String.valueOf(deleteEx.getArgs()[1]);
                    assertTrue(joined.contains(activeName1) && joined.contains(activeName2) && joined.contains(","),
                            "应包含逗号拼接的任务名: " + joined);
                });

        mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteMany(new Document("_id", new Document("$in", List.of(a1, a2))));
        assertHttpOk(httpRequest("DELETE", "/api/ExternalStorage/" + sid, null, adminId.bearerHeaders()),
                "仅剩软删/删除中任务时允许删除");
        assertNull(findExternalStorageDoc(mongoTemplate, sid));
    }

    @Test
    @DisplayName("TM-09.1-05 带掩码批量更新防串写校验与 set/update 缺 $set 请求体校验")
    void tm09_1_05_shouldPreventCrossWriteOnMaskedBulkUpdateAndValidateSetBody() {
        String batchTag = "mask-" + shortTag();
        String plain1 = "mongodb://u1:pOneSecret@127.0.0.1:27017/db1";
        String plain2 = "mongodb://u2:pTwoSecret@127.0.0.1:27017/db2";
        ObjectId id1 = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName(batchTag + "-1"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode(plain1))
                .append("accessToken", "tok-one")
                .append("attrs", new Document("batch", batchTag))
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        ObjectId id2 = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName(batchTag + "-2"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode(plain2))
                .append("accessToken", "tok-two")
                .append("attrs", new Document("batch", batchTag))
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));

        String whereMulti = encodeQuery(toJson(Map.of("attrs.batch", batchTag)));
        String whereZero = encodeQuery(toJson(Map.of("attrs.batch", "not-exist-" + shortTag())));
        String whereOne = encodeQuery(toJson(Map.of("_id", id1.toHexString())));

        String maskedDtoJson = toJson(Map.of(
                "type", "mongodb",
                "uri", "mongodb://u1:******@127.0.0.1:27017/db1",
                "accessToken", "******"));
        String maskedSetJson = toJson(Map.of("$set", Map.of(
                "type", "mongodb",
                "uri", "mongodb://u1:******@127.0.0.1:27017/db1_new",
                "accessToken", "******")));

        assertAll("0 条或 >=2 条命中掩码更新均拒",
                () -> assertEquals("External.Storage.Mask.Restore.Multi", extractErrorCode(
                        httpPostJson("/api/ExternalStorage/update?where=" + whereMulti, maskedDtoJson, adminId.bearerHeaders()))),
                () -> assertEquals("External.Storage.Mask.Restore.Multi", extractErrorCode(
                        httpPostJson("/api/ExternalStorage/update?where=" + whereZero, maskedDtoJson, adminId.bearerHeaders()))),
                () -> assertEquals("External.Storage.Mask.Restore.Multi", extractErrorCode(
                        httpPostJson("/api/ExternalStorage/set/update?where=" + whereMulti, maskedSetJson, adminId.bearerHeaders()))),
                () -> assertEquals("External.Storage.Mask.Restore.Multi", extractErrorCode(
                        httpPostJson("/api/ExternalStorage/set/update?where=" + whereZero, maskedSetJson, adminId.bearerHeaders()))),
                () -> assertEquals("External.Storage.Mask.Restore.Multi", extractErrorCode(
                        httpPostJson("/api/ExternalStorage/upsertWithWhere?where=" + whereMulti, maskedDtoJson, adminId.bearerHeaders()))),
                () -> assertEquals("External.Storage.Mask.Restore.Multi", extractErrorCode(
                        httpPostJson("/api/ExternalStorage/upsertWithWhere?where=" + whereZero, maskedDtoJson, adminId.bearerHeaders()))));

        assertEquals(plain1, AES256Util.Aes256Decode(findExternalStorageDoc(mongoTemplate, id1.toHexString()).getString("uri")));
        assertEquals(plain2, AES256Util.Aes256Decode(findExternalStorageDoc(mongoTemplate, id2.toHexString()).getString("uri")));
        assertEquals("tok-two", findExternalStorageDoc(mongoTemplate, id2.toHexString()).getString("accessToken"));

        assertHttpOk(httpPostJson("/api/ExternalStorage/set/update?where=" + whereOne, maskedSetJson, adminId.bearerHeaders()),
                "精确命中 1 条还原凭据并重加密落库");
        Document updated1 = findExternalStorageDoc(mongoTemplate, id1.toHexString());
        assertAll("命中 1 条后密文落库且原密码保留",
                () -> assertFalse(updated1.getString("uri").contains("pOneSecret")),
                () -> assertEquals("mongodb://u1:pOneSecret@127.0.0.1:27017/db1_new", AES256Util.Aes256Decode(updated1.getString("uri"))),
                () -> assertEquals("tok-one", updated1.getString("accessToken")));

        HttpResponse<String> badSetBody = httpPostJson("/api/ExternalStorage/set/update?where=" + whereOne,
                toJson(Map.of("name", "no-set")), adminId.bearerHeaders());
        assertNotEquals("ok", parseJson(badSetBody.body()).path("code").asText());
        assertTrue(badSetBody.body().contains("$set") || badSetBody.body().contains("SystemError"),
                "缺 $set 应返回包装 IllegalArgumentException 的失败响应: " + badSetBody.body());
    }

    @Test
    @DisplayName("TM-09.1-06 URI AES-256 落库加密、多敏感字段脱敏还原与异常错误码")
    void tm09_1_06_shouldEncryptUriMaskSensitiveFieldsAndRaiseErrorCodes() {
        String encodedUri = "mongodb://alice:p%40ss%21w0rd@127.0.0.1:27017/secure_db?appName=a*b";
        Map<String, Object> createBody = new LinkedHashMap<>();
        createBody.put("name", seed.uniqueName("es-sec"));
        createBody.put("type", "mongodb");
        createBody.put("uri", encodedUri);
        createBody.put("accessToken", "real-token");
        createBody.put("ssl", true);
        createBody.put("sslCA", "real-ca");
        createBody.put("sslKey", "real-key");
        createBody.put("sslPass", "real-pass");

        JsonNode created = assertHttpOk(httpPostJson("/api/ExternalStorage", toJson(createBody), adminId.bearerHeaders()),
                "创建含多敏感字段外存");
        String id = created.path("id").asText();

        Document raw = findExternalStorageDoc(mongoTemplate, id);
        assertAll("直查 Mongo 验证 AES-256 密文落库",
                () -> assertNotEquals(encodedUri, raw.getString("uri")),
                () -> assertFalse(raw.getString("uri").contains("p%40ss")),
                () -> assertEquals(encodedUri, AES256Util.Aes256Decode(raw.getString("uri"))));

        JsonNode byId = assertHttpOk(httpGet("/api/ExternalStorage/" + id, adminId.bearerHeaders()), "findById 脱敏");
        JsonNode foundOne = assertHttpOk(httpGet("/api/ExternalStorage/findOne?filter="
                + encodeQuery(toJson(Map.of("where", Map.of("_id", id)))), adminId.bearerHeaders()), "findOne 脱敏");
        JsonNode listResp = assertHttpOk(httpGet("/api/ExternalStorage?filter="
                + encodeQuery(toJson(Map.of("where", Map.of("_id", id)))), adminId.bearerHeaders()), "find 脱敏");
        Map<String, String> agentHeaders = adminId.bearerHeaders();
        agentHeaders.put("User-Agent", DEFAULT_AGENT_USER_AGENT);
        JsonNode agentView = assertHttpOk(httpGet("/api/ExternalStorage/" + id, agentHeaders), "Agent 请求不脱敏");
        assertEquals(encodedUri, agentView.path("uri").asText());
        assertEquals("real-token", agentView.path("accessToken").asText());

        JsonNode upsertResp = assertHttpOk(httpPostJson("/api/ExternalStorage/upsertWithWhere?where="
                        + encodeQuery(toJson(Map.of("_id", id))),
                toJson(Map.of("id", id, "name", created.path("name").asText(), "type", "mongodb",
                        "uri", "mongodb://alice:******@127.0.0.1:27017/secure_db?appName=a*b")),
                adminId.bearerHeaders()), "upsertWithWhere 脱敏");
        for (JsonNode view : List.of(created, byId, foundOne, listResp.path("items").get(0))) {
            assertAll("非 Agent 响应全字段脱敏且 queryString 含星号保留",
                    () -> assertEquals("mongodb://alice:******@127.0.0.1:27017/secure_db?appName=a*b", view.path("uri").asText()),
                    () -> assertEquals("******", view.path("accessToken").asText()),
                    () -> assertEquals("******", view.path("sslCA").asText()),
                    () -> assertEquals("******", view.path("sslKey").asText()),
                    () -> assertEquals("******", view.path("sslPass").asText()));
        }
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#47/TM-DEF-116",
                "ExternalStorageServiceImpl#restoreMaskedMongoUri:L534（同源未重编码点 TestExternalStorageHandler.java:L183）将 ConnectionString#getPassword() 解码后的明文密码直接回填未做 URL 重编码，含 %40(@) 的密码经 upsertWithWhere 掩码还原后损坏 URI 并在脱敏响应中泄漏 @ss!w0rd 后缀",
                "@ss!w0rd",
                () -> assertEquals("mongodb://alice:******@127.0.0.1:27017/secure_db?appName=a*b",
                        upsertResp.path("uri").asText()));

        ExternalStorageDto newWithMask = new ExternalStorageDto();
        newWithMask.setName(seed.uniqueName("es-newmask"));
        newWithMask.setType("mongodb");
        newWithMask.setUri("mongodb://alice:******@127.0.0.1:27017/db");
        assertEquals("External.Storage.ID.NULL",
                assertThrows(BizException.class, () -> externalStorageService.save(newWithMask, adminId.user())).getErrorCode());

        ExternalStorageDto updateMissing = new ExternalStorageDto();
        updateMissing.setId(new ObjectId());
        updateMissing.setType("mongodb");
        updateMissing.setAccessToken("******");
        assertEquals("External.Storage.ID.NULL",
                assertThrows(BizException.class, () -> externalStorageService.save(updateMissing, adminId.user())).getErrorCode());

        ObjectId corruptId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-corrupt"))
                .append("type", "mongodb")
                .append("uri", "not-a-valid-hex-or-uri")
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        ExternalStorageDto restoreCorrupt = new ExternalStorageDto();
        restoreCorrupt.setId(corruptId);
        restoreCorrupt.setType("mongodb");
        restoreCorrupt.setUri("mongodb://alice:******@127.0.0.1:27017/db");
        assertEquals("External.Storage.MongoDB.Old.Pwd.NULL",
                assertThrows(BizException.class, () -> externalStorageService.save(restoreCorrupt, adminId.user())).getErrorCode());

        ObjectId noPwdId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-nopwd"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://127.0.0.1:27017/db"))
                .append("customId", adminId.user().getCustomerId())
                .append("user_id", adminId.user().getUserId()));
        ExternalStorageDto restoreNoPwd = new ExternalStorageDto();
        restoreNoPwd.setId(noPwdId);
        restoreNoPwd.setType("mongodb");
        restoreNoPwd.setUri("mongodb://alice:******@127.0.0.1:27017/db");
        assertEquals("External.Storage.MongoDB.Old.Pwd.NULL",
                assertThrows(BizException.class, () -> externalStorageService.save(restoreNoPwd, adminId.user())).getErrorCode());

        try (MockedStatic<AES256Util> aesMock = mockStatic(AES256Util.class)) {
            aesMock.when(() -> AES256Util.Aes256Encode(anyString())).thenThrow(new RuntimeException("cipher-boom"));
            ExternalStorageDto encryptFailDto = new ExternalStorageDto();
            encryptFailDto.setName(seed.uniqueName("es-encfail"));
            encryptFailDto.setType("mongodb");
            encryptFailDto.setUri("mongodb://u:p@127.0.0.1:27017/db");
            assertEquals("External.Storage.Mask.Restore.Encrypt.Fail",
                    assertThrows(BizException.class,
                            () -> externalStorageService.convertToEntity(
                                    com.tapdata.tm.externalStorage.entity.ExternalStorageEntity.class, encryptFailDto))
                            .getErrorCode());
        }
    }

    @Test
    @DisplayName("TM-09.1-07 shared-cdc-enable 开关查询与 ds-shared-cdc-status 漏 return 缺陷探测")
    void tm09_1_07_shouldQuerySharedCdcEnableAndExposeMissingReturnDefect() {
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteMany(new Document());
        seed.upsertSetting("share_cdc", "global_share_cdc_enable", false);
        JsonNode unableByFlag = assertHttpOk(httpGet("/api/ExternalStorage/shared-cdc-enable", adminId.bearerHeaders()),
                "开关关闭返回 unable");
        assertFalse(unableByFlag.path("enabled").asBoolean(true));

        seed.upsertSetting("share_cdc", "global_share_cdc_enable", true);
        JsonNode unableNoDefault = assertHttpOk(httpGet("/api/ExternalStorage/shared-cdc-enable", adminId.bearerHeaders()),
                "无默认外存返回 unable");
        assertFalse(unableNoDefault.path("enabled").asBoolean(true));

        String defName = seed.uniqueName("es-scdc-def");
        ObjectId defId = seedRawExternalStorage(seed, new Document()
                .append("name", defName)
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/db"))
                .append("defaultStorage", true));
        JsonNode enabledResp = assertHttpOk(httpGet("/api/ExternalStorage/shared-cdc-enable", adminId.bearerHeaders()),
                "开关与默认外存齐备返回 enabled");
        assertAll("enabled 携带默认外存信息",
                () -> assertTrue(enabledResp.path("enabled").asBoolean(false)),
                () -> assertEquals(defId.toHexString(), enabledResp.path("externalId").asText()),
                () -> assertEquals(defName, enabledResp.path("externalName").asText()),
                () -> assertEquals("mongodb", enabledResp.path("externalType").asText()));

        JsonNode emptyResp = assertHttpOk(httpPostJson("/api/ExternalStorage/ds-shared-cdc-status",
                toJson(Map.of("connectionIds", List.of("", "not-an-object-id"))), adminId.bearerHeaders()),
                "空或非法 ID 返回 Empty");
        assertEquals("Empty", emptyResp.path("msg").asText());

        ObjectId connOff = seed.seedConnection(seed.uniqueName("conn-off"), "Mysql", "mysql", Map.of(), adminId.user());
        ObjectId connOn = seed.seedConnection(seed.uniqueName("conn-on"), "Mysql", "mysql", Map.of(), adminId.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connOn), new Document("$set", new Document("shareCdcEnable", true)));

        JsonNode tipResp = assertHttpOk(httpPostJson("/api/ExternalStorage/ds-shared-cdc-status",
                toJson(Map.of("connectionIds", List.of(connOff.toHexString(), connOn.toHexString()))),
                adminId.bearerHeaders()), "含未开启共享挖掘连接返回 tip");
        assertAll("tip 仅返回未开启的连接",
                () -> assertEquals(MessageUtil.getMessage("connection.share.cdc.enable.tip"), tipResp.path("msg").asText()),
                () -> assertEquals(1, tipResp.path("connections").size()),
                () -> assertEquals(connOff.toHexString(), tipResp.path("connections").get(0).path("id").asText()));

        JsonNode allOnResp = assertHttpOk(httpPostJson("/api/ExternalStorage/ds-shared-cdc-status",
                toJson(Map.of("connectionIds", List.of(connOn.toHexString()))),
                adminId.bearerHeaders()), "全连接已开启 shareCdcEnable=true");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#47/TM-DEF-138",
                "ExternalStorageServiceImpl#checkConnectionSharedCDCEnable:L686-688 漏写 return，导致全连接已开启共享挖掘时误返 tip(空列表) 而非 succeed()",
                MessageUtil.getMessage("connection.share.cdc.enable.tip"),
                () -> assertEquals(MessageUtil.getMessage("connection.share.cdc.enable.succeed"), allOnResp.path("msg").asText()));
    }

    @Test
    @DisplayName("TM-09.1-08 任务与共享缓存外存回退解析链（ID→名称→defaultStorage→固定名）")
    void tm09_1_08_shouldResolveExternalStorageFallbackChain() {
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteMany(new Document());
        String namedStorageName = seed.uniqueName("es-by-name");
        ObjectId byId = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-by-id"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/id"))
                .append("defaultStorage", false));
        ObjectId byName = seedRawExternalStorage(seed, new Document()
                .append("name", namedStorageName)
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/name"))
                .append("defaultStorage", false));
        ObjectId defStorage = seedRawExternalStorage(seed, new Document()
                .append("name", seed.uniqueName("es-def"))
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/def"))
                .append("defaultStorage", true));

        assertAll("getExternalStorageId 三级回退",
                () -> assertEquals(byId.toHexString(),
                        ReflectionTestUtils.invokeMethod(taskService, "getExternalStorageId", byId.toHexString(), "missing")),
                () -> assertEquals(byName.toHexString(),
                        ReflectionTestUtils.invokeMethod(taskService, "getExternalStorageId", new ObjectId().toHexString(), namedStorageName)),
                () -> assertEquals(defStorage.toHexString(),
                        ReflectionTestUtils.invokeMethod(taskService, "getExternalStorageId", new ObjectId().toHexString(), "missing")));

        ExternalStorageDto fromDef = ReflectionTestUtils.invokeMethod(taskService, "resolveShareCacheStorage", "not-valid-id");
        assertNotNull(fromDef);
        assertEquals(defStorage, fromDef.getId());

        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteOne(new Document("_id", defStorage));
        ObjectId fixedNamed = seedRawExternalStorage(seed, new Document()
                .append("name", "Tapdata MongoDB External Storage")
                .append("type", "mongodb")
                .append("uri", AES256Util.Aes256Encode("mongodb://u:p@127.0.0.1:27017/fixed"))
                .append("defaultStorage", false));
        ExternalStorageDto fromFixed = ReflectionTestUtils.invokeMethod(taskService, "resolveShareCacheStorage", new ObjectId().toHexString());
        assertNotNull(fromFixed);
        assertEquals(fixedNamed, fromFixed.getId());

        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).deleteOne(new Document("_id", fixedNamed));
        assertNull(ReflectionTestUtils.invokeMethod(taskService, "resolveShareCacheStorage", new ObjectId().toHexString()));

        TaskDto prevCacheTask = buildShareCacheTaskForStorageCheck("sc-unavail", "id");
        TaskDto nextCacheTask = buildShareCacheTaskForStorageCheck("sc-unavail", "id,extra");
        assertEquals("Task.ShareCacheStorageUnavailable",
                assertThrows(BizException.class,
                        () -> ReflectionTestUtils.invokeMethod(taskService, "updateShareCacheKeyRevision",
                                nextCacheTask, prevCacheTask))
                        .getErrorCode());
    }

    private TaskDto buildShareCacheTaskForStorageCheck(String name, String cacheKeys) {
        TableNode src = new TableNode();
        src.setId("src-" + name);
        src.setConnectionId(new ObjectId().toHexString());
        src.setTableName("orders");
        CacheNode cache = new CacheNode();
        cache.setId("cache-" + name);
        cache.setCacheName(name);
        cache.setCacheKeys(cacheKeys);
        cache.setExternalStorageId(new ObjectId().toHexString());
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setName(name);
        dto.setStatus(TaskDto.STATUS_STOP);
        dto.setDag(DAG.build(new Dag(List.of(), List.of(src, cache))));
        return dto;
    }

    private ObjectId seedTaskWithStorageRef(String name, String status, boolean deleted, String nodeStorageId, String shareCdcStorageId) {
        Document node = new Document("id", "n-" + shortTag())
                .append("type", nodeStorageId != null ? "mem_cache" : "table");
        if (nodeStorageId != null) {
            node.append("externalStorageId", nodeStorageId);
        }
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("name", name)
                .append("status", status)
                .append("syncType", nodeStorageId != null ? TaskDto.SYNC_TYPE_MEM_CACHE : TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("is_deleted", deleted)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(node)).append("edges", List.of()));
        if (shareCdcStorageId != null) {
            doc.append("shareCDCExternalStorageId", shareCdcStorageId);
        }
        seed.seedRawBson(TmTestData.COLL_TASK, doc);
        return id;
    }
}
