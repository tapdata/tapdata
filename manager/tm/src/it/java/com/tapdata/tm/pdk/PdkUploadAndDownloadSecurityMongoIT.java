package com.tapdata.tm.pdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.dblock.DBLock;
import com.tapdata.tm.dblock.DBLockRepository;
import com.tapdata.tm.dblock.ILock;
import com.tapdata.tm.ds.controller.PdkController;
import com.tapdata.tm.ds.dto.PdkSourceDto;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.PdkReleaseCatalogService;
import com.tapdata.tm.ds.service.impl.PdkReleaseRegistrationService;
import com.tapdata.tm.ds.service.impl.PkdSourceService;
import com.tapdata.tm.file.service.FileService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.TaskService;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.testsupport.util.TestArchiveHelper;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.multipart.MultipartFile;

import java.io.ByteArrayInputStream;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * TM-06.5（tapdata/tapdata-baseit#35，PR 改动触发，L1 真 Mongo）：
 * PDK 正式版/SNAPSHOT 覆盖与延迟删旧、缺 .jar/双阶段回滚策略、public vs customer 多租户下载隔离、
 * 遗留 /jar 404 与 /statics 路由、三代 checkMd5、企业版门禁与参数校验、异步注册任务属主/CAS/清理、
 * 分布式锁互斥、受影响任务停启顺序与 uploadOnlyRegistration 头判定。
 */
@Tag("tm-l1")
@DisplayName("TM-06.5 PDK 连接器上传、多租户隔离、三代 MD5 与注册锁编排（L1 真 Mongo）")
class PdkUploadAndDownloadSecurityMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private PkdSourceService pkdSourceService;

    @Autowired
    private PdkController pdkController;

    @Autowired
    private PdkReleaseCatalogService releaseCatalogService;

    @Autowired
    private PdkReleaseRegistrationService registrationService;

    @Autowired
    private DataSourceDefinitionService dataSourceDefinitionService;

    @Autowired
    private FileService fileService;

    @Autowired
    private DBLockRepository dbLockRepository;

    private final List<String> cleanupPdkIds = new ArrayList<>();
    private final List<ObjectId> cleanupGridFsIds = new ArrayList<>();
    private final List<String> cleanupJobIds = new ArrayList<>();
    private final List<String> cleanupLockKeys = new ArrayList<>();
    private Object origRepoUrl;

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        origRepoUrl = ReflectionTestUtils.getField(releaseCatalogService, "repositoryUrl");
        clearCatalogCache();
    }

    @AfterEach
    void tearDownPdkArtifacts() {
        ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", origRepoUrl);
        clearCatalogCache();
        for (String pdkId : cleanupPdkIds) {
            List<Document> defs = new ArrayList<>();
            mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                    .find(new Document("pdkId", pdkId)).into(defs);
            for (Document def : defs) {
                Object jarRid = def.get("jarRid");
                if (jarRid instanceof String s && ObjectId.isValid(s)) {
                    safeDeleteGridFs(new ObjectId(s));
                }
                Object icon = def.get("icon");
                if (icon instanceof String s && ObjectId.isValid(s)) {
                    safeDeleteGridFs(new ObjectId(s));
                }
                Object messagesObj = def.get("messages");
                if (messagesObj instanceof Map<?, ?> langMap) {
                    for (Object langVal : langMap.values()) {
                        if (langVal instanceof Map<?, ?> entries) {
                            for (Map.Entry<?, ?> entry : entries.entrySet()) {
                                String key = String.valueOf(entry.getKey());
                                if ("doc".equals(key) || key.startsWith("doc:")) {
                                    Object docVal = entry.getValue();
                                    if (docVal instanceof ObjectId oid) {
                                        safeDeleteGridFs(oid);
                                    } else if (docVal instanceof String s && ObjectId.isValid(s)) {
                                        safeDeleteGridFs(new ObjectId(s));
                                    }
                                }
                            }
                        }
                    }
                }
                mongoTemplate.getCollection("WaitingDeleteFile")
                        .deleteMany(new Document("resourceId", def.getObjectId("_id")));
            }
            mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).deleteMany(new Document("pdkId", pdkId));
        }
        cleanupPdkIds.clear();
        for (ObjectId fid : cleanupGridFsIds) {
            safeDeleteGridFs(fid);
        }
        cleanupGridFsIds.clear();
        for (String jobId : cleanupJobIds) {
            mongoTemplate.getCollection("pdkRegistrationJobs").deleteMany(new Document("_id", jobId));
        }
        cleanupJobIds.clear();
        for (String key : cleanupLockKeys) {
            mongoTemplate.getCollection("DBLock").deleteMany(new Document("_id", key));
        }
        cleanupLockKeys.clear();
    }

    @Test
    @DisplayName("TM-06.5-01 / TM-08-01 / TM-08-02 非 SNAPSHOT 正式版覆盖拦截、SNAPSHOT 覆盖延迟删旧与升级更新 latest")
    void tm06_5_01_shouldBlockReleaseOverwriteScheduleSnapshotCleanupAndSwitchLatestOnUpgrade() {
        String tag = shortTag();
        String pdkId = "it-pdk01-" + tag;
        cleanupPdkIds.add(pdkId);
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk01-" + tag);

        byte[] jarV1 = TestArchiveHelper.createMinimalTextJar(Map.of("spec.json", "{\"id\":\"" + pdkId + "\",\"v\":\"1.0.0\"}"));
        PdkSourceDto releaseDto = buildSource(pdkId, "ItPdk01_" + tag, "1.0.0", 10);

        // 1. 首次上传正式版 1.0.0 落 GridFS + DatabaseTypes
        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("conn-1.0.0.jar", jarV1)},
                List.of(releaseDto), true, admin.user(), true);

        Document v1Def = findDefinition(pdkId, "1.0.0", admin.user().getCustomerId());
        assertNotNull(v1Def, "首次上传正式版必须落 DatabaseTypes");
        assertTrue(Boolean.TRUE.equals(v1Def.getBoolean("latest")));
        assertTrue(gridFsExists(new ObjectId(v1Def.getString("jarRid"))), "Jar 必须落 GridFS");

        // 2. 同 version=1.0.0 正式版再次普通上传（allowReleaseOverwrite=false）-> 必须拦截
        BizException overwriteEx = assertThrows(BizException.class,
                () -> pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("conn-1.0.0.jar", jarV1)},
                        List.of(releaseDto), true, admin.user(), true));
        assertTrue(overwriteEx.getMessage().contains("Only SNAPSHOT version of PDK can be overwritten"),
                "正式版覆盖必须明确报错: " + overwriteEx.getMessage());

        // 3. 上传 1.0.0-SNAPSHOT 后再次覆盖 -> 更新定义、旧文件进 WaitingDeleteFile 延迟清理
        byte[] snapV1 = TestArchiveHelper.createMinimalTextJar(Map.of("spec.json", "{\"v\":\"snap1\"}"));
        byte[] snapV2 = TestArchiveHelper.createMinimalTextJar(Map.of("spec.json", "{\"v\":\"snap2\"}"));
        PdkSourceDto snapDto = buildSource(pdkId, "ItPdk01_" + tag, "1.0.0-SNAPSHOT", 10);

        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("conn-snap.jar", snapV1)},
                List.of(snapDto), false, admin.user(), true);
        Document snapBefore = findDefinition(pdkId, "1.0.0-SNAPSHOT", admin.user().getCustomerId());
        String oldSnapJarRid = snapBefore.getString("jarRid");

        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("conn-snap.jar", snapV2)},
                List.of(snapDto), true, admin.user(), true);
        Document snapAfter = findDefinition(pdkId, "1.0.0-SNAPSHOT", admin.user().getCustomerId());
        String newSnapJarRid = snapAfter.getString("jarRid");

        assertNotEquals(oldSnapJarRid, newSnapJarRid, "SNAPSHOT 覆盖必须更新为新 jarRid");
        assertTrue(Boolean.TRUE.equals(snapAfter.getBoolean("latest")));
        Document waitingDel = mongoTemplate.getCollection("WaitingDeleteFile")
                .find(new Document("resourceId", snapBefore.getObjectId("_id")).append("module", "DatabaseTypes"))
                .first();
        assertNotNull(waitingDel, "SNAPSHOT 覆盖后必须登记 WaitingDeleteFile 延迟清理旧文件");
        assertTrue(waitingDel.getList("fileIds", ObjectId.class).contains(new ObjectId(oldSnapJarRid)),
                "WaitingDeleteFile 必须包含被覆盖的旧 jarRid");

        // 4. 同 pdkId 升级上传 2.0.0 且 latest=true -> 旧 latest 置 false，旧 pdkHash 仍可追溯
        byte[] jarV2 = TestArchiveHelper.createMinimalTextJar(Map.of("spec.json", "{\"v\":\"2.0.0\"}"));
        PdkSourceDto v2Dto = buildSource(pdkId, "ItPdk01_" + tag, "2.0.0", 10);
        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("conn-2.0.0.jar", jarV2)},
                List.of(v2Dto), true, admin.user(), true);

        Document v2Def = findDefinition(pdkId, "2.0.0", admin.user().getCustomerId());
        Document v1Reloaded = findDefinition(pdkId, "1.0.0", admin.user().getCustomerId());
        Document snapReloaded = findDefinition(pdkId, "1.0.0-SNAPSHOT", admin.user().getCustomerId());
        assertAll("升级新版更新 latest 且保留旧版 pdkHash 追溯",
                () -> assertTrue(Boolean.TRUE.equals(v2Def.getBoolean("latest"))),
                () -> assertFalse(Boolean.TRUE.equals(v1Reloaded.getBoolean("latest"))),
                () -> assertFalse(Boolean.TRUE.equals(snapReloaded.getBoolean("latest"))),
                () -> assertNotEquals(v1Reloaded.getString("pdkHash"), v2Def.getString("pdkHash")),
                () -> assertTrue(gridFsExists(new ObjectId(v1Reloaded.getString("jarRid"))))
        );
    }

    @Test
    @DisplayName("TM-06.5-02 缺 .jar 拒收、写定义前失败即时回滚 GridFS vs 写定义后异常保留两代文件")
    void tm06_5_02_shouldRejectMissingJarRollbackBeforeDefWriteAndRetainBothGenerationsAfterDefWrite() {
        String tag = shortTag();
        String pdkId = "it-pdk02-" + tag;
        cleanupPdkIds.add(pdkId);
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk02-" + tag);

        // 1. 上传文件列表无 .jar -> 抛 Invalid jar file
        MultipartFile onlyPng = new MockMultipartFile("file", "icon.png", "image/png", new byte[]{1, 2, 3});
        BizException noJarEx = assertThrows(BizException.class,
                () -> pkdSourceService.uploadPdk(new MultipartFile[]{onlyPng},
                        List.of(buildSource(pdkId, "NoJar_" + tag, "1.0.0", 10)), true, admin.user(), true));
        assertTrue(noJarEx.getMessage().contains("Invalid jar file, please upload a valid jar file."), noJarEx.getMessage());

        // 2. definitionWriteAttempted=false 阶段（写 icon/doc 失败）-> 立即 deleteFileById 回滚已传 Jar
        String failPrePdkId = "it-pdk02-pre-" + tag;
        cleanupPdkIds.add(failPrePdkId);
        byte[] jarBytes = TestArchiveHelper.createMinimalTextJar(Map.of("a.txt", "pre-fail-" + tag));
        String preJarName = "pre-fail-" + tag + ".jar";
        PdkSourceDto preDto = buildSource(failPrePdkId, "PreFail_" + tag, "1.0.0-SNAPSHOT", 10);
        preDto.setIcon("icon.png");
        LinkedHashMap<String, Object> msgs = new LinkedHashMap<>();
        msgs.put("en_US", new LinkedHashMap<>(Map.of("doc", "missing_doc_" + tag + ".md")));
        preDto.setMessages(msgs);

        MultipartFile dummyOtherMd = new MockMultipartFile("file", "other.md", "text/markdown", "# ok".getBytes(StandardCharsets.UTF_8));
        MultipartFile iconFile = new MockMultipartFile("file", "icon.png", "image/png", new byte[]{9, 8, 7});
        assertThrows(RuntimeException.class,
                () -> pkdSourceService.uploadPdk(
                        new MultipartFile[]{jarFile(preJarName, jarBytes), iconFile, dummyOtherMd},
                        List.of(preDto), true, admin.user(), true));

        assertNull(fileService.findOne(Query.query(Criteria.where("filename").is(preJarName))),
                "definitionWriteAttempted=false 阶段失败必须立即从 GridFS 回滚已上传 Jar");
        assertNull(findDefinition(failPrePdkId, "1.0.0-SNAPSHOT", admin.user().getCustomerId()),
                "写定义前失败不得残留 DatabaseTypes 记录");

        // 3. definitionWriteAttempted=true 阶段（写定义时抛异常）-> 保留新旧两代文件防断链
        byte[] gen1Bytes = TestArchiveHelper.createMinimalTextJar(Map.of("g", "1"));
        byte[] gen2Bytes = TestArchiveHelper.createMinimalTextJar(Map.of("g", "2"));
        String gen1Name = "gen1-" + tag + ".jar";
        String gen2Name = "gen2-" + tag + ".jar";
        PdkSourceDto genDto = buildSource(pdkId, "GenKeep_" + tag, "1.0.0-SNAPSHOT", 10);
        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile(gen1Name, gen1Bytes)},
                List.of(genDto), true, admin.user(), true);
        Document gen1Def = findDefinition(pdkId, "1.0.0-SNAPSHOT", admin.user().getCustomerId());
        ObjectId gen1FileId = new ObjectId(gen1Def.getString("jarRid"));

        DataSourceDefinitionService failingDefService = mock(DataSourceDefinitionService.class,
                delegatesTo(dataSourceDefinitionService));
        doThrow(new RuntimeException("simulated-mongo-ack-timeout"))
                .when(failingDefService).upsert(any(Query.class), any(DataSourceDefinitionDto.class), any(UserDetail.class));
        ReflectionTestUtils.setField(pkdSourceService, "dataSourceDefinitionService", failingDefService);
        try {
            RuntimeException ex = assertThrows(RuntimeException.class,
                    () -> pkdSourceService.uploadPdk(new MultipartFile[]{jarFile(gen2Name, gen2Bytes)},
                            List.of(genDto), true, admin.user(), true));
            assertEquals("simulated-mongo-ack-timeout", ex.getMessage());
        } finally {
            ReflectionTestUtils.setField(pkdSourceService, "dataSourceDefinitionService", dataSourceDefinitionService);
        }

        var gen2GridFs = fileService.findOne(Query.query(Criteria.where("filename").is(gen2Name)));
        assertNotNull(gen2GridFs, "definitionWriteAttempted=true 抛异常时必须保留新代 GridFS 文件");
        cleanupGridFsIds.add(gen2GridFs.getObjectId());
        assertTrue(gridFsExists(gen1FileId), "definitionWriteAttempted=true 抛异常时必须保留旧代 GridFS 文件防断链");
    }

    @Test
    @DisplayName("TM-06.5-03 / TM-08-03 PDK 多租户 scope(public vs customer) 归属、跨租户下载拦截、MD5 一致与未授权 401")
    void tm06_5_03_shouldEnforcePublicVsCustomerScopeCrossTenantDownloadIsolationAndMd5Integrity() throws Exception {
        String tag = shortTag();
        String custPdkId = "it-pdk03-cust-" + tag;
        String pubPdkId = "it-pdk03-pub-" + tag;
        cleanupPdkIds.add(custPdkId);
        cleanupPdkIds.add(pubPdkId);

        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        MultiTenantAuthFixture.Identity tenantA = tenants.tenantA();
        MultiTenantAuthFixture.Identity tenantB = tenants.tenantB();

        byte[] custJar = TestArchiveHelper.createMinimalTextJar(Map.of("pdk", "cust-" + tag));
        String expectedCustMd5 = TestArchiveHelper.md5Hex(custJar);
        byte[] iconBytes = new byte[]{(byte) 0x89, 0x50, 0x4E, 0x47, 1, 2, 3, 4};
        String docText = "# Customer PDK Doc " + tag;
        String staticDocText = "# Static Extra Doc " + tag;

        PdkSourceDto custDto = buildSource(custPdkId, "CustPdk_" + tag, "1.0.0", 10);
        custDto.setIcon("assets/cust.png");
        LinkedHashMap<String, Object> msgs = new LinkedHashMap<>();
        msgs.put("en_US", new LinkedHashMap<>(Map.of("doc", "docs/en.md", "doc:guide", "docs/guide.md")));
        msgs.put("zh_CN", new LinkedHashMap<>(Map.of("doc", "docs/en.md", "doc:guide", "docs/guide.md")));
        custDto.setMessages(msgs);

        pkdSourceService.uploadPdk(new MultipartFile[]{
                jarFile("cust-" + tag + ".jar", custJar),
                new MockMultipartFile("file", "assets/cust.png", "image/png", iconBytes),
                new MockMultipartFile("file", "docs/en.md", "text/markdown", docText.getBytes(StandardCharsets.UTF_8)),
                new MockMultipartFile("file", "docs/guide.md", "text/markdown", staticDocText.getBytes(StandardCharsets.UTF_8))
        }, List.of(custDto), true, tenantA.user(), true);

        Document custDef = findDefinition(custPdkId, "1.0.0", tenantA.user().getCustomerId());
        assertNotNull(custDef);
        assertEquals("customer", custDef.getString("scope"));
        assertEquals(tenantA.user().getCustomerId(), custDef.getString("customId"));
        String custHash = custDef.getString("pdkHash");

        // 1. 未授权（无 Token）下载 -> HTTP 401 NotLogin
        HttpResponse<String> unauthResp = httpGet("/api/pdk/jar/v2?pdkHash=" + enc(custHash) + "&pdkBuildNumber=10", Map.of());
        assertEquals(401, unauthResp.statusCode(), unauthResp.body());

        // 2. 所属租户 A 正常下载 /jar/v2（校验 MD5 100% 一致）、/icon、/doc、/statics/{pdkHash}
        HttpResponse<byte[]> dlJarA = httpGetBytes("/api/pdk/jar/v2?pdkHash=" + enc(custHash) + "&pdkBuildNumber=10",
                bearerHeaders(tenantA.accessToken(), "en-US"));
        assertEquals(200, dlJarA.statusCode());
        assertEquals(expectedCustMd5, TestArchiveHelper.md5Hex(dlJarA.body()), "下载 Jar 流 MD5 必须与原 Jar 100% 一致");

        HttpResponse<byte[]> dlIconA = httpGetBytes("/api/pdk/icon?pdkHash=" + enc(custHash),
                bearerHeaders(tenantA.accessToken(), "en-US"));
        assertEquals(200, dlIconA.statusCode());
        assertEquals(iconBytes.length, dlIconA.body().length);

        HttpResponse<String> dlDocA = httpGet("/api/pdk/doc?pdkHash=" + enc(custHash),
                bearerHeaders(tenantA.accessToken(), "en-US"));
        assertEquals(200, dlDocA.statusCode());
        assertTrue(dlDocA.body().contains(docText));

        HttpResponse<String> dlStaticA = httpGet("/api/pdk/statics/" + enc(custHash) + "?filename=doc:guide",
                bearerHeaders(tenantA.accessToken(), "en-US"));
        assertEquals(200, dlStaticA.statusCode());
        assertTrue(dlStaticA.body().contains(staticDocText));

        // 3. 租户 B 访问租户 A 的 customer 资源 -> 必须全部抛 PDK.DOWNLOAD.SOURCE.FAILED 拦截
        //    实证发现 P0 生产漏洞：PkdSourceService#uploadAndView(L950-960) 与 downloadDoc(L1066-1075) 投影仅 include jarRid/icon/messages，
        //    漏查 scope 与 customId，导致 one.getScope()==null，跨租户守卫 "customer".equals(one.getScope()) 100% 失效并直接下发租户 A 私有包！
        List<String> leakedEndpoints = new ArrayList<>();
        for (String path : List.of(
                "/api/pdk/jar/v2?pdkHash=" + enc(custHash) + "&pdkBuildNumber=10",
                "/api/pdk/icon?pdkHash=" + enc(custHash),
                "/api/pdk/doc?pdkHash=" + enc(custHash),
                "/api/pdk/statics/" + enc(custHash) + "?filename=doc:guide")) {
            HttpResponse<byte[]> crossResp = httpGetBytes(path, bearerHeaders(tenantB.accessToken(), "en-US"));
            String bodyText = new String(crossResp.body(), StandardCharsets.UTF_8);
            boolean blocked = bodyText.contains("PDK.DOWNLOAD.SOURCE.FAILED");
            if (!blocked) {
                leakedEndpoints.add(path + " (HTTP " + crossResp.statusCode() + ", bytes=" + crossResp.body().length + ")");
            }
        }
        assertTrue(leakedEndpoints.isEmpty(),
                "跨租户下载私有 PDK 必须全部返回 PDK.DOWNLOAD.SOURCE.FAILED，实际泄露端点: " + leakedEndpoints);

        // 4. admin@admin.com 上传写入 scope=public，租户 B 跨租户可正常下载且 MD5 一致
        UserDetail sysAdmin = cloneAsPublicUploader(tenantA.user(), "admin@admin.com", "sys-admin-" + tag);
        byte[] pubJar = TestArchiveHelper.createMinimalTextJar(Map.of("pdk", "pub-" + tag));
        PdkSourceDto pubDto = buildSource(pubPdkId, "PubPdk_" + tag, "1.0.0", 10);
        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("pub-" + tag + ".jar", pubJar)},
                List.of(pubDto), true, sysAdmin, true);

        Document pubDef = mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                .find(new Document("pdkId", pubPdkId).append("scope", "public")).first();
        assertNotNull(pubDef, "admin@admin.com 上传必须写入 scope=public");
        String pubHash = pubDef.getString("pdkHash");

        HttpResponse<byte[]> pubDlByB = httpGetBytes("/api/pdk/jar/v2?pdkHash=" + enc(pubHash) + "&pdkBuildNumber=10",
                tenantB.bearerHeaders());
        assertEquals(200, pubDlByB.statusCode());
        assertEquals(TestArchiveHelper.md5Hex(pubJar), TestArchiveHelper.md5Hex(pubDlByB.body()),
                "public 资源跨租户下载 MD5 必须一致");
    }

    @Test
    @DisplayName("TM-06.5-04 遗留 /api/pdk/jar 固定 404、/statics 路由边界与缺失引用 .md 触发 uploadDocs NPE 回滚")
    void tm06_5_04_shouldReturn404ForLegacyJarAndMissingResourcesAndPinUploadDocsMissingMdNpe() {
        String tag = shortTag();
        String pdkId = "it-pdk04-" + tag;
        cleanupPdkIds.add(pdkId);
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk04-" + tag);

        // 1. 遗留 GET /api/pdk/jar 固定返 HTTP 404 "Please upgrade engine"
        HttpResponse<String> legacyJarResp = httpGet("/api/pdk/jar?pdkHash=any-hash", admin.bearerHeaders());
        assertEquals(404, legacyJarResp.statusCode(), legacyJarResp.body());

        // 2. 未知 pdkHash 访问 /jar/v2 /icon /doc 均返 404
        assertEquals(404, httpGet("/api/pdk/jar/v2?pdkHash=unknown-" + tag + "&pdkBuildNumber=10", admin.bearerHeaders()).statusCode());
        assertEquals(404, httpGet("/api/pdk/icon?pdkHash=unknown-" + tag, admin.bearerHeaders()).statusCode());
        assertEquals(404, httpGet("/api/pdk/doc?pdkHash=unknown-" + tag, admin.bearerHeaders()).statusCode());

        // 3. 缺 icon/doc 的有效 pdkHash 访问 /icon、/doc 及 /statics 非 doc: 前缀与缺失语言键均返 404
        byte[] minimalJar = TestArchiveHelper.createMinimalTextJar(Map.of("k", "v"));
        pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("no-assets-" + tag + ".jar", minimalJar)},
                List.of(buildSource(pdkId, "NoAssets_" + tag, "1.0.0", 10)), true, admin.user(), true);
        String validHash = findDefinition(pdkId, "1.0.0", admin.user().getCustomerId()).getString("pdkHash");

        assertEquals(404, httpGet("/api/pdk/icon?pdkHash=" + enc(validHash), admin.bearerHeaders()).statusCode());
        assertEquals(404, httpGet("/api/pdk/doc?pdkHash=" + enc(validHash), admin.bearerHeaders()).statusCode());
        assertEquals(404, httpGet("/api/pdk/statics/" + enc(validHash) + "?filename=img:logo.png", admin.bearerHeaders()).statusCode());
        assertEquals(404, httpGet("/api/pdk/statics/" + enc(validHash) + "?filename=no_colon", admin.bearerHeaders()).statusCode());
        assertEquals(404, httpGet("/api/pdk/statics/" + enc(validHash) + "?filename=doc:absent", admin.bearerHeaders()).statusCode());

        // 4. 零 Markdown 上传但 messages 引用缺失 .md：必须抛 BizException 并全量回滚 Jar/icon
        String missingMdPdkId = "it-pdk04-npe-" + tag;
        cleanupPdkIds.add(missingMdPdkId);
        String jarName = "npe-rollback-" + tag + ".jar";
        String iconName = "npe-rollback-" + tag + ".png";
        PdkSourceDto brokenDocDto = buildSource(missingMdPdkId, "NpeDoc_" + tag, "1.0.0", 10);
        brokenDocDto.setIcon(iconName);
        LinkedHashMap<String, Object> msgs = new LinkedHashMap<>();
        msgs.put("en_US", new LinkedHashMap<>(Map.of("doc", "not_uploaded_" + tag + ".md")));
        brokenDocDto.setMessages(msgs);

        MultipartFile[] filesNoMd = new MultipartFile[]{
                jarFile(jarName, minimalJar),
                new MockMultipartFile("file", iconName, "image/png", new byte[]{1, 2, 3})
        };

        com.tapdata.tm.base.exception.BizException missingDocEx = assertThrows(
                com.tapdata.tm.base.exception.BizException.class,
                () -> pkdSourceService.uploadPdk(filesNoMd, List.of(brokenDocDto), true, admin.user(), true));
        assertTrue(String.valueOf(missingDocEx.getMessage()).contains("not_uploaded_" + tag + ".md"),
                "零 Markdown 且缺失 doc 应抛出包含文件名线索的 BizException: " + missingDocEx.getMessage());

        assertNull(fileService.findOne(Query.query(Criteria.where("filename").is(jarName))),
                "uploadDocs 失败后已上传 Jar 必须从 GridFS 回滚");
        assertNull(fileService.findOne(Query.query(Criteria.where("filename").is(iconName))),
                "uploadDocs 失败后已上传 icon 必须从 GridFS 回滚");

        // 5. 部分 Markdown 上传但引用另一缺失 .md：同样抛 BizException 并回滚
        String partialJarName = "npe-partial-" + tag + ".jar";
        MultipartFile[] filesPartialMd = new MultipartFile[]{
                jarFile(partialJarName, minimalJar),
                new MockMultipartFile("file", "some_other.md", "text/markdown", "# other".getBytes(StandardCharsets.UTF_8))
        };
        com.tapdata.tm.base.exception.BizException partialEx = assertThrows(
                com.tapdata.tm.base.exception.BizException.class,
                () -> pkdSourceService.uploadPdk(filesPartialMd, List.of(brokenDocDto), true, admin.user(), true));
        assertTrue(String.valueOf(partialEx.getMessage()).contains("not_uploaded_" + tag + ".md"));
        assertNull(fileService.findOne(Query.query(Criteria.where("filename").is(partialJarName))));

        // 6. 无文档引用且零 Markdown 上传：允许正常入库
        String noDocPdkId = "it-pdk04-nodoc-" + tag;
        cleanupPdkIds.add(noDocPdkId);
        PdkSourceDto noDocDto = buildSource(noDocPdkId, "NoDoc_" + tag, "1.0.0", 10);
        noDocDto.setMessages(new LinkedHashMap<>(Map.of("en_US", new LinkedHashMap<>(Map.of("name", "NoDoc")))));
        MultipartFile[] filesValidNoDoc = new MultipartFile[]{jarFile("nodoc-" + tag + ".jar", minimalJar)};
        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() -> pkdSourceService.uploadPdk(filesValidNoDoc, List.of(noDocDto), true, admin.user(), true));
    }

    @Test
    @DisplayName("TM-06.5-05 checkMd5 三代接口（v1/v2/v3）在多 pdkAPIBuildNumber 与同 build 多上传时间下的差异")
    void tm06_5_05_shouldDifferentiateCheckMd5V1V2V3AcrossBuildsAndUploadDates() throws Exception {
        String tag = shortTag();
        String pdkHash = "it-md5-hash-" + tag;
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk05-" + tag);

        ObjectId f1 = storeGridFsWithDate("a.jar", pdkHash, 10, "md5-b10-old", new Date(System.currentTimeMillis() - 30_000L));
        ObjectId f2 = storeGridFsWithDate("a.jar", pdkHash, 10, "md5-b10-new", new Date(System.currentTimeMillis() - 10_000L));
        ObjectId f3 = storeGridFsWithDate("b.jar", pdkHash, 20, "md5-b20-other", new Date(System.currentTimeMillis() - 5_000L));
        cleanupGridFsIds.addAll(List.of(f1, f2, f3));

        // 1. /checkMd5/v3：pdkAPIBuildNumber <= 15 + filename == a.jar，按 build desc, uploadDate desc 取最新
        HttpResponse<String> v3Resp = httpGet(
                "/api/pdk/checkMd5/v3?pdkHash=" + enc(pdkHash) + "&pdkBuildNumber=15&fileName=a.jar",
                admin.bearerHeaders());
        assertEquals("md5-b10-new", MAPPER.readTree(v3Resp.body()).path("data").asText(), v3Resp.body());

        // 2. /checkMd5/v2：不限文件名，按 pdkAPIBuildNumber <= 20 降序取 build=20 的 md5
        HttpResponse<String> v2Resp = httpGet(
                "/api/pdk/checkMd5/v2?pdkHash=" + enc(pdkHash) + "&pdkBuildNumber=20",
                admin.bearerHeaders());
        assertEquals("md5-b20-other", MAPPER.readTree(v2Resp.body()).path("data").asText(), v2Resp.body());

        // 3. /checkMd5 (v1)：仅按 pdkHash + filename 未排序匹配
        HttpResponse<String> v1Resp = httpGet(
                "/api/pdk/checkMd5?pdkHash=" + enc(pdkHash) + "&fileName=a.jar",
                admin.bearerHeaders());
        String v1Md5 = MAPPER.readTree(v1Resp.body()).path("data").asText();
        assertTrue("md5-b10-old".equals(v1Md5) || "md5-b10-new".equals(v1Md5), "v1 应命中 a.jar 记录: " + v1Resp.body());

        // 4. 不存在记录三代均返回 ok 且 data 为空
        for (String absentPath : List.of(
                "/api/pdk/checkMd5/v3?pdkHash=none-" + tag + "&pdkBuildNumber=10&fileName=a.jar",
                "/api/pdk/checkMd5/v2?pdkHash=none-" + tag + "&pdkBuildNumber=10",
                "/api/pdk/checkMd5?pdkHash=none-" + tag + "&fileName=a.jar")) {
            JsonNode root = MAPPER.readTree(httpGet(absentPath, admin.bearerHeaders()).body());
            assertEquals("ok", root.path("code").asText());
            assertTrue(root.path("data").isMissingNode() || root.path("data").isNull(), root.toString());
        }
    }

    @Test
    @DisplayName("TM-06.5-06 PdkController 企业版门禁（Cloud/freeAuth）与 registration-impact/register-release 参数校验")
    void tm06_5_06_shouldEnforceEnterpriseGateAndRegisterReleaseArgumentValidation() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk06-" + tag);

        // 1. Cloud 模式（DFS）拒绝全部 3 个注册管理端点
        seed.forceBuildProfile("DFS");
        for (HttpResponse<String> resp : List.of(
                httpGet("/api/pdk/registration-impact?pdkId=mysql&artifactId=mysql-connector", admin.bearerHeaders()),
                httpPostJson("/api/pdk/register-release", "{\"artifactId\":\"mysql-connector\",\"pdkId\":\"mysql\"}", admin.bearerHeaders()),
                httpGet("/api/pdk/registration-jobs/job-" + tag, admin.bearerHeaders()))) {
            assertTrue(resp.body().contains("available only in the enterprise edition"),
                    "Cloud 模式必须触发企业版限制: " + resp.body());
        }

        // 2. DAAS 下 freeAuth 用户拒绝全部 3 个注册管理端点
        seed.forceBuildProfile("DAAS");
        UserDetail freeAuthUser = auth.regularUser("pdk06-fa-" + tag).user();
        freeAuthUser.setFreeAuth();
        BizException faEx1 = assertThrows(BizException.class,
                () -> registrationService.registrationImpact("mysql-connector", "mysql", freeAuthUser));
        BizException faEx2 = assertThrows(BizException.class,
                () -> registrationService.startRegistration("mysql-connector", "mysql", false, false, freeAuthUser));
        assertTrue(faEx1.getMessage().contains("available only in the enterprise edition"));
        assertTrue(faEx2.getMessage().contains("available only in the enterprise edition"));

        // 3. register-release 缺失或传非字符串 artifactId/pdkId -> IllegalArgument
        for (String badBody : List.of(
                "{}",
                "{\"artifactId\":123,\"pdkId\":\"mysql\"}",
                "{\"artifactId\":\"mysql-connector\",\"pdkId\":true}",
                "{\"artifactId\":\"   \",\"pdkId\":\"mysql\"}")) {
            HttpResponse<String> badResp = httpPostJson("/api/pdk/register-release", badBody, admin.bearerHeaders());
            assertEquals("IllegalArgument", MAPPER.readTree(badResp.body()).path("code").asText(),
                    "非法参数体 " + badBody + " 必须返 IllegalArgument: " + badResp.body());
        }

        // 4. expectedPdkId 与发布目录不匹配 -> 抛 Connector release does not match the requested PDK id
        try (InProcessHttpMockServer nexus = startSimpleNexusMock("1.0.0", "mysql-connector", "1.2.3")) {
            ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", nexus.baseUrl() + "/");
            clearCatalogCache();
            HttpResponse<String> mismatchResp = httpPostJson("/api/pdk/register-release",
                    "{\"artifactId\":\"mysql-connector\",\"pdkId\":\"postgres\"}", admin.bearerHeaders());
            assertTrue(mismatchResp.body().contains("Connector release does not match the requested PDK id"),
                    "pdkId 不匹配必须拒绝: " + mismatchResp.body());
        }
    }

    @Test
    @DisplayName("TM-06.5-07 pdkRegistrationJobs 属主隔离、3 分钟僵死 CAS 收敛与 1 小时终态清理")
    void tm06_5_07_shouldEnforceRegistrationJobOwnershipStaleCasAndExpiredJobPurge() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        MultiTenantAuthFixture.Identity userA = tenants.tenantA();
        MultiTenantAuthFixture.Identity userB = tenants.tenantB();

        // 1. 播种用户 A 的僵死任务（updatedAt < now - 3m）-> 跨用户 B 查询报 not found；用户 A 查询触发 CAS 置 failed
        String staleJobId = "job-stale-" + tag;
        String expiredDoneId = "job-exp-done-" + tag;
        String expiredFailId = "job-exp-fail-" + tag;
        String freshDoneId = "job-fresh-done-" + tag;
        cleanupJobIds.addAll(List.of(staleJobId, expiredDoneId, expiredFailId, freshDoneId));

        long now = System.currentTimeMillis();
        mongoTemplate.getCollection("pdkRegistrationJobs").insertOne(new Document("_id", staleJobId)
                .append("pdkId", "mysql")
                .append("ownerId", userA.user().getUserId())
                .append("status", "downloading")
                .append("progress", 35)
                .append("updatedAt", now - TimeUnit.MINUTES.toMillis(5)));

        // 跨用户 B 查 A 的任务 -> Connector registration job was not found
        HttpResponse<String> crossJobResp = httpGet("/api/pdk/registration-jobs/" + staleJobId, userB.bearerHeaders());
        assertTrue(crossJobResp.body().contains("Connector registration job was not found"), crossJobResp.body());

        // 用户 A 查僵死任务 -> CAS 置 failed("Connector registration was interrupted") 并落库回读一致
        HttpResponse<String> ownerJobResp = httpGet("/api/pdk/registration-jobs/" + staleJobId, userA.bearerHeaders());
        JsonNode jobData = MAPPER.readTree(ownerJobResp.body()).path("data");
        assertEquals("failed", jobData.path("status").asText(), ownerJobResp.body());
        assertEquals("Connector registration was interrupted", jobData.path("error").asText());
        Document storedStale = seed.findDocById("pdkRegistrationJobs", staleJobId);
        assertEquals("failed", storedStale.getString("status"));
        assertEquals("Connector registration was interrupted", storedStale.getString("error"));

        // 2. 播种 1 小时前终态记录与 5 分钟前新鲜终态记录 -> 启动新任务触发 purgeExpiredJobs 自动清理过期记录
        mongoTemplate.getCollection("pdkRegistrationJobs").insertOne(new Document("_id", expiredDoneId)
                .append("pdkId", "mysql").append("ownerId", userA.user().getUserId())
                .append("status", "completed").append("progress", 100)
                .append("updatedAt", now - TimeUnit.HOURS.toMillis(2)));
        mongoTemplate.getCollection("pdkRegistrationJobs").insertOne(new Document("_id", expiredFailId)
                .append("pdkId", "mysql").append("ownerId", userA.user().getUserId())
                .append("status", "failed").append("progress", 10)
                .append("updatedAt", now - TimeUnit.HOURS.toMillis(2)));
        mongoTemplate.getCollection("pdkRegistrationJobs").insertOne(new Document("_id", freshDoneId)
                .append("pdkId", "mysql").append("ownerId", userA.user().getUserId())
                .append("status", "completed").append("progress", 100)
                .append("updatedAt", now - TimeUnit.MINUTES.toMillis(5)));

        try (InProcessHttpMockServer nexus = startSimpleNexusMock("1.0.0", "mysql-connector", "1.0.0")) {
            ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", nexus.baseUrl() + "/");
            clearCatalogCache();
            Map<String, Object> started = registrationService.startRegistration("mysql-connector", "mysql", false, true, userA.user());
            String newJobId = String.valueOf(started.get("jobId"));
            cleanupJobIds.add(newJobId);
            awaitUntil(Duration.ofSeconds(10), () -> {
                Document d = seed.findDocById("pdkRegistrationJobs", newJobId);
                return d != null && ("completed".equals(d.getString("status")) || "failed".equals(d.getString("status")));
            }, "新启动任务未到达终态");
        }

        assertAll("purgeExpiredJobs 清除 1 小时前终态记录并保留新鲜记录",
                () -> assertNull(seed.findDocById("pdkRegistrationJobs", expiredDoneId)),
                () -> assertNull(seed.findDocById("pdkRegistrationJobs", expiredFailId)),
                () -> assertNotNull(seed.findDocById("pdkRegistrationJobs", freshDoneId))
        );
    }

    @Test
    @DisplayName("TM-06.5-08 uploadOnlyRegistration 头判定、受影响任务停启顺序、重启失败不吞异常与 DBLock 锁互斥")
    void tm06_5_08_shouldCheckUploadOnlyHeaderStopRestartOrderRestartFailureAndDbLockContention() throws Exception {
        String tag = shortTag();
        String pdkId = "it-pdk08-" + tag;
        cleanupPdkIds.add(pdkId);
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk08-" + tag);

        // 1. PdkController#uploadJar 的 uploadOnlyRegistration 头判定矩阵（使用独立实例绝不污染 Spring 单例 Bean）
        PdkController controllerSpy = spy(new PdkController());
        PkdSourceService capturingPdkSvc = mock(PkdSourceService.class);
        AtomicReference<Boolean> capturedUploadOnly = new AtomicReference<>();
        doAnswer(inv -> {
            capturedUploadOnly.set(inv.getArgument(4));
            return null;
        }).when(capturingPdkSvc).uploadPdk(any(), anyList(), anyBoolean(), any(), anyBoolean());
        ReflectionTestUtils.setField(controllerSpy, "pkdSourceService", capturingPdkSvc);
        ReflectionTestUtils.setField(controllerSpy, "productComponent",
                ReflectionTestUtils.getField(pdkController, "productComponent"));

        String sourceJson = MAPPER.writeValueAsString(buildSource(pdkId, "Hdr_" + tag, "1.0.0", 10));
        MultipartFile[] dummyFiles = new MultipartFile[]{jarFile("hdr.jar", new byte[]{1})};

        // 1a. DAAS + USERNAME_LOGIN + 无 user_id / authorization header -> uploadOnlyRegistration == false
        UserDetail interactiveUser = admin.user();
        interactiveUser.setAuthType(AuthType.USERNAME_LOGIN.getValue());
        org.mockito.Mockito.doReturn(interactiveUser).when(controllerSpy).getLoginUser();
        controllerSpy.uploadJar(dummyFiles, List.of(sourceJson), true, new MockHttpServletRequest());
        assertEquals(Boolean.FALSE, capturedUploadOnly.get(), "DAAS 交互登录无特殊头应触发停启流程(uploadOnly=false)");

        // 1b. 带 authorization header -> uploadOnlyRegistration == true
        MockHttpServletRequest withAuth = new MockHttpServletRequest();
        withAuth.addHeader("authorization", "Bearer tok");
        controllerSpy.uploadJar(dummyFiles, List.of(sourceJson), true, withAuth);
        assertEquals(Boolean.TRUE, capturedUploadOnly.get(), "带 authorization header 应走 uploadOnly=true");

        // 1c. 带 user_id header -> uploadOnlyRegistration == true
        MockHttpServletRequest withUserId = new MockHttpServletRequest();
        withUserId.addHeader("user_id", admin.tenantId());
        controllerSpy.uploadJar(dummyFiles, List.of(sourceJson), true, withUserId);
        assertEquals(Boolean.TRUE, capturedUploadOnly.get(), "带 user_id header 应走 uploadOnly=true");

        // 2. DBLock 分布式锁互斥：提前持锁 -> 并发注册同一连接器必须抛 Connector registration is already in progress
        String lockKey = "PkdSourceService.uploadPdk.io.tapdata." + pdkId;
        cleanupLockKeys.add(lockKey);
        ILock heldLock = DBLock.create(dbLockRepository, lockKey);
        assertTrue(heldLock.acquire("other-owner-" + tag, 60_000L).isYes());
        try {
            byte[] jar = TestArchiveHelper.createMinimalTextJar(Map.of("k", "v"));
            BizException lockEx = assertThrows(BizException.class,
                    () -> pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("lock.jar", jar)},
                            List.of(buildSource(pdkId, "Lock_" + tag, "1.0.0-SNAPSHOT", 10)), true, admin.user(), true));
            assertTrue(lockEx.getMessage().contains("Connector registration is already in progress"), lockEx.getMessage());
        } finally {
            heldLock.release("other-owner-" + tag);
        }

        // 3. 受影响任务停机顺序（普通 -> 日志挖掘 -> 心跳）与逆序重启、以及重启失败不吞异常
        ObjectId connId = seed.seedConnection(seed.uniqueName("pdk08-conn"), "ItConn08", "hash08-" + tag, Map.of(), admin.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("definitionPdkId", pdkId).append("definitionGroup", "io.tapdata")));

        ObjectId normalTaskId = seed.seedMigrateTask(seed.uniqueName("pdk08-mig"), TaskDto.STATUS_RUNNING, connId, connId, List.of("t1"), admin.user());
        ObjectId lcTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("pdk08-lc"))
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("dag", new Document("nodes", List.of(new Document("id", "lc1").append("connectionIds", List.of(connId.toHexString())))))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));
        ObjectId hbTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("pdk08-hb"))
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("dag", new Document("nodes", List.of(new Document("id", "hb1").append("connectionId", connId.toHexString()))))
                .append("user_id", admin.user().getUserId())
                .append("customId", admin.user().getCustomerId()));

        TaskService origTaskService = (TaskService) ReflectionTestUtils.getField(pkdSourceService, "taskService");
        List<ObjectId> pauseOrder = Collections.synchronizedList(new ArrayList<>());
        List<ObjectId> startOrder = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean failRestartOnNormal = new AtomicBoolean(false);

        TaskService mockTaskService = mock(TaskService.class, delegatesTo(origTaskService));
        doAnswer(inv -> {
            ObjectId tid = inv.getArgument(0);
            pauseOrder.add(tid);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", tid), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
            return null;
        }).when(mockTaskService).pause(any(ObjectId.class), any(UserDetail.class), eq(false));
        doAnswer(inv -> {
            ObjectId tid = inv.getArgument(0);
            startOrder.add(tid);
            if (failRestartOnNormal.get() && tid.equals(normalTaskId)) {
                throw new BizException("Simulated.Restart.Failure", "boom");
            }
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", tid), new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
            return null;
        }).when(mockTaskService).start(any(ObjectId.class), any(UserDetail.class));

        ReflectionTestUtils.setField(pkdSourceService, "taskService", mockTaskService);
        try {
            byte[] jar = TestArchiveHelper.createMinimalTextJar(Map.of("k", "order"));
            PdkSourceDto orderDto = buildSource(pdkId, "Order_" + tag, "1.0.0-SNAPSHOT", 10);
            pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("order-" + tag + ".jar", jar)},
                    List.of(orderDto), true, admin.user(), false);

            assertEquals(List.of(normalTaskId, lcTaskId, hbTaskId), pauseOrder,
                    "停机顺序必须为 普通任务 -> 日志挖掘 -> 心跳任务");
            assertEquals(List.of(hbTaskId, lcTaskId, normalTaskId), startOrder,
                    "重启顺序必须严格逆序：心跳任务 -> 日志挖掘 -> 普通任务");

            // 重启失败时绝不吞异常
            failRestartOnNormal.set(true);
            BizException restartEx = assertThrows(BizException.class,
                    () -> pkdSourceService.uploadPdk(new MultipartFile[]{jarFile("order-" + tag + ".jar", jar)},
                            List.of(orderDto), true, admin.user(), false));
            assertTrue(restartEx.getMessage().contains("could not be restarted"),
                    "重启失败必须向上抛出明确错误: " + restartEx.getMessage());
        } finally {
            ReflectionTestUtils.setField(pkdSourceService, "taskService", origTaskService);
        }
    }

    private PdkSourceDto buildSource(String pdkId, String name, String version, int apiBuildNumber) {
        PdkSourceDto dto = new PdkSourceDto();
        dto.setId(pdkId);
        dto.setName(name);
        dto.setRealName(name);
        dto.setGroup("io.tapdata");
        dto.setVersion(version);
        dto.setType("source_and_target");
        dto.setPdkAPIBuildNumber(apiBuildNumber);
        dto.setPdkAPIVersion("2.0." + apiBuildNumber);
        dto.setExpression("{}");
        return dto;
    }

    private MultipartFile jarFile(String name, byte[] bytes) {
        return new MockMultipartFile("file", name, "application/java-archive", bytes);
    }

    private Document findDefinition(String pdkId, String version, String customerId) {
        return mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                .find(new Document("pdkId", pdkId).append("version", version).append("customId", customerId))
                .first();
    }

    private boolean gridFsExists(ObjectId id) {
        return mongoTemplate.getCollection("fs.files").countDocuments(new Document("_id", id)) > 0;
    }

    private void safeDeleteGridFs(ObjectId id) {
        try {
            fileService.deleteFileById(id);
        } catch (Exception ignored) {
        }
    }

    private ObjectId storeGridFsWithDate(String filename, String pdkHash, int apiBuild, String md5, Date uploadDate) {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("pdkHash", pdkHash);
        meta.put("pdkAPIBuildNumber", apiBuild);
        meta.put("md5", md5);
        ObjectId id = fileService.storeFile(new ByteArrayInputStream(("payload-" + md5).getBytes(StandardCharsets.UTF_8)),
                filename, "application/java-archive", meta);
        mongoTemplate.getCollection("fs.files").updateOne(
                new Document("_id", id), new Document("$set", new Document("uploadDate", uploadDate)));
        return id;
    }

    private UserDetail cloneAsPublicUploader(UserDetail base, String email, String username) {
        UserDetail copy = new UserDetail(base.getUserId(), base.getCustomerId(), username, base.getPassword(),
                "DAAS", base.getAccessCode(), true, true, true, true, List.of(new SimpleGrantedAuthority("ADMIN")));
        copy.setEmail(email);
        copy.setExternalUserId(base.getExternalUserId());
        return copy;
    }

    private void clearCatalogCache() {
        Object ref = ReflectionTestUtils.getField(releaseCatalogService, "cacheEntry");
        if (ref instanceof AtomicReference<?> atomicRef) {
            atomicRef.set(null);
        }
    }

    private InProcessHttpMockServer startSimpleNexusMock(String bomVer, String artifactId, String ver) {
        InProcessHttpMockServer server = InProcessHttpMockServer.startHttp();
        String metaXml = "<metadata><versioning><release>" + bomVer + "</release></versioning></metadata>";
        String bomXml = "<project><properties><tapdata.connector." + artifactId + ".pdk.api.version>2.0.0</tapdata.connector."
                + artifactId + ".pdk.api.version></properties><dependencyManagement><dependencies>"
                + "<dependency><groupId>io.tapdata</groupId><artifactId>" + artifactId + "</artifactId><version>"
                + ver + "</version></dependency></dependencies></dependencyManagement></project>";
        server.whenGet("/io/tapdata/connectors-bom/maven-metadata.xml",
                InProcessHttpMockServer.ResponseSpec.text(200, metaXml));
        server.whenGet("/io/tapdata/connectors-bom/" + bomVer + "/connectors-bom-" + bomVer + ".pom",
                InProcessHttpMockServer.ResponseSpec.text(200, bomXml));
        server.setDefaultResponse(InProcessHttpMockServer.ResponseSpec.text(404, "not found"));
        return server;
    }

    private static String enc(String raw) {
        return URLEncoder.encode(raw, StandardCharsets.UTF_8);
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
