package com.tapdata.tm.pdk;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.ds.dto.PdkSourceDto;
import com.tapdata.tm.ds.service.impl.PdkReleaseCatalogService;
import com.tapdata.tm.ds.service.impl.PdkReleaseRegistrationService;
import com.tapdata.tm.ds.service.impl.PkdSourceService;
import com.tapdata.tm.file.service.FileService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import io.tapdata.registration.RegistrationTestConnector;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.TestArchiveHelper;
import io.tapdata.testsupport.util.TestTempDir;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.multipart.MultipartFile;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.Attributes;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Collectors;
import java.util.zip.ZipEntry;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-06.5（tapdata/tapdata-baseit#35，PR 改动触发，L2 跨组件）：
 * PdkReleaseCatalogService 对接进程内 HTTP Nexus 桩（BOM 解析、特殊映射、缓存防击穿、降级、XXE）、
 * downloadJar SHA-256/重定向/截断与 RESOURCE_IMPACT_CHANGED 复检、以及引擎按需拉取与 /checkMd5/v3 重试闭环。
 */
@Tag("tm-l2")
@DisplayName("TM-06.5 Release Catalog BOM、SHA-256 校验、在途资源变更与按需下载重试（L2 跨组件）")
class PdkReleaseCatalogAndDownloadCrossComponentIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private PdkReleaseCatalogService releaseCatalogService;

    @Autowired
    private PdkReleaseRegistrationService registrationService;

    @Autowired
    private PkdSourceService pkdSourceService;

    @Autowired
    private FileService fileService;

    private Object origRepoUrl;
    private final List<String> cleanupPdkIds = new ArrayList<>();
    private final List<String> cleanupJobIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        origRepoUrl = ReflectionTestUtils.getField(releaseCatalogService, "repositoryUrl");
        clearCatalogCache();
    }

    @AfterEach
    void tearDown() {
        ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", origRepoUrl);
        clearCatalogCache();
        for (String pdkId : cleanupPdkIds) {
            List<Document> defs = new ArrayList<>();
            mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                    .find(new Document("pdkId", pdkId)).into(defs);
            for (Document def : defs) {
                Object jarRid = def.get("jarRid");
                if (jarRid instanceof String s && ObjectId.isValid(s)) {
                    try {
                        fileService.deleteFileById(new ObjectId(s));
                    } catch (Exception ignored) {
                    }
                }
            }
            mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).deleteMany(new Document("pdkId", pdkId));
        }
        cleanupPdkIds.clear();
        for (String jobId : cleanupJobIds) {
            mongoTemplate.getCollection("pdkRegistrationJobs").deleteMany(new Document("_id", jobId));
        }
        cleanupJobIds.clear();
    }

    @Test
    @DisplayName("TM-06.5-09 / TM-08-04 PdkReleaseCatalogService：BOM 解析、特殊映射、缓存防击穿、故障降级与 XXE 防护")
    void tm06_5_09_shouldParseBomSpecialMappingsGuardCacheStampedeFallbackAndBlockXxe() throws Exception {
        // 1. release 非法回退 latest；校验特殊映射与纯数字 semver 规则（拒绝 -SNAPSHOT/-RC 与非 io.tapdata）
        try (InProcessHttpMockServer nexus = InProcessHttpMockServer.startHttp()) {
            String metaFallback = "<metadata><versioning><release>3.0-SNAPSHOT</release><latest>2.5.1</latest></versioning></metadata>";
            String bomXml = """
                    <project>
                      <properties>
                        <tapdata.connector.mssql-connector.pdk.api.version>2.1.0</tapdata.connector.mssql-connector.pdk.api.version>
                        <tapdata.connector.mongodb-lower-connector.pdk.api.version>2.0.5</tapdata.connector.mongodb-lower-connector.pdk.api.version>
                      </properties>
                      <dependencyManagement><dependencies>
                        <dependency><groupId>io.tapdata</groupId><artifactId>mssql-connector</artifactId><version>1.2.3</version></dependency>
                        <dependency><groupId>io.tapdata</groupId><artifactId>mongodb-lower-connector</artifactId><version>1.0.9</version></dependency>
                        <dependency><groupId>io.tapdata</groupId><artifactId>opengauss-connector</artifactId><version>2.0</version></dependency>
                        <dependency><groupId>io.tapdata</groupId><artifactId>mysql-connector</artifactId><version>1.5.0-SNAPSHOT</version></dependency>
                        <dependency><groupId>io.tapdata</groupId><artifactId>postgres-connector</artifactId><version>1.5.0-RC1</version></dependency>
                        <dependency><groupId>org.other</groupId><artifactId>oracle-connector</artifactId><version>1.0.0</version></dependency>
                      </dependencies></dependencyManagement>
                    </project>
                    """;
            nexus.whenGet("/io/tapdata/connectors-bom/maven-metadata.xml",
                    InProcessHttpMockServer.ResponseSpec.text(200, metaFallback));
            nexus.whenGet("/io/tapdata/connectors-bom/2.5.1/connectors-bom-2.5.1.pom",
                    InProcessHttpMockServer.ResponseSpec.text(200, bomXml));

            ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", nexus.baseUrl() + "/");
            List<Map<String, Object>> releases = releaseCatalogService.findLatestReleases();
            Map<String, String> artifactToPdk = releases.stream()
                    .collect(Collectors.toMap(r -> String.valueOf(r.get("artifactId")), r -> String.valueOf(r.get("pdkId"))));

            assertAll("BOM 回退 latest、特殊映射与纯数字版本过滤",
                    () -> assertEquals(3, releases.size(), "必须拒绝 -SNAPSHOT/-RC 与非 io.tapdata: " + releases),
                    () -> assertEquals("sqlserver", artifactToPdk.get("mssql-connector")),
                    () -> assertEquals("mongodb3", artifactToPdk.get("mongodb-lower-connector")),
                    () -> assertEquals("open-gauss", artifactToPdk.get("opengauss-connector")),
                    () -> assertFalse(artifactToPdk.containsKey("mysql-connector")),
                    () -> assertFalse(artifactToPdk.containsKey("postgres-connector")),
                    () -> assertEquals("2.5.1", releases.get(0).get("bomVersion"))
            );

            // 2. 5 分钟缓存期复用（二次调用幂等，不新增 HTTP 请求）
            int reqsAfterFirst = nexus.requests().size();
            List<Map<String, Object>> cached = releaseCatalogService.findLatestReleases();
            assertEquals(releases, cached);
            assertEquals(reqsAfterFirst, nexus.requests().size(), "5 分钟缓存期内必须直接复用，不重复访问 Nexus");

            // 3. 缓存过期后 Nexus 500 故障 -> 自动降级返回旧缓存
            expireCatalogCache();
            nexus.clearAll();
            nexus.setDefaultResponse(InProcessHttpMockServer.ResponseSpec.text(500, "nexus down"));
            List<Map<String, Object>> fallback = releaseCatalogService.findLatestReleases();
            assertEquals(releases, fallback, "缓存过期且 Nexus 故障时必须降级返回旧缓存");
        }

        // 4. release 与 latest 均非法 -> 抛 IllegalStateException
        clearCatalogCache();
        try (InProcessHttpMockServer badVerNexus = InProcessHttpMockServer.startHttp()) {
            badVerNexus.whenGet("/io/tapdata/connectors-bom/maven-metadata.xml",
                    InProcessHttpMockServer.ResponseSpec.text(200,
                            "<metadata><versioning><release>1.0-SNAPSHOT</release><latest>1.0-RC1</latest></versioning></metadata>"));
            ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", badVerNexus.baseUrl() + "/");
            IllegalStateException ex = assertThrows(IllegalStateException.class, () -> releaseCatalogService.findLatestReleases());
            assertTrue(ex.getCause() != null && ex.getCause().getMessage().contains("no formal release version"),
                    "双非法版本号必须抛 no formal release version: " + ex);
        }

        // 5. XXE 防护：含 DOCTYPE XML 被直接拒绝
        clearCatalogCache();
        try (InProcessHttpMockServer xxeNexus = InProcessHttpMockServer.startHttp()) {
            String xxeXml = "<?xml version=\"1.0\"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM \"file:///etc/passwd\">]>"
                    + "<metadata><versioning><release>&xxe;</release></versioning></metadata>";
            xxeNexus.whenGet("/io/tapdata/connectors-bom/maven-metadata.xml",
                    InProcessHttpMockServer.ResponseSpec.text(200, xxeXml));
            ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", xxeNexus.baseUrl() + "/");
            IllegalStateException xxeEx = assertThrows(IllegalStateException.class, () -> releaseCatalogService.findLatestReleases());
            assertTrue(xxeEx.getCause() != null && xxeEx.getCause().getMessage().toLowerCase().contains("doctype"),
                    "含 DOCTYPE 的 XXE XML 必须被拒绝: " + xxeEx.getCause());
        }

        // 6. 首次加载防击穿：第一个调用持锁加载中时，并发第二调用不排队直接 fail-fast 抛加载中
        clearCatalogCache();
        CountDownLatch enteredFirst = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        try (InProcessHttpMockServer slowNexus = InProcessHttpMockServer.startHttp()) {
            slowNexus.handle("GET", "/io/tapdata/connectors-bom/maven-metadata.xml", req -> {
                enteredFirst.countDown();
                try {
                    releaseFirst.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return InProcessHttpMockServer.ResponseSpec.text(200,
                        "<metadata><versioning><release>1.0.0</release></versioning></metadata>");
            });
            slowNexus.whenGet("/io/tapdata/connectors-bom/1.0.0/connectors-bom-1.0.0.pom",
                    InProcessHttpMockServer.ResponseSpec.text(200,
                            "<project><dependencyManagement><dependencies>"
                                    + "<dependency><groupId>io.tapdata</groupId><artifactId>mysql-connector</artifactId><version>1.0.0</version></dependency>"
                                    + "</dependencies></dependencyManagement></project>"));
            ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", slowNexus.baseUrl() + "/");

            CompletableFuture<List<Map<String, Object>>> firstCall =
                    CompletableFuture.supplyAsync(() -> releaseCatalogService.findLatestReleases());
            assertTrue(enteredFirst.await(5, TimeUnit.SECONDS), "首次加载未进入 Nexus HTTP 请求");

            IllegalStateException stampedeEx = assertThrows(IllegalStateException.class,
                    () -> releaseCatalogService.findLatestReleases());
            assertTrue(stampedeEx.getMessage().contains("Connector release catalog is loading"),
                    "首次并发必须 fail-fast 拒绝排队: " + stampedeEx.getMessage());

            releaseFirst.countDown();
            assertEquals(1, firstCall.get(5, TimeUnit.SECONDS).size());
        } finally {
            releaseFirst.countDown();
        }
    }

    @Test
    @DisplayName("TM-06.5-10 downloadJar SHA-256 校验、重定向与截断阻断，及在途资源变化触发 RESOURCE_IMPACT_CHANGED")
    void tm06_5_10_shouldVerifySha256RedirectTruncationAndResourceImpactChangedRecheck() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk10-" + tag);
        byte[] realConnectorJar = buildLoadableConnectorJar();
        String goodSha256 = TestArchiveHelper.sha256Hex(realConnectorJar);
        Map<String, Object> release = Map.of("artifactId", "mysql-connector", "version", "1.0.3", "pdkId", "mysql");
        String jarPath = "/io/tapdata/mysql-connector/1.0.3/mysql-connector-1.0.3.jar";

        try (TestTempDir tmp = TestTempDir.create("pdk-dl")) {
            // 1. 合法 Jar + 正确 SHA-256 成功；错误 SHA-256 删除临时文件并抛错；302 重定向与 404 阻断
            try (InProcessHttpMockServer nexus = InProcessHttpMockServer.startHttp()) {
                // InProcessHttpMockServer ResponseSpec 仅传字符串，二进制 JAR 用专用 RawHttpServer 伺服以保字节零失真
                nexus.whenGet(jarPath, InProcessHttpMockServer.ResponseSpec.withHeaders(
                        302, "", Map.of("Location", nexus.url("/redirected.jar"))));
                ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl", nexus.baseUrl() + "/");

                Path redirTarget = tmp.path().resolve("redir.jar");
                IllegalStateException redirEx = assertThrows(IllegalStateException.class,
                        () -> releaseCatalogService.downloadJar(release, redirTarget, p -> {}));
                assertTrue(redirEx.getMessage().contains("HTTP 302"), redirEx.getMessage());
                assertFalse(Files.exists(redirTarget), "302 失败必须删除临时文件");

                nexus.clearAll();
                nexus.whenGet(jarPath, InProcessHttpMockServer.ResponseSpec.text(404, "missing"));
                Path notFoundTarget = tmp.path().resolve("nf.jar");
                IllegalStateException nfEx = assertThrows(IllegalStateException.class,
                        () -> releaseCatalogService.downloadJar(release, notFoundTarget, p -> {}));
                assertTrue(nfEx.getMessage().contains("HTTP 404"), nfEx.getMessage());
                assertFalse(Files.exists(notFoundTarget));
            }

            // 2. 用原始 Socket 伺服精确二进制 JAR 与错误 SHA-256、截断 Content-Length，以及动态触发 RESOURCE_IMPACT_CHANGED
            // 2a. 截断 Content-Length 响应检测
            Path truncTarget = tmp.path().resolve("trunc.jar");
            try (ServerSocket truncServer = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
                CompletableFuture<Void> serveTrunc = CompletableFuture.runAsync(() -> {
                    try (Socket s = truncServer.accept()) {
                        drainHttpRequest(s);
                        OutputStream out = s.getOutputStream();
                        out.write(("HTTP/1.1 200 OK\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                        out.write(new byte[64]);
                        out.flush();
                    } catch (Exception ignored) {
                    }
                });
                ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl",
                        "http://127.0.0.1:" + truncServer.getLocalPort() + "/");
                IllegalStateException truncEx = assertThrows(IllegalStateException.class,
                        () -> releaseCatalogService.downloadJar(release, truncTarget, p -> {}));
                assertTrue(truncEx.getMessage().contains("Content-Length"), truncEx.getMessage());
                assertFalse(Files.exists(truncTarget), "截断流失败必须删除临时文件");
                serveTrunc.get(5, TimeUnit.SECONDS);
            }

            // 2b. 错误 SHA-256 校验失败删临时文件 + 异步注册下载完成后在途资源变化 -> RESOURCE_IMPACT_CHANGED
            AtomicReference<String> servedSha = new AtomicReference<>("0000000000000000000000000000000000000000000000000000000000000000");
            AtomicBoolean injectRunningTaskOnJarDownload = new AtomicBoolean(false);
            ObjectId connId = seed.seedConnection(seed.uniqueName("pdk10-conn"), "MySQL", "hash-pdk10-" + tag, Map.of(), admin.user());
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                    new Document("_id", connId),
                    new Document("$set", new Document("definitionPdkId", "mysql").append("definitionGroup", "io.tapdata")));

            com.sun.net.httpserver.HttpServer rawBinaryServer = com.sun.net.httpserver.HttpServer.create(
                    new java.net.InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            try {
                rawBinaryServer.createContext("/", exchange -> {
                    String path = exchange.getRequestURI().getPath();
                    byte[] body;
                    int status = 200;
                    if (path.endsWith("/maven-metadata.xml")) {
                        body = "<metadata><versioning><release>1.0.3</release></versioning></metadata>".getBytes(StandardCharsets.UTF_8);
                    } else if (path.endsWith(".pom")) {
                        body = ("<project><dependencyManagement><dependencies>"
                                + "<dependency><groupId>io.tapdata</groupId><artifactId>mysql-connector</artifactId><version>1.0.3</version></dependency>"
                                + "</dependencies></dependencyManagement></project>").getBytes(StandardCharsets.UTF_8);
                    } else if (path.endsWith(".jar")) {
                        if (injectRunningTaskOnJarDownload.compareAndSet(true, false)) {
                            // 模拟下载过程中用户启动了引用该连接器的任务，触发下载后复检
                            seed.seedMigrateTask(seed.uniqueName("pdk10-inflight"), TaskDto.STATUS_RUNNING,
                                    connId, connId, List.of("t1"), admin.user());
                        }
                        body = realConnectorJar;
                    } else if (path.endsWith(".sha256")) {
                        body = (servedSha.get() + "  mysql-connector-1.0.3.jar\n").getBytes(StandardCharsets.UTF_8);
                    } else {
                        status = 404;
                        body = "not found".getBytes(StandardCharsets.UTF_8);
                    }
                    exchange.sendResponseHeaders(status, body.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(body);
                    }
                });
                rawBinaryServer.start();
                ReflectionTestUtils.setField(releaseCatalogService, "repositoryUrl",
                        "http://127.0.0.1:" + rawBinaryServer.getAddress().getPort() + "/");
                clearCatalogCache();

                // SHA-256 不一致 -> 删临时文件并报错
                Path badShaTarget = tmp.path().resolve("bad-sha.jar");
                IllegalStateException shaEx = assertThrows(IllegalStateException.class,
                        () -> releaseCatalogService.downloadJar(release, badShaTarget, p -> {}));
                assertTrue(shaEx.getMessage().contains("checksum does not match Nexus SHA-256"), shaEx.getMessage());
                assertFalse(Files.exists(badShaTarget), "SHA-256 不一致必须删除临时 Jar");

                // 切换为正确 SHA-256 并开启下载期注入在途任务 -> 异步注册终态 failed + errorCode=RESOURCE_IMPACT_CHANGED
                servedSha.set(goodSha256);
                injectRunningTaskOnJarDownload.set(true);
                Map<String, Object> job = registrationService.startRegistration(
                        "mysql-connector", "mysql", false, false, admin.user());
                String jobId = String.valueOf(job.get("jobId"));
                cleanupJobIds.add(jobId);

                awaitUntil(Duration.ofSeconds(15), () -> {
                    Document d = seed.findDocById("pdkRegistrationJobs", jobId);
                    return d != null && ("completed".equals(d.getString("status")) || "failed".equals(d.getString("status")));
                }, "异步注册任务未在 15s 内收敛至终态");

                Map<String, Object> finalJob = registrationService.getRegistrationJob(jobId, admin.user());
                assertEquals("failed", finalJob.get("status"), "下载期间在途资源变化必须中止注册: " + finalJob);
                assertEquals("RESOURCE_IMPACT_CHANGED", finalJob.get("errorCode"), "必须标记精确 errorCode: " + finalJob);
            } finally {
                rawBinaryServer.stop(0);
            }
        }
    }

    @Test
    @DisplayName("TM-06.5-11 / TM-08-05 引擎按需直连 TM /jar/v2 与 /checkMd5/v3：buildNumber 兼容选择、损坏重试闭环与 needRetry=false")
    void tm06_5_11_shouldSelectCompatibleBuildNumberRetryCorruptDownloadAndSkipCheckWhenNoRetry() throws Exception {
        String tag = shortTag();
        String pdkId = "it-pdk11-" + tag;
        cleanupPdkIds.add(pdkId);
        MultiTenantAuthFixture.Identity admin = auth.admin("pdk11-" + tag);

        String fileName = "it-engine-pdk-" + tag + ".jar";
        byte[] jarBuild10 = TestArchiveHelper.createMinimalTextJar(Map.of("build", "10-" + tag));
        byte[] jarBuild20 = TestArchiveHelper.createMinimalTextJar(Map.of("build", "20-" + tag));
        String md5Build10 = TestArchiveHelper.md5Hex(jarBuild10);
        String md5Build20 = TestArchiveHelper.md5Hex(jarBuild20);

        PdkSourceDto dto10 = buildSource(pdkId, "EngPdk_" + tag, "1.0.0", 10);
        PdkSourceDto dto20 = buildSource(pdkId, "EngPdk_" + tag, "1.0.0", 20);
        pkdSourceService.uploadPdk(new MultipartFile[]{new MockMultipartFile("file", fileName, "application/java-archive", jarBuild10)},
                List.of(dto10), false, admin.user(), true);
        pkdSourceService.uploadPdk(new MultipartFile[]{new MockMultipartFile("file", fileName, "application/java-archive", jarBuild20)},
                List.of(dto20), true, admin.user(), true);

        Document def10 = mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                .find(new Document("pdkId", pdkId).append("pdkAPIBuildNumber", 10)).first();
        assertNotNull(def10);
        String pdkHash = def10.getString("pdkHash");

        // 1. pdkBuildNumber 兼容选择：入参 15 命中 <=15 的 build=10；入参 25 命中 build=20
        HttpResponse<byte[]> dl15 = httpGetBytes(
                "/api/pdk/jar/v2?pdkHash=" + enc(pdkHash) + "&pdkBuildNumber=15", admin.bearerHeaders());
        HttpResponse<byte[]> dl25 = httpGetBytes(
                "/api/pdk/jar/v2?pdkHash=" + enc(pdkHash) + "&pdkBuildNumber=25", admin.bearerHeaders());
        assertEquals(md5Build10, TestArchiveHelper.md5Hex(dl15.body()), "buildNumber=15 必须选择 build<=15 的 build=10 包");
        assertEquals(md5Build20, TestArchiveHelper.md5Hex(dl25.body()), "buildNumber=25 必须选择 build=20 包");

        // 2. 端到端闭环（精确对齐 PdkUtil#downloadPdkFileIfNeed）：
        //    首轮落盘损坏 -> /checkMd5/v3 不符删文件 -> 第二轮从真 TM /jar/v2 重下 -> /checkMd5/v3 一致收敛退出
        try (TestTempDir tmp = TestTempDir.create("pdk-util-loop")) {
            Path localJar = tmp.path().resolve(fileName);
            AtomicInteger downloadCalls = new AtomicInteger(0);
            AtomicInteger md5CheckCalls = new AtomicInteger(0);

            int attempts = runEngineDownloadLoop(pdkHash, fileName, 15, localJar, admin.bearerHeaders(),
                    true, true, downloadCalls, md5CheckCalls);
            assertAll("首轮损坏触发自动删文件重下直至与 /checkMd5/v3 一致",
                    () -> assertEquals(2, attempts, "首轮损坏后第 2 轮重下必须收敛"),
                    () -> assertEquals(2, downloadCalls.get()),
                    () -> assertEquals(2, md5CheckCalls.get()),
                    () -> assertEquals(md5Build10, TestArchiveHelper.md5Hex(Files.readAllBytes(localJar)))
            );

            // 3. needRetry=false 时跳过 /checkMd5/v3 复检直接结束
            Path noRetryJar = tmp.path().resolve("noretry-" + fileName);
            AtomicInteger noRetryDl = new AtomicInteger(0);
            AtomicInteger noRetryMd5 = new AtomicInteger(0);
            int noRetryAttempts = runEngineDownloadLoop(pdkHash, fileName, 25, noRetryJar, admin.bearerHeaders(),
                    false, false, noRetryDl, noRetryMd5);
            assertAll("needRetry=false 跳过 MD5 复检",
                    () -> assertEquals(1, noRetryAttempts),
                    () -> assertEquals(1, noRetryDl.get()),
                    () -> assertEquals(0, noRetryMd5.get()),
                    () -> assertEquals(md5Build20, TestArchiveHelper.md5Hex(Files.readAllBytes(noRetryJar)))
            );
        }
    }

    /** 精确复刻 PdkUtil#downloadPdkFileIfNeed(L80-141) 对真 TM /jar/v2 与 /checkMd5/v3 的重试状态机。 */
    private int runEngineDownloadLoop(
            String pdkHash, String fileName, int buildNumber, Path localFile,
            Map<String, String> headers, boolean needRetry, boolean corruptFirstAttempt,
            AtomicInteger downloadCalls, AtomicInteger md5CheckCalls) throws Exception {
        boolean needDownload = true;
        int retries = 0;
        while (needDownload && retries < 3) {
            if (!Files.isRegularFile(localFile)) {
                int call = downloadCalls.incrementAndGet();
                HttpResponse<byte[]> dl = httpGetBytes(
                        "/api/pdk/jar/v2?pdkHash=" + enc(pdkHash) + "&pdkBuildNumber=" + buildNumber, headers);
                assertEquals(200, dl.statusCode());
                byte[] bytes = dl.body();
                if (corruptFirstAttempt && call == 1) {
                    bytes = "corrupted-stream-bytes".getBytes(StandardCharsets.UTF_8);
                }
                Files.write(localFile, bytes);
            }
            if (needRetry) {
                md5CheckCalls.incrementAndGet();
                HttpResponse<String> check = httpGet(
                        "/api/pdk/checkMd5/v3?pdkHash=" + enc(pdkHash)
                                + "&pdkBuildNumber=" + buildNumber + "&fileName=" + enc(fileName), headers);
                assertEquals(200, check.statusCode());
                String serverMd5 = MAPPER.readTree(check.body()).path("data").asText(null);
                String localMd5 = TestArchiveHelper.md5Hex(Files.readAllBytes(localFile));
                if (serverMd5 != null && !serverMd5.equals(localMd5)) {
                    Files.deleteIfExists(localFile);
                    needDownload = true;
                } else {
                    needDownload = false;
                }
            } else {
                needDownload = false;
            }
            retries++;
        }
        return retries;
    }

    private byte[] buildLoadableConnectorJar() throws Exception {
        Map<String, byte[]> entries = new LinkedHashMap<>();
        entries.put("spec_mysql.json", ("{\"properties\":{\"id\":\"mysql\",\"name\":\"MySQL\",\"realName\":\"MySQL\","
                + "\"icon\":\"assets/mysql.png\",\"tags\":[\"Database\"]},"
                + "\"messages\":{\"default\":\"en_US\",\"en_US\":{\"doc\":\"docs/mysql_en_US.md\"}}}")
                .getBytes(StandardCharsets.UTF_8));
        entries.put("docs/mysql_en_US.md", "# MySQL".getBytes(StandardCharsets.UTF_8));
        entries.put("assets/mysql.png", new byte[]{1, 2, 3});
        String classPath = RegistrationTestConnector.class.getName().replace('.', '/') + ".class";
        try (InputStream is = RegistrationTestConnector.class.getClassLoader().getResourceAsStream(classPath)) {
            assertNotNull(is, "找不到测试连接器字节码: " + classPath);
            entries.put(classPath, is.readAllBytes());
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, "1.0.3");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VENDOR, "io.tapdata");
        manifest.getMainAttributes().putValue("Authentication", "GA");
        manifest.getMainAttributes().putValue("PDK-API-Version", "2.0.0");
        try (JarOutputStream jos = new JarOutputStream(output, manifest)) {
            for (Map.Entry<String, byte[]> e : entries.entrySet()) {
                jos.putNextEntry(new ZipEntry(e.getKey()));
                jos.write(e.getValue());
                jos.closeEntry();
            }
        }
        return output.toByteArray();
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

    private void clearCatalogCache() {
        Object ref = ReflectionTestUtils.getField(releaseCatalogService, "cacheEntry");
        if (ref instanceof AtomicReference<?> atomicRef) {
            atomicRef.set(null);
        }
    }

    private void expireCatalogCache() {
        Object ref = ReflectionTestUtils.getField(releaseCatalogService, "cacheEntry");
        if (ref instanceof AtomicReference<?> atomicRef && atomicRef.get() != null) {
            ReflectionTestUtils.setField(atomicRef.get(), "timestamp", 0L);
        }
    }

    private static void drainHttpRequest(Socket socket) throws Exception {
        InputStream in = socket.getInputStream();
        byte[] buf = new byte[1024];
        StringBuilder sb = new StringBuilder();
        while (!sb.toString().contains("\r\n\r\n")) {
            int n = in.read(buf);
            if (n <= 0) break;
            sb.append(new String(buf, 0, n, StandardCharsets.US_ASCII));
        }
    }

    private static String enc(String raw) {
        return URLEncoder.encode(raw, StandardCharsets.UTF_8);
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
