package com.tapdata.tm.it.harness;

import com.tapdata.tm.TMApplication;
import com.tapdata.tm.base.security.LoginUserResolver;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.utils.SpringContextHelper;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import jakarta.servlet.http.Cookie;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cache.CacheManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.zip.GZIPInputStream;

/**
 * TM 完整控制面 L1 / L2 集成测试统一基类（对标 tapstate ControlPlaneAssemblyIT）。
 *
 * <ul>
 *   <li>通过 {@link RequiresMongo} + {@link MongoTestGate} 统一供应真实 MongoDB（优先 DBForge，
 *       回退 {@code TAPDATA_IT_MONGO_URI}；本地缺库显式 SKIP，CI 缺库直接 FAIL）；</li>
 *   <li>JVM 级共享一个隔离数据库与 Spring Boot 随机端口上下文，退出时自动清理临时库；</li>
 *   <li>同时提供两套 HTTP 入口：
 *       <ul>
 *         <li>{@link #mockMvc} + {@link #asUser}：免鉴权直通 Controller/Advice/Service，适合高频业务 L1；</li>
 *         <li>{@link #httpGet}/{@link #httpPostJson}/{@link #httpRequest}：真实 HTTP 直连内嵌 Tomcat，
 *             完整经过 {@code AuthFilter} / Cookie / UA 链路，适合鉴权与跨组件 L2。</li>
 *       </ul>
 *   </li>
 *   <li>每个测试用例通过 {@link TmTestData} 播种并在 {@code @AfterEach} 精确清理，保持跨用例隔离。</li>
 * </ul>
 */
@RequiresMongo
@SpringBootTest(
        classes = TMApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.main.allow-circular-references=true",
                "spring.main.allow-bean-definition-overriding=true",
                "spring.jmx.enabled=false",
                "spring.data.mongodb.ssl=false",
                "tcm.url=http://127.0.0.1:1"
        }
)
public abstract class AbstractTmIntegrationTest {

    private static volatile String sharedBaseUri;
    private static volatile String sharedDbName;
    private static volatile String sharedDbUri;

    private static final HttpClient REAL_HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @LocalServerPort
    protected int localPort;

    @Autowired
    protected WebApplicationContext webApplicationContext;

    @Autowired
    protected MongoTemplate mongoTemplate;

    @Autowired(required = false)
    @Qualifier("caffeineCache")
    protected CacheManager caffeineCacheManager;

    protected MockMvc mockMvc;
    protected TmTestData seed;
    protected MultiTenantAuthFixture auth;

    @DynamicPropertySource
    static void registerMongoAndRuntimeProperties(DynamicPropertyRegistry registry) {
        String uri = ensureSharedDatabaseUri();
        registry.add("spring.data.mongodb.default.uri", () -> uri);
        registry.add("spring.data.mongodb.obs.uri", () -> uri);
        registry.add("spring.data.mongodb.log.uri", () -> uri);
        registry.add("spring.data.mongodb.ssl", () -> "false");
        registry.add("spring.main.allow-circular-references", () -> "true");
        registry.add("spring.jmx.enabled", () -> "false");
        registry.add("tcm.url", () -> "http://127.0.0.1:1");
    }

    private static String ensureSharedDatabaseUri() {
        if (sharedDbUri == null) {
            synchronized (AbstractTmIntegrationTest.class) {
                if (sharedDbUri == null) {
                    String baseUri = MongoTestGate.requireMongoUri();
                    String dbName = MongoTestGate.resolveDatabaseName(baseUri, "tapdata_tm_it");
                    String dbUri = MongoTestGate.withDatabase(baseUri, dbName);
                    sharedBaseUri = baseUri;
                    sharedDbName = dbName;
                    sharedDbUri = dbUri;
                    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                        try (var client = com.mongodb.client.MongoClients.create(sharedBaseUri)) {
                            MongoTestGate.cleanupDatabase(client, sharedBaseUri, sharedDbName);
                        } catch (Throwable ignored) {
                            // 退出钩子尽力清理
                        }
                    }, "tapdata-tm-it-db-cleanup"));
                }
            }
        }
        return sharedDbUri;
    }

    @BeforeEach
    void initTmHarness() {
        SpringContextHelper.applicationContext = webApplicationContext;
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        seed = new TmTestData(mongoTemplate, caffeineCacheManager);
        auth = new MultiTenantAuthFixture(seed);
    }

    @AfterEach
    void cleanupTmHarness() {
        if (seed != null) {
            seed.reset();
        }
    }

    protected String baseHttpUrl() {
        return "http://127.0.0.1:" + localPort;
    }

    /**
     * 真实 HTTP GET（走完整 Servlet Filter / AuthFilter / Cookie 链路）。
     */
    protected HttpResponse<String> httpGet(String path, Map<String, String> headers) {
        return httpRequest("GET", path, null, headers);
    }

    /**
     * 真实 HTTP POST JSON（走完整 Servlet Filter / AuthFilter / Cookie 链路）。
     */
    protected HttpResponse<String> httpPostJson(String path, String jsonBody, Map<String, String> headers) {
        return httpRequest("POST", path, jsonBody, headers);
    }

    /**
     * 真实 HTTP PUT JSON（走完整 Servlet Filter / AuthFilter / Cookie 链路）。
     */
    protected HttpResponse<String> httpPutJson(String path, String jsonBody, Map<String, String> headers) {
        return httpRequest("PUT", path, jsonBody, headers);
    }

    /**
     * 真实 HTTP PATCH JSON（走完整 Servlet Filter / AuthFilter / Cookie 链路）。
     */
    protected HttpResponse<String> httpPatchJson(String path, String jsonBody, Map<String, String> headers) {
        return httpRequest("PATCH", path, jsonBody, headers);
    }

    /**
     * 真实 HTTP GET 二进制字节流（用于下载 {@code .json.gz}、Excel {@code .xlsx}、PDK Jar、修复 SQL 等）。
     */
    protected HttpResponse<byte[]> httpGetBytes(String path, Map<String, String> headers) {
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + normalizedPath))
                .timeout(Duration.ofSeconds(30))
                .GET();
        applyHeadersWithDefaultBrowserUa(req, headers);
        try {
            return REAL_HTTP_CLIENT.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException e) {
            throw new IllegalStateException("真实 HTTP 二进制下载失败: GET " + normalizedPath, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("真实 HTTP 二进制下载被中断: GET " + normalizedPath, e);
        }
    }

    /**
     * 真实 HTTP {@code multipart/form-data} 文件上传（走完整 Tomcat {@code AuthFilter} 与 Spring {@code MultipartResolver}）。
     */
    protected HttpResponse<String> httpPostMultipart(
            String path,
            String fileField,
            String fileName,
            byte[] fileBytes,
            String fileContentType,
            Map<String, String> formFields,
            Map<String, String> headers) {
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        String boundary = "----TapDataItBoundary" + UUID.randomUUID().toString().replace("-", "");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            if (formFields != null) {
                for (Map.Entry<String, String> entry : formFields.entrySet()) {
                    if (entry.getValue() == null) {
                        continue;
                    }
                    out.write(("--" + boundary + "\r\n").getBytes(StandardCharsets.UTF_8));
                    out.write(("Content-Disposition: form-data; name=\"" + entry.getKey() + "\"\r\n\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(entry.getValue().getBytes(StandardCharsets.UTF_8));
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                }
            }
            out.write(("--" + boundary + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(("Content-Disposition: form-data; name=\"" + fileField + "\"; filename=\"" + fileName + "\"\r\n")
                    .getBytes(StandardCharsets.UTF_8));
            String effectiveType = (fileContentType != null && !fileContentType.isBlank())
                    ? fileContentType : "application/octet-stream";
            out.write(("Content-Type: " + effectiveType + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(fileBytes);
            out.write(("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("构建 multipart 请求体失败", e);
        }

        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + normalizedPath))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .POST(HttpRequest.BodyPublishers.ofByteArray(out.toByteArray()));
        applyHeadersWithDefaultBrowserUa(req, headers);
        try {
            return REAL_HTTP_CLIENT.send(req.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException("真实 HTTP Multipart 上传失败: POST " + normalizedPath, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("真实 HTTP Multipart 上传被中断: POST " + normalizedPath, e);
        }
    }

    /** 解压 GZIP 字节流为 UTF-8 字符串（配合 {@code /api/Task/batch/load} 导出脱敏断言）。 */
    protected static String gunzipToString(byte[] gzipBytes) {
        try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(gzipBytes))) {
            return new String(gis.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("解压 GZIP 内容失败（bytes=" + (gzipBytes == null ? 0 : gzipBytes.length) + "）", e);
        }
    }

    private static void applyHeadersWithDefaultBrowserUa(HttpRequest.Builder req, Map<String, String> headers) {
        boolean hasUserAgent = false;
        if (headers != null) {
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if ("user-agent".equalsIgnoreCase(entry.getKey())) {
                    hasUserAgent = true;
                }
                req.header(entry.getKey(), entry.getValue());
            }
        }
        if (!hasUserAgent) {
            req.header("User-Agent", DEFAULT_BROWSER_USER_AGENT);
        }
    }

    /**
     * 判断当前 JVM 是否以 {@code -Penterprise} 装配了 {@code tm-enterprise} 企业实现（而非 {@code tm-oss} 占位）。
     */
    public static boolean isEnterpriseRuntime() {
        try {
            Class<?> alarmImpl = Class.forName("com.tapdata.tm.alarm.service.impl.AlarmServiceImpl");
            return isFromEnterpriseJar(alarmImpl);
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    public static boolean isFromEnterpriseJar(Class<?> type) {
        if (type == null || type.getProtectionDomain() == null || type.getProtectionDomain().getCodeSource() == null) {
            return false;
        }
        String location = String.valueOf(type.getProtectionDomain().getCodeSource().getLocation());
        return location.contains("tm-enterprise") || location.contains("tapdata-enterprise");
    }

    protected static final String DEFAULT_BROWSER_USER_AGENT = "TapData-IT-Browser/1.0";
    protected static final String DEFAULT_AGENT_USER_AGENT = "FlowEngine/1.0";

    protected HttpResponse<String> httpRequest(
            String method, String path, String jsonBody, Map<String, String> headers) {
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + normalizedPath))
                .timeout(Duration.ofSeconds(30));
        boolean hasUserAgent = false;
        if (headers != null) {
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if ("user-agent".equalsIgnoreCase(entry.getKey())) {
                    hasUserAgent = true;
                }
                req.header(entry.getKey(), entry.getValue());
            }
        }
        // JDK HttpClient 默认发送 "Java-http-client/17"，会误命中 DataPermissionHelperImpl#isAgentReq() 的
        // contains("Java") 免鉴权分支；普通用户请求必须默认使用不含 Java/Node/FlowEngine 的浏览器 UA。
        if (!hasUserAgent) {
            req.header("User-Agent", DEFAULT_BROWSER_USER_AGENT);
        }
        if (jsonBody != null) {
            req.header("Content-Type", "application/json");
            req.method(method, HttpRequest.BodyPublishers.ofString(jsonBody));
        } else {
            req.method(method, HttpRequest.BodyPublishers.noBody());
        }
        try {
            return REAL_HTTP_CLIENT.send(req.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException("真实 HTTP 请求失败: " + method + " " + normalizedPath, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("真实 HTTP 请求被中断: " + method + " " + normalizedPath, e);
        }
    }

    protected static Map<String, String> bearerHeaders(String accessToken) {
        return bearerHeaders(accessToken, "en-US");
    }

    protected static Map<String, String> bearerHeaders(String accessToken, String acceptLanguage) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Authorization", "Bearer " + accessToken);
        if (acceptLanguage != null && !acceptLanguage.isBlank()) {
            headers.put("Accept-Language", acceptLanguage);
        }
        return headers;
    }

    protected static Map<String, String> agentBearerHeaders(String accessToken) {
        Map<String, String> headers = bearerHeaders(accessToken, "en-US");
        headers.put("User-Agent", DEFAULT_AGENT_USER_AGENT);
        return headers;
    }

    /**
     * 向 MockMvc 请求注入真实登录态（免造 JWT，直走真实 Controller / Advice / Service），
     * 并设置标准客户端 Locale（避免裸 {@code en} 找不到 {@code messages_en_US.properties} 导致业务码降级为 SystemError）。
     */
    protected static MockHttpServletRequestBuilder asUser(MockHttpServletRequestBuilder builder, UserDetail user) {
        return builder
                .locale(Locale.US)
                .header("Accept-Language", "en-US")
                .requestAttr(LoginUserResolver.LOGIN_USER_ATTRIBUTE, user);
    }

    protected static MockHttpServletRequestBuilder asUser(
            MockHttpServletRequestBuilder builder, UserDetail user, Locale locale, String langCookie) {
        MockHttpServletRequestBuilder enriched = builder
                .locale(locale != null ? locale : Locale.US)
                .header("Accept-Language", locale != null ? locale.toLanguageTag() : "en-US")
                .requestAttr(LoginUserResolver.LOGIN_USER_ATTRIBUTE, user);
        if (langCookie != null && !langCookie.isBlank()) {
            enriched.cookie(new Cookie("lang", langCookie));
        }
        return enriched;
    }

    /**
     * 条件轮询等待异步行为落盘或消息到达（统一委托 {@link ItAwait}，禁止业务测试类裸写固定 Thread.sleep）。
     */
    protected static void awaitUntil(Duration timeout, BooleanSupplier condition, String failureMessage) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(100), condition, failureMessage);
    }
}
