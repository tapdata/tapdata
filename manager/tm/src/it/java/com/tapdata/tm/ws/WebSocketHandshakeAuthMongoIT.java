package com.tapdata.tm.ws;

import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.ws.config.WebSocketAuthHandshakeInterceptor;
import com.tapdata.tm.ws.dto.WebSocketInfo;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import io.tapdata.testsupport.util.ItAssertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketSession;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * TM-05.1（tapdata/tapdata-baseit#24，PR 必跑，L1 真 Mongo）：
 * /ws/agent 与 /ws/cluster/ 5 级凭证优先级、多源 Token 冲突、Cookie Origin 门控、
 * URL Token COMPAT/WARN/REJECT 响应头、非 Servlet 拦截与 getAttr/queryStr2Map 缺陷防线。
 */
@Tag("tm-l1")
@DisplayName("TM-05.1 /ws/agent 5 级握手鉴权、Origin 门控与参数边界（L1 真 Mongo）")
class WebSocketHandshakeAuthMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private WebSocketAuthHandshakeInterceptor handshakeInterceptor;

    @Autowired
    private WebSocketServer webSocketServer;

    private Object origInterceptorMode;
    private Object origServerMode;
    private Object origAllowedOrigins;
    private final java.util.List<String> cleanupAgentIds = new java.util.ArrayList<>();

    @BeforeEach
    void captureOriginalAuthSettings() {
        origInterceptorMode = ReflectionTestUtils.getField(handshakeInterceptor, "urlTokenModeValue");
        origServerMode = ReflectionTestUtils.getField(webSocketServer, "urlTokenModeValue");
        origAllowedOrigins = ReflectionTestUtils.getField(handshakeInterceptor, "websocketAllowedOrigins");
    }

    @AfterEach
    void restoreOriginalAuthSettings() {
        ReflectionTestUtils.setField(handshakeInterceptor, "urlTokenModeValue", origInterceptorMode);
        ReflectionTestUtils.setField(webSocketServer, "urlTokenModeValue", origServerMode);
        ReflectionTestUtils.setField(handshakeInterceptor, "websocketAllowedOrigins", origAllowedOrigins);
        for (String agentId : cleanupAgentIds) {
            WebSocketInfo info = WebSocketManager.getSessionByUid(agentId);
            if (info != null) {
                try {
                    if (info.getSession() != null && info.getSession().isOpen()) {
                        info.getSession().close();
                    }
                } catch (Exception ignored) {
                }
                WebSocketManager.removeSession(info.getId());
            }
        }
        cleanupAgentIds.clear();
    }

    @Test
    @DisplayName("TM-05.1-01 / TM-03-01 5 级凭证优先级、多源 Token 冲突、非法 Bearer 与 user_id 旁路边界")
    void tm05_1_01_shouldEnforceFiveLevelPriorityConflictInvalidBearerAndUserIdBypass() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity u1 = auth.regularUser("ws-u1-" + tag);
        MultiTenantAuthFixture.Identity u2 = auth.regularUser("ws-u2-" + tag);
        MultiTenantAuthFixture.Identity u3 = auth.regularUser("ws-u3-" + tag);
        MultiTenantAuthFixture.Identity u4 = auth.regularUser("ws-u4-" + tag);
        MultiTenantAuthFixture.Identity u5 = auth.regularUser("ws-u5-" + tag);

        // 1. 5 级凭证各自可解析为对应用户：user_id > Bearer > access_token > Cookie > Query
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, "ws-p1-" + tag)
                .header("user_id", u1.tenantId()), "ws-p1-" + tag, u1.user().getUserId());
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, "ws-p2-" + tag)
                .bearerToken(u2.accessToken()), "ws-p2-" + tag, u2.user().getUserId());
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, "ws-p3-" + tag)
                .header("access_token", u3.accessToken()), "ws-p3-" + tag, u3.user().getUserId());
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, "ws-p4-" + tag)
                .header("Cookie", "access_token=" + u4.accessToken())
                .header("Origin", "http://127.0.0.1:" + localPort), "ws-p4-" + tag, u4.user().getUserId());
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, "ws-p5-" + tag)
                .query("access_token", u5.accessToken()), "ws-p5-" + tag, u5.user().getUserId());

        // 同值叠加不冲突；优先级按 Bearer > Query（Header-wins）
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, "ws-pri-bq-" + tag)
                .bearerToken(u2.accessToken())
                .query("access_token", u5.accessToken()), "ws-pri-bq-" + tag, u2.user().getUserId());

        // 2. Bearer 与 access_token header 或 Cookie 冲突 -> 严格 401
        assertHandshakeStatus("/ws/agent?agentId=ws-conf-h-" + tag,
                Map.of("Authorization", "Bearer " + u2.accessToken(), "access_token", u3.accessToken()), 401);
        assertHandshakeStatus("/ws/agent?agentId=ws-conf-c-" + tag,
                Map.of("Authorization", "Bearer " + u2.accessToken(),
                        "Cookie", "access_token=" + u4.accessToken(),
                        "Origin", "http://127.0.0.1:" + localPort), 401);

        // 3. 仅 Authorization: Bearer 缺令牌或含空白字符 -> 严格 401 (INVALID_BEARER)
        assertHandshakeStatus("/ws/agent?agentId=ws-inv-1-" + tag,
                Map.of("Authorization", "Bearer"), 401);
        assertHandshakeStatus("/ws/agent?agentId=ws-inv-2-" + tag,
                Map.of("Authorization", "Bearer   "), 401);
        assertHandshakeStatus("/ws/agent?agentId=ws-inv-3-" + tag,
                Map.of("Authorization", "Bearer tok1 tok2"), 401);

        // 4. 显式验证 user_id Header 最高优先级旁路：即便同时带冲突 Bearer + 非法 Origin 仍放行并解析为 user_id 对应用户
        String bypassAgent = "ws-bypass-" + tag;
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, bypassAgent)
                .header("user_id", u1.tenantId())
                .header("Authorization", "Bearer " + u2.accessToken())
                .header("access_token", u3.accessToken())
                .header("Origin", "http://evil.invalid"), bypassAgent, u1.user().getUserId());
    }

    @Test
    @DisplayName("TM-05.1-02 / TM-03-02 Cookie 鉴权 Origin 门控精细矩阵与双 Cookie 名解析")
    void tm05_1_02_shouldEnforceCookieOriginMatrixAndBothCookieNames() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity userA = auth.regularUser("ws-ck-a-" + tag);
        MultiTenantAuthFixture.Identity userB = auth.regularUser("ws-ck-b-" + tag);

        for (String cookieHeader : new String[]{
                "access_token=" + userA.accessToken(),
                "TAPDATA_ACCESS_TOKEN=" + userB.accessToken()
        }) {
            // 缺 Origin / null / 畸形 URI / 非同 host -> 一律 401
            assertHandshakeStatus("/ws/agent?agentId=ck-no-org-" + tag,
                    Map.of("Cookie", cookieHeader), 401);
            assertHandshakeStatus("/ws/agent?agentId=ck-null-org-" + tag,
                    Map.of("Cookie", cookieHeader, "Origin", "null"), 401);
            assertHandshakeStatus("/ws/agent?agentId=ck-bad-uri-" + tag,
                    Map.of("Cookie", cookieHeader, "Origin", "://malformed-origin"), 401);
            assertHandshakeStatus("/ws/agent?agentId=ck-evil-host-" + tag,
                    Map.of("Cookie", cookieHeader, "Origin", "https://evil.example.com"), 401);
        }

        // 同 host（localhost 忽略大小写）放行，且两种 Cookie 名都能解析出对应 userId 并写入 tapdata.ws.access_token 属性
        String agentA = "ws-ck-ok-a-" + tag;
        try (MinimalEngineClient client = connectToHost("localhost", agentA,
                Map.of("Cookie", "access_token=" + userA.accessToken(), "Origin", "http://LOCALHOST:3000"))) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(agentA) != null, "agentA 未注册");
            WebSocketInfo info = WebSocketManager.getSessionByUid(agentA);
            assertEquals(userA.user().getUserId(), info.getUserId());
            assertEquals(userA.accessToken(),
                    info.getSession().getAttributes().get(WebSocketAuthHandshakeInterceptor.ACCESS_TOKEN_ATTRIBUTE));
        }

        String agentB = "ws-ck-ok-b-" + tag;
        try (MinimalEngineClient client = connectToHost("127.0.0.1", agentB,
                Map.of("Cookie", "TAPDATA_ACCESS_TOKEN=" + userB.accessToken(), "Origin", "http://127.0.0.1:9999"))) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(agentB) != null, "agentB 未注册");
            WebSocketInfo info = WebSocketManager.getSessionByUid(agentB);
            assertEquals(userB.user().getUserId(), info.getUserId());
            assertEquals(userB.accessToken(),
                    info.getSession().getAttributes().get(WebSocketAuthHandshakeInterceptor.ACCESS_TOKEN_ATTRIBUTE));
        }

        // 白名单精确匹配放行，非白名单仍 401
        ReflectionTestUtils.setField(handshakeInterceptor, "websocketAllowedOrigins",
                "https://console.tapdata.it, https://admin.tapdata.it");
        String agentWl = "ws-ck-wl-" + tag;
        assertResolvedUserId(MinimalEngineClient.ConnectOptions.forAgent(localPort, agentWl)
                .header("Cookie", "TAPDATA_ACCESS_TOKEN=" + userB.accessToken())
                .header("Origin", "https://console.tapdata.it"), agentWl, userB.user().getUserId());
        assertHandshakeStatus("/ws/agent?agentId=ck-wl-miss-" + tag,
                Map.of("Cookie", "TAPDATA_ACCESS_TOKEN=" + userB.accessToken(),
                        "Origin", "https://console.tapdata.it.evil.com"), 401);
    }

    @Test
    @DisplayName("TM-05.1-03 / TM-03-02 UrlTokenMode(COMPAT/WARN/REJECT) 响应头、Header-wins 与双端点共享拦截器")
    void tm05_1_03_shouldEnforceUrlTokenModesDeprecationHeadersAndSharedClusterInterceptor() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity user = auth.regularUser("ws-mode-" + tag);
        cleanupAgentIds.addAll(java.util.List.of(
                "ws-warn-" + tag, "ws-compat-" + tag, "ws-hw-" + tag, "ws-anon-" + tag));

        // 1. WARN 模式：仅带 query access_token 允许升级（101）且精确返回 Deprecation: true 与 X-Auth-Source: query
        setUrlTokenMode("WARN");
        RawHandshakeResponse warnResp = rawUpgrade("/ws/agent?agentId=ws-warn-" + tag + "&access_token=" + user.accessToken(),
                Map.of());
        assertAll("WARN 模式 query token 放行并附带弃用响应头",
                () -> assertEquals(101, warnResp.statusCode(), warnResp.rawHead()),
                () -> assertEquals("true", warnResp.header("Deprecation")),
                () -> assertEquals("query", warnResp.header("X-Auth-Source"))
        );

        // 2. COMPAT 模式同样放行并附带 Deprecation 头；同时带 Bearer 与不同值 query 时 Header-wins 不冲突且不打 query 弃用头
        setUrlTokenMode("COMPAT");
        RawHandshakeResponse compatResp = rawUpgrade("/ws/agent?agentId=ws-compat-" + tag + "&access_token=" + user.accessToken(),
                Map.of());
        assertEquals(101, compatResp.statusCode(), compatResp.rawHead());
        assertEquals("true", compatResp.header("Deprecation"));

        RawHandshakeResponse headerWinsResp = rawUpgrade(
                "/ws/agent?agentId=ws-hw-" + tag + "&access_token=different-query-token",
                Map.of("Authorization", "Bearer " + user.accessToken()));
        assertAll("Bearer + 不同值 query 触发 Header-wins 压制 query 不报冲突",
                () -> assertEquals(101, headerWinsResp.statusCode(), headerWinsResp.rawHead()),
                () -> assertNull(headerWinsResp.header("X-Auth-Source"))
        );

        // 3. REJECT 模式：query access_token 拒 401；匿名（无 token）会话仍放行；/ws/cluster/ 共享同一拦截器同样 401
        setUrlTokenMode("REJECT");
        assertHandshakeStatus("/ws/agent?agentId=ws-rej-" + tag + "&access_token=" + user.accessToken(), Map.of(), 401);
        assertHandshakeStatus("/ws/cluster/?access_token=" + user.accessToken(), Map.of(), 401);

        // 匿名会话在 REJECT 模式下放行（传统匿名浏览器会话兼容）且允许任意 Origin（非 Cookie）
        RawHandshakeResponse anonResp = rawUpgrade("/ws/agent?agentId=ws-anon-" + tag,
                Map.of("Origin", "https://cross-origin.example.com"));
        assertEquals(101, anonResp.statusCode(), "REJECT 模式下无 token 匿名连接与跨域非 Cookie 握手应放行: " + anonResp.rawHead());
    }

    @Test
    @DisplayName("TM-05.1-04 非 Servlet 请求 401、getAttr 硬编码 agentId 缺陷与 queryStr2Map 裸参数边界")
    void tm05_1_04_shouldRejectNonServletAndPinGetAttrAndQueryStr2MapDefects() {
        // 1. 非 ServletServerHttpRequest 调用 beforeHandshake 必返 false 且设 401
        ServerHttpRequest nonServletReq = mock(ServerHttpRequest.class);
        ServerHttpResponse resp = mock(ServerHttpResponse.class);
        WebSocketHandler handler = mock(WebSocketHandler.class);
        Map<String, Object> attrs = new HashMap<>();

        boolean allowed = handshakeInterceptor.beforeHandshake(nonServletReq, resp, handler, attrs);
        assertFalse(allowed, "非 ServletServerHttpRequest 必须拒绝握手");
        verify(resp).setStatusCode(HttpStatus.UNAUTHORIZED);
        assertTrue(attrs.isEmpty());

        // 2. WebSocketServer#getAttr 硬编码读取 "agentId" 缺陷（WebSocketServer.java:450）
        WebSocketSession sessionWithBoth = mock(WebSocketSession.class);
        Map<String, Object> sessionAttrs = new HashMap<>();
        sessionAttrs.put("agentId", "agent-real-01");
        sessionAttrs.put("singletonTag", "singleton-expected-99");
        when(sessionWithBoth.getAttributes()).thenReturn(sessionAttrs);

        String resolvedTag = ReflectionTestUtils.invokeMethod(webSocketServer, "getAttr", sessionWithBoth, "singletonTag");
        assertEquals("singleton-expected-99", resolvedTag,
                "getAttr(session, \"singletonTag\") 应返回 singletonTag 属性值而非 agentId");

        // 3. WebSocketServer#queryStr2Map 遇无 '=' 裸参数或空值（?flag / ?access_token=）不应抛 ArrayIndexOutOfBoundsException
        WebSocketSession bareFlagSession = mock(WebSocketSession.class);
        when(bareFlagSession.getAttributes()).thenReturn(new HashMap<>());
        when(bareFlagSession.getUri()).thenReturn(URI.create("ws://127.0.0.1/ws/agent?agentId=a1&flag"));
        String agentFromBareFlag = ReflectionTestUtils.invokeMethod(webSocketServer, "getAgentId", bareFlagSession);

        WebSocketSession emptyValSession = mock(WebSocketSession.class);
        when(emptyValSession.getAttributes()).thenReturn(new HashMap<>());
        when(emptyValSession.getUri()).thenReturn(URI.create("ws://127.0.0.1/ws/agent?agentId=a2&access_token="));
        String agentFromEmptyVal = ReflectionTestUtils.invokeMethod(webSocketServer, "getAgentId", emptyValSession);

        Map<String, String> bareMap = ReflectionTestUtils.invokeMethod(webSocketServer, "queryStr2Map", "flag");
        assertEquals("", bareMap.get("flag"), "裸参数 flag 应映射为空值而不抛越界异常");
        Map<String, String> emptyMap = ReflectionTestUtils.invokeMethod(webSocketServer, "queryStr2Map", "access_token=");
        assertEquals("", emptyMap.get("access_token"), "空值参数 access_token= 应映射为空值而不抛越界异常");

        assertEquals("a1", agentFromBareFlag, "含裸参数 ?agentId=a1&flag 时仍应正确解析 agentId");
        assertEquals("a2", agentFromEmptyVal, "含空值 ?agentId=a2&access_token= 时仍应正确解析 agentId");

        WebSocketSession blankAgentSession = mock(WebSocketSession.class);
        Map<String, Object> blankAttrs = new HashMap<>();
        blankAttrs.put(WebSocketAuthHandshakeInterceptor.ACCESS_TOKEN_ATTRIBUTE, "trusted-tok");
        when(blankAgentSession.getAttributes()).thenReturn(blankAttrs);
        when(blankAgentSession.getUri()).thenReturn(URI.create("ws://127.0.0.1/ws/agent?agentId=&tapdata.ws.access_token=evil"));
        assertNull(ReflectionTestUtils.invokeMethod(webSocketServer, "getAgentId", blankAgentSession),
                "空值 agentId= 应归一化为 null");
        assertEquals("trusted-tok", blankAttrs.get(WebSocketAuthHandshakeInterceptor.ACCESS_TOKEN_ATTRIBUTE),
                "查询参数不得覆盖握手拦截器写入的内部 token 属性");
    }

    private void setUrlTokenMode(String mode) {
        ReflectionTestUtils.setField(handshakeInterceptor, "urlTokenModeValue", mode);
        ReflectionTestUtils.setField(webSocketServer, "urlTokenModeValue", mode);
    }

    private void assertResolvedUserId(MinimalEngineClient.ConnectOptions options, String agentId, String expectedUserId) {
        try (MinimalEngineClient ignored = MinimalEngineClient.connect(options)) {
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(agentId) != null,
                    "连接后未在 WebSocketManager 找到 agentId=" + agentId);
            WebSocketInfo info = WebSocketManager.getSessionByUid(agentId);
            assertNotNull(info);
            assertEquals(expectedUserId, info.getUserId(), "解析出的 userId 不匹配: agentId=" + agentId);
        }
        awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(agentId) == null,
                "断开后未从 WebSocketManager 移除 agentId=" + agentId);
    }

    private void assertHandshakeStatus(String path, Map<String, String> headers, int expectedStatus) throws Exception {
        RawHandshakeResponse resp = rawUpgrade(path, headers);
        assertEquals(expectedStatus, resp.statusCode(),
                "握手路径 " + path + " 响应不符合预期: " + resp.rawHead());
    }

    private MinimalEngineClient connectToHost(String host, String agentId, Map<String, String> headers) {
        URI uri = URI.create("ws://" + host + ":" + localPort + "/ws/agent?agentId=" + agentId + "&singletonTag=st-" + agentId);
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        WebSocket.Builder builder = client.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10));
        headers.forEach(builder::header);
        WebSocket ws;
        try {
            ws = builder.buildAsync(uri, new WebSocket.Listener() {}).join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof WebSocketHandshakeException wse) {
                throw new AssertionError("预期握手成功但返回 HTTP " + wse.getResponse().statusCode(), wse);
            }
            throw e;
        }
        // 使用轻量包装确保 try-with-resources 关闭真实连接
        return wrapRawWebSocket(ws);
    }

    private MinimalEngineClient wrapRawWebSocket(WebSocket ws) {
        // 借助 MinimalEngineClient 私有构造太侵入，这里通过关闭后等待清理；改为简单返回代理资源关闭即可
        // 用小包装类在下方不可直接返回 MinimalEngineClient，直接重用 connect 方法
        try {
            var ctor = MinimalEngineClient.class.getDeclaredConstructor(WebSocket.class);
            ctor.setAccessible(true);
            return ctor.newInstance(ws);
        } catch (Exception e) {
            ws.abort();
            throw new IllegalStateException(e);
        }
    }

    private record RawHandshakeResponse(int statusCode, Map<String, String> headers, String rawHead) {
        String header(String name) {
            for (Map.Entry<String, String> e : headers.entrySet()) {
                if (e.getKey().equalsIgnoreCase(name)) {
                    return e.getValue();
                }
            }
            return null;
        }
    }

    private RawHandshakeResponse rawUpgrade(String path, Map<String, String> extraHeaders) throws Exception {
        String key = Base64.getEncoder().encodeToString(UUID.randomUUID().toString().substring(0, 16).getBytes(StandardCharsets.UTF_8));
        try (Socket socket = new Socket("127.0.0.1", localPort)) {
            socket.setSoTimeout(5000);
            StringBuilder req = new StringBuilder();
            req.append("GET ").append(path).append(" HTTP/1.1\r\n");
            req.append("Host: 127.0.0.1:").append(localPort).append("\r\n");
            req.append("Upgrade: websocket\r\n");
            req.append("Connection: Upgrade\r\n");
            req.append("Sec-WebSocket-Key: ").append(key).append("\r\n");
            req.append("Sec-WebSocket-Version: 13\r\n");
            if (extraHeaders != null) {
                for (Map.Entry<String, String> e : extraHeaders.entrySet()) {
                    req.append(e.getKey()).append(": ").append(e.getValue()).append("\r\n");
                }
            }
            req.append("\r\n");
            OutputStream out = socket.getOutputStream();
            out.write(req.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();

            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            String statusLine = reader.readLine();
            assertNotNull(statusLine, "未收到 HTTP 响应状态行");
            StringBuilder rawHead = new StringBuilder(statusLine).append('\n');
            Map<String, String> respHeaders = new LinkedHashMap<>();
            String line;
            while ((line = reader.readLine()) != null && !line.isEmpty()) {
                rawHead.append(line).append('\n');
                int colon = line.indexOf(':');
                if (colon > 0) {
                    respHeaders.put(line.substring(0, colon).trim(), line.substring(colon + 1).trim());
                }
            }
            String[] parts = statusLine.split(" ");
            int code = Integer.parseInt(parts[1]);
            return new RawHandshakeResponse(code, respHeaders, rawHead.toString());
        }
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
