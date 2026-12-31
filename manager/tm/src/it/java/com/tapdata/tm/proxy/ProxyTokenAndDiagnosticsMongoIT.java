package com.tapdata.tm.proxy;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.proxy.controller.ProxyController;
import com.tapdata.tm.proxy.dto.SubscribeDto;
import com.tapdata.tm.proxy.service.impl.ProxyService;
import io.tapdata.modules.api.net.entity.SubscribeToken;
import io.tapdata.modules.api.net.entity.SubscribeURLToken;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.pdk.core.utils.JWTUtils;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayOutputStream;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_AGENT_PROCESS;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.cleanupAgentProcessByAgentId;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l1")
@DisplayName("TM-05.7 proxy 静态/订阅 Token、刷新 URL 与诊断权限隔离 L1 IT")
class ProxyTokenAndDiagnosticsMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private com.tapdata.tm.proxy.controller.HttpReceiverController httpReceiverController;

    @Autowired
    private ProxyController proxyController;

    private static String encodeSubscribeToken(SubscribeToken token) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        token.to(baos);
        return new String(Base64.getUrlEncoder().encode(CommonUtils.encryptWithRC4(baos.toByteArray(), ProxyService.KEY)), StandardCharsets.US_ASCII);
    }

    @Test
    @DisplayName("TM-05.7-01 引擎接入代理 JWT Token 签发、WS 路径 MD5 路由与云/本地前缀差异")
    void shouldIssueEngineProxyJwtAndHandleCloudPrefix() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05701-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);

        // 缺参数拒收
        assertNotEquals("ok", parseJson(httpPostJson("/api/proxy",
                toJson(Map.of("clientId", "c1")), browserHeaders(tok)).body()).path("code").asText());

        String origNodeId = CommonUtils.getProperty("tapdata_node_id");
        @SuppressWarnings("unchecked")
        List<String> origProducts = (List<String>) ReflectionTestUtils.getField(proxyController, "productList");
        CommonUtils.setProperty("tapdata_node_id", "node-it-05701");
        try {
            ReflectionTestUtils.setField(proxyController, "productList", List.of("idaas"));
            JsonNode local = parseJson(httpPostJson("/api/proxy",
                    toJson(Map.of("clientId", "cli-01", "service", "Engine", "terminal", 1)),
                    browserHeaders(tok)).body());
            assertEquals("ok", local.path("code").asText(), local.toString());
            String jwt = local.path("data").path("token").asText();
            Map<String, Object> claims = JWTUtils.getClaims(ProxyService.KEY, jwt);
            assertEquals("node-it-05701", claims.get("nodeId"));
            assertEquals("engine", claims.get("service"));
            assertEquals(admin.getUserId(), claims.get("uid"));
            String wsPath = local.path("data").path("wsPath").asText();
            assertTrue(wsPath.startsWith("Engine/"), wsPath);

            // dfs 云模式前置 console/tm/
            ReflectionTestUtils.setField(proxyController, "productList", List.of("dfs"));
            JsonNode cloud = parseJson(httpPostJson("/api/proxy",
                    toJson(Map.of("clientId", "cli-01", "service", "Engine", "terminal", 1)),
                    browserHeaders(tok)).body());
            assertTrue(cloud.path("data").path("wsPath").asText().startsWith("console/tm/Engine/"));
        } finally {
            ReflectionTestUtils.setField(proxyController, "productList", origProducts);
            if (origNodeId == null) {
                System.clearProperty("tapdata_node_id");
            } else {
                CommonUtils.setProperty("tapdata_node_id", origNodeId);
            }
        }
    }

    @Test
    @DisplayName("TM-05.7-02 静态 Token HMAC-SHA256 与限时/长期订阅 Token 生成及云密钥守卫")
    void shouldGenerateStaticAndSubscriptionTokensWithCloudSecretGuard() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05702-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);

        @SuppressWarnings("unchecked")
        List<String> origProducts = (List<String>) ReflectionTestUtils.getField(proxyController, "productList");
        Object origSecret = ReflectionTestUtils.getField(proxyController, "gatewaySecret");
        try {
            ReflectionTestUtils.setField(proxyController, "productList", List.of("idaas"));
            // subscribeId 为空抛 BizException
            assertNotEquals("ok", parseJson(httpPostJson("/api/proxy/subscribe",
                    toJson(Map.of("expireSeconds", 60)), browserHeaders(tok)).body()).path("code").asText());

            // 长期订阅 token
            JsonNode longTerm = parseJson(httpPostJson("/api/proxy/subscribe",
                    toJson(Map.of("subscribeId", "sub-01", "expireSeconds", 0, "supplierKey", "")), browserHeaders(tok)).body());
            assertEquals("ok", longTerm.path("code").asText(), longTerm.toString());
            assertEquals("long-term", longTerm.path("data").path("expireSeconds").asText());
            assertFalse(longTerm.path("data").path("token").asText().isBlank());

            // 限时订阅 token + 云密钥守卫
            ProxyService svc = new ProxyService();
            String staticTok = svc.generateStaticToken(admin.getUserId(), "gw-secret-05702");
            assertTrue(staticTok.contains("."));
            SubscribeDto timedDto = buildSubscribeDto("sub-02", 60);
            timedDto.setSupplierKey("");
            assertEquals("60", svc.generateSubscriptionToken(timedDto, staticTok).getExpireSeconds());

            ReflectionTestUtils.setField(proxyController, "productList", List.of("dfs"));
            ReflectionTestUtils.setField(proxyController, "gatewaySecret", "");
            JsonNode missingSecret = parseJson(httpPostJson("/api/proxy/subscribe",
                    toJson(Map.of("subscribeId", "sub-03", "expireSeconds", 60, "supplierKey", "")), browserHeaders(tok)).body());
            assertNotEquals("ok", missingSecret.path("code").asText());
            ReflectionTestUtils.setField(proxyController, "gatewaySecret", "gw-secret-05702");
            JsonNode withSecret = parseJson(httpPostJson("/api/proxy/subscribe",
                    toJson(Map.of("subscribeId", "sub-03", "expireSeconds", 60, "supplierKey", "")), browserHeaders(tok)).body());
            assertTrue(withSecret.path("data").path("token").asText().contains("?__token="));
        } finally {
            ReflectionTestUtils.setField(proxyController, "productList", origProducts);
            ReflectionTestUtils.setField(proxyController, "gatewaySecret", origSecret);
        }
    }

    private static SubscribeDto buildSubscribeDto(String subId, int expireSeconds) {
        SubscribeDto dto = new SubscribeDto();
        dto.setSubscribeId(subId);
        dto.setExpireSeconds(expireSeconds);
        return dto;
    }

    @Test
    @DisplayName("TM-05.7-03 订阅刷新 URL 签发、supplierConfig 校验与换签回调 Token 闭环")
    void shouldGenerateRefreshUrlAndExchangeCallbackToken() throws Exception {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05703-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        ObjectId connId = seed.seedConnection(seed.uniqueName("wh"), "Webhook", "wh",
                Map.of(
                        "supplierKeys", List.of(Map.of("supplierKey", "supA")),
                        "supplierConfig", List.of(Map.of("supplierKey", "supA", "randomId", "rnd1"))
                ), admin);

        @SuppressWarnings("unchecked")
        List<String> origProducts = (List<String>) ReflectionTestUtils.getField(httpReceiverController, "productList");
        ReflectionTestUtils.setField(httpReceiverController, "productList", List.of("idaas"));
        try {
            // 缺参返 400
            assertEquals(400, httpPostJson("/api/proxy/generate/refresh-token",
                    toJson(Map.of("randomId", "rnd1", "subscribeId", connId.toHexString())), browserHeaders(tok)).statusCode());

            // 未命中 supplierKey 返回 300 或 INVALID_PARAMETER
            HttpResponse<String> badSup = httpPostJson("/api/proxy/generate/refresh-token",
                    toJson(Map.of("supplierKey", "unknownSup", "randomId", "rnd1", "subscribeId", connId.toHexString())),
                    browserHeaders(tok));
            assertTrue(badSup.statusCode() == 300 || badSup.body().contains("INVALID_PARAMETER"),
                    "status=" + badSup.statusCode() + " body=" + badSup.body());

            // 正常签发（含 prefix#connectionId 形式）
            JsonNode refreshResp = parseJson(httpPostJson("/api/proxy/generate/refresh-token",
                    toJson(Map.of("supplierKey", "supA", "randomId", "rnd1", "subscribeId", "pfx#" + connId.toHexString(), "expireSeconds", 300)),
                    browserHeaders(tok)).body());
            assertEquals("ok", refreshResp.path("code").asText(), refreshResp.toString());
            String refreshToken = refreshResp.path("data").path("token").asText();

            // GET /api/proxy/refresh/{token} 换签回调 access_token（不含 randomId）
            JsonNode exchanged = parseJson(httpGet("/api/proxy/refresh/" + refreshToken, browserHeaders(tok)).body());
            assertEquals("ok", exchanged.path("code").asText(), exchanged.toString());
            assertFalse(exchanged.path("data").path("access_token").asText().isBlank());

            // 移除 supplierConfig 中的匹配项后返回 401
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                    new Document("_id", connId),
                    new Document("$set", new Document("config.supplierConfig", List.of()))
            );
            assertEquals(401, httpGet("/api/proxy/refresh/" + refreshToken, browserHeaders(tok)).statusCode());
        } finally {
            ReflectionTestUtils.setField(httpReceiverController, "productList", origProducts);
        }
    }

    @Test
    @DisplayName("TM-05.7-04 callback/{token} 损坏/过期/缺参/刷新 Token 越权投递拒收")
    void shouldRejectInvalidExpiredMissingAndRefreshTokensOnCallback() throws Exception {
        // GET 损坏 Token 返 401
        assertEquals(401, httpGet("/api/proxy/callback/!!!bad!!!", Map.of()).statusCode());

        // 合法 Token GET 返 200
        SubscribeToken valid = new SubscribeToken();
        valid.setService("engine");
        valid.setSubscribeId("sub-ok");
        valid.setSupplierKey("");
        valid.setExpireAt(System.currentTimeMillis() + 60_000L);
        assertEquals(200, httpGet("/api/proxy/callback/" + encodeSubscribeToken(valid), Map.of()).statusCode());

        io.tapdata.modules.api.net.service.EventQueueService mockQueue =
                org.mockito.Mockito.mock(io.tapdata.modules.api.net.service.EventQueueService.class);
        com.tapdata.tm.ws.Stage8ATm05Support.withInstanceTypeOverride(
                io.tapdata.modules.api.net.service.EventQueueService.class, "sync", mockQueue, () -> {
                    // null 请求体直接调用 rawDataCallback 命中 L225 sendError(400, "content is illegal")
                    org.springframework.mock.web.MockHttpServletResponse nullBodyResp = new org.springframework.mock.web.MockHttpServletResponse();
                    proxyController.rawDataCallback(encodeSubscribeToken(valid), null,
                            new org.springframework.mock.web.MockHttpServletRequest(), nullBodyResp);
                    assertEquals(400, nullBodyResp.getStatus());

                    // 非 Collection/Map：MockMvc 直测 Controller 返回 400（真实 Tomcat /error 二次转发无登录态会变 401）
                    mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                                    .post("/api/proxy/callback/" + encodeSubscribeToken(valid))
                                    .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                                    .content("\"plain\""))
                            .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isBadRequest());

                    // 损坏 Token 返 401
                    assertEquals(401, httpPostJson("/api/proxy/callback/!!!bad!!!", "{\"a\":1}", Map.of()).statusCode());

                    // 过期 Token 返 401
                    SubscribeToken expired = new SubscribeToken();
                    expired.setService("engine");
                    expired.setSubscribeId("sub-exp");
                    expired.setSupplierKey("");
                    expired.setExpireAt(System.currentTimeMillis() - 10_000L);
                    assertEquals(401, httpPostJson("/api/proxy/callback/" + encodeSubscribeToken(expired), "{\"a\":1}", Map.of()).statusCode());

                    org.mockito.Mockito.verify(mockQueue, org.mockito.Mockito.never()).offer(org.mockito.ArgumentMatchers.any());
                });

        // 含 randomId 的刷新 Token 越权投递返 401
        SubscribeURLToken refreshTok = new SubscribeURLToken();
        refreshTok.setService("engine");
        refreshTok.setSubscribeId("sub-r");
        refreshTok.setSupplierKey("sup-r");
        refreshTok.setUserId("user-r");
        refreshTok.setRandomId("rnd-x");
        refreshTok.setExpireSeconds(60L);
        refreshTok.setExpireAt(System.currentTimeMillis() + 60_000L);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        refreshTok.to(baos);
        String encodedRefresh = new String(Base64.getUrlEncoder().encode(CommonUtils.encryptWithRC4(baos.toByteArray(), ProxyService.KEY)), StandardCharsets.US_ASCII);
        int refreshCallbackStatus = httpPostJson("/api/proxy/callback/" + encodedRefresh, "{\"a\":1}", Map.of()).statusCode();
        io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#30/TM-DEF-115",
                "ProxyController#rawDataCallback(L235-L241) 使用 new SubscribeToken() 反序列化而非 SubscribeURLToken，SubscribeToken#from 不读取 randomId 导致 getRandomId() 恒为 null，刷新 Token 可越权投递回调返回 200",
                "but was: <200>",
                () -> assertEquals(401, refreshCallbackStatus, "含 randomId 的刷新 Token 投递 callback 应返回 401")
        );
    }

    @Test
    @DisplayName("TM-05.7-05 POST /api/proxy/command 识别 agent-process/list 短路查本地 Mongo")
    void shouldShortCircuitAgentProcessListCommandToLocalMongo() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05705-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = "ap-s8a-05705-" + System.nanoTime();
        try {
            httpPostJson("/api/agent-process/register", toJson(Map.of(
                    "agentName", "cmd-list-agent",
                    "agentId", agentId,
                    "agentType", "CmdListType",
                    "advertiseIp", "127.0.0.1",
                    "advertisePort", 9300,
                    "startTime", System.currentTimeMillis()
            )), browserHeaders(tok));

            JsonNode res = parseJson(httpPostJson("/api/proxy/command", toJson(Map.of(
                    "type", "agent-process",
                    "command", "list",
                    "argMap", Map.of("agentType", "CmdListType", "page", 1, "size", 10)
            )), browserHeaders(tok)).body());
            assertEquals("ok", res.path("code").asText(), res.toString());
            assertTrue(res.toString().contains(agentId), res.toString());
            assertEquals(1, mongoTemplate.getCollection(COLL_AGENT_PROCESS).countDocuments(new Document("agentId", agentId)));
        } finally {
            cleanupAgentProcessByAgentId(mongoTemplate, agentId);
        }
    }

    @Test
    @DisplayName("TM-05.7-06 memory/connectors/supervisor 静态令牌与集群运维权限隔离")
    void shouldGuardMemoryTokenAndRequireClusterOperationForDiagnostics() {
        seed.forceBuildProfile("DAAS");
        UserDetail noPerm = seed.seedRegularUser("ext-s8a-05706-n-" + System.nanoTime());
        UserDetail op = seed.seedRegularUser("ext-s8a-05706-o-" + System.nanoTime());
        seed.seedUserPermissions(op, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION);
        String noTok = seed.seedAccessToken(noPerm);
        String opTok = seed.seedAccessToken(op);
        String memToken = CommonUtils.getProperty("tapdata_memory_token", "kajkj234kJFjfewljrlkzvnE34jfkladsdjafF");

        assertEquals(401, httpGet("/api/proxy/memory", Map.of()).statusCode());
        assertEquals(401, httpGet("/api/proxy/memory?t=wrong", Map.of()).statusCode());
        HttpResponse<String> memOk = httpGet("/api/proxy/memory?t=" + memToken, Map.of());
        assertEquals(200, memOk.statusCode());

        Object moduleAccess = ReflectionTestUtils.getField(proxyController, "moduleAccess");
        com.tapdata.tm.ws.Stage8ATm05Support.withPermissionService(moduleAccess,
                com.tapdata.tm.ws.Stage8ATm05Support.roleAwarePermissionService(mongoTemplate), () -> {
                    // connectors / supervisor 无运维权限抛 NotAuthorized（即便 supervisor 带 @IgnoreLogin）
                    HttpResponse<String> noConn = httpGet("/api/proxy/memory/connectors/f1.json", browserHeaders(noTok));
                    assertTrue(noConn.body().contains("NotAuthorized") || noConn.statusCode() == 401 || noConn.statusCode() == 403,
                            "status=" + noConn.statusCode() + " body=" + noConn.body());
                    HttpResponse<String> noSup = httpGet("/api/proxy/supervisor/s1.json", browserHeaders(noTok));
                    assertTrue(noSup.body().contains("NotAuthorized") || noSup.statusCode() == 401 || noSup.statusCode() == 403,
                            "status=" + noSup.statusCode() + " body=" + noSup.body());

                    // 授权用户无 pid 返回本地快照与附件下载头
                    HttpResponse<String> connOk = httpGet("/api/proxy/memory/connectors/f1.json", browserHeaders(opTok));
                    assertEquals(200, connOk.statusCode());
                    assertTrue(connOk.headers().firstValue("Content-Disposition").orElse("").contains("f1.json"));
                });
    }

    @Test
    @DisplayName("TM-05.7-07 回调历史记录校验、回调主机模板与免登录 ID 生成接口")
    void shouldValidateHistoryHostAndNewIdEndpoints() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05707-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);

        HttpResponse<String> missingHist = httpGet("/api/proxy/call/history?connectionId=", browserHeaders(tok));
        assertTrue(missingHist.body().contains("Missing connection id"), missingHist.body());

        // 有值时按 dataSize 返回历史 MessageEntity
        io.tapdata.modules.api.net.service.MessageEntityService origMsgSvc =
                (io.tapdata.modules.api.net.service.MessageEntityService) ReflectionTestUtils.getField(proxyController, "messageEntityService");
        io.tapdata.modules.api.net.service.MessageEntityService mockMsgSvc =
                org.mockito.Mockito.mock(io.tapdata.modules.api.net.service.MessageEntityService.class);
        io.tapdata.modules.api.proxy.data.FetchNewDataResult fetched = new io.tapdata.modules.api.proxy.data.FetchNewDataResult();
        io.tapdata.modules.api.net.message.MessageEntity m1 = new io.tapdata.modules.api.net.message.MessageEntity()
                .service("engine").subscribeId("conn-h1").content(Map.of("k", "v1"));
        fetched.setMessages(List.of(m1));
        org.mockito.Mockito.when(mockMsgSvc.getMessageEntityListDesc("engine", "conn-h1", null, 2)).thenReturn(fetched);
        ReflectionTestUtils.setField(proxyController, "messageEntityService", mockMsgSvc);
        try {
            JsonNode hist = parseJson(httpGet("/api/proxy/call/history?connectionId=conn-h1&dataSize=2", browserHeaders(tok)).body());
            assertEquals("ok", hist.path("code").asText(), hist.toString());
            assertEquals(1, hist.path("data").size());
            assertEquals("v1", hist.path("data").get(0).path("content").path("k").asText());
        } finally {
            ReflectionTestUtils.setField(proxyController, "messageEntityService", origMsgSvc);
        }

        // /api/proxy/host 未登录拦截
        assertNotEquals(200, httpGet("/api/proxy/host", Map.of()).statusCode());

        JsonNode host = parseJson(httpGet("/api/proxy/host", browserHeaders(tok)).body());
        assertEquals("ok", host.path("code").asText());
        assertTrue(host.path("data").path("host").asText().endsWith("/api/proxy/callback/{access_token}"));

        JsonNode newId = parseJson(httpGet("/api/proxy/id", Map.of()).body());
        assertEquals("ok", newId.path("code").asText());
        assertTrue(ObjectId.isValid(newId.path("data").asText()));
    }
}
