package com.tapdata.tm.proxy;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.proxy.controller.ProxyController;
import com.tapdata.tm.proxy.service.impl.ProxyService;
import com.tapdata.tm.ws.Stage8ATm05Support;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.modules.api.net.data.Data;
import io.tapdata.modules.api.net.data.FileMeta;
import io.tapdata.modules.api.net.entity.SubscribeToken;
import io.tapdata.modules.api.net.message.MessageEntity;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.modules.api.net.service.EventQueueService;
import io.tapdata.modules.api.net.service.node.connection.NodeConnectionFactory;
import io.tapdata.modules.api.net.service.node.connection.entity.NodeMessage;
import io.tapdata.modules.api.proxy.constants.ProxyConstants;
import io.tapdata.pdk.apis.entity.message.CommandInfo;
import io.tapdata.pdk.apis.entity.message.EngineMessage;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import io.tapdata.pdk.core.utils.CommonUtils;
import io.tapdata.wsserver.channels.health.NodeHealthManager;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("tm-l2")
@DisplayName("TM-05.7 proxy 回调投递、远程 command/call/internal 转发与日志下载 L2 IT")
class ProxyCallbackAndRemoteCallerCrossComponentIT extends AbstractTmIntegrationTest {

    @org.springframework.beans.factory.annotation.Autowired
    private ProxyController proxyController;

    @org.springframework.beans.factory.annotation.Autowired
    private com.tapdata.tm.proxy.service.impl.RemoteCaller remoteCaller;

    private static String makeToken(String service, String subscribeId, String supplierKey) throws Exception {
        SubscribeToken t = new SubscribeToken();
        t.setService(service);
        t.setSubscribeId(subscribeId);
        t.setSupplierKey(supplierKey == null ? "" : supplierKey);
        t.setExpireAt(System.currentTimeMillis() + 60_000L);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        t.to(baos);
        return new String(Base64.getUrlEncoder().encode(CommonUtils.encryptWithRC4(baos.toByteArray(), ProxyService.KEY)), StandardCharsets.US_ASCII);
    }

    @Test
    @DisplayName("TM-05.7-08 POST /api/proxy/callback/{token} Map/Collection 投递 EventQueueService")
    void shouldOfferMapAndCollectionCallbackPayloadsToEventQueue() throws Exception {
        EventQueueService mockQueue = mock(EventQueueService.class);
        List<MessageEntity> captured = new ArrayList<>();
        doAnswer(inv -> {
            captured.add(inv.getArgument(0));
            return null;
        }).when(mockQueue).offer(any(MessageEntity.class));

        Stage8ATm05Support.withInstanceTypeOverride(EventQueueService.class, "sync", mockQueue, () -> {
            String arrTok = makeToken("engine", "sub-arr", "sup-1");
            assertEquals(200, httpPostJson("/api/proxy/callback/" + arrTok, "[{\"id\":1}]", Map.of()).statusCode());

            String mapTok = makeToken("engine", "sub-map", "sup-2");
            assertEquals(200, httpPostJson("/api/proxy/callback/" + mapTok, "{\"k\":\"v\"}", Map.of()).statusCode());
        });

        assertEquals(2, captured.size());
        Object arrUnwrapped = ProxyController.filterCallbackEvent(captured.get(0).getContent());
        assertInstanceOf(List.class, arrUnwrapped);
        assertEquals("sup-1", captured.get(0).getContent().get("proxy_callback_supplier_id"));

        Object mapUnwrapped = ProxyController.filterCallbackEvent(captured.get(1).getContent());
        assertInstanceOf(Map.class, mapUnwrapped);
        assertEquals("sup-2", captured.get(1).getContent().get("proxy_callback_supplier_id"));
    }

    @Test
    @DisplayName("TM-05.7-09 POST /api/proxy/command 远程命令经 RemoteCaller 转发与成功/CoreException 透传")
    void shouldForwardCommandAndPropagateResultAndCoreException() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05709-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        EngineMessageExecutionService mockExec = mock(EngineMessageExecutionService.class);
        List<EngineMessage> seen = new ArrayList<>();
        doAnswer(inv -> {
            EngineMessage msg = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            seen.add(msg);
            if ("fail".equals(((CommandInfo) msg).getCommand())) {
                cb.accept(null, new CoreException(12345, "engine-failed"));
            } else {
                cb.accept(Map.of("result", "ok-cmd"), null);
            }
            return null;
        }).when(mockExec).call(any(EngineMessage.class), any());

        Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, mockExec, () -> {
            JsonNode ok = parseJson(httpPostJson("/api/proxy/command",
                    toJson(Map.of("type", "test", "command", "ping")), browserHeaders(tok)).body());
            assertEquals("ok", ok.path("code").asText(), ok.toString());
            assertEquals("ok-cmd", ok.path("data").path("result").asText());

            JsonNode err = parseJson(httpPostJson("/api/proxy/command",
                    toJson(Map.of("type", "test", "command", "fail")), browserHeaders(tok)).body());
            assertEquals("12345", err.path("code").asText(), err.toString());
            assertTrue(err.path("message").asText().contains("engine-failed"));
        });
        assertEquals(2, seen.size());
        assertNotNull(seen.get(0).getId());

        // 云模式（dfs）+ 共享 WorkerExpire：校验注入 userId_<uid> 与 orSubscribeIdSets
        UserDetail shareOwner = seed.seedAdminUser("ext-s8a-05709-sh-" + System.nanoTime());
        Stage8ATm05Support.seedWorkerExpire(seed, mongoTemplate, admin.getUserId(), shareOwner.getUsername(),
                shareOwner.getUserId(), new java.util.Date(System.currentTimeMillis() + 3_600_000L));
        @SuppressWarnings("unchecked")
        List<String> origProducts = (List<String>) org.springframework.test.util.ReflectionTestUtils.getField(proxyController, "productList");
        org.springframework.test.util.ReflectionTestUtils.setField(proxyController, "productList", List.of("dfs"));
        List<EngineMessage> cloudSeen = new ArrayList<>();
        EngineMessageExecutionService cloudExec = mock(EngineMessageExecutionService.class);
        doAnswer(inv -> {
            cloudSeen.add(inv.getArgument(0));
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(Map.of("ok", true), null);
            return null;
        }).when(cloudExec).call(any(EngineMessage.class), any());
        try {
            Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, cloudExec, () -> {
                JsonNode res = parseJson(httpPostJson("/api/proxy/command",
                        toJson(Map.of("type", "test", "command", "ping")), browserHeaders(tok)).body());
                assertEquals("ok", res.path("code").asText());
            });
        } finally {
            org.springframework.test.util.ReflectionTestUtils.setField(proxyController, "productList", origProducts);
        }
        assertTrue(cloudSeen.get(0).getSubscribeIds().contains("userId_" + admin.getUserId()));
        assertTrue(cloudSeen.get(0).getOrSubscribeIds().toString().contains("userId_" + shareOwner.getUserId()));
    }

    @Test
    @DisplayName("TM-05.7-10 POST /api/proxy/call 必填拦截与上下文 DataMap 尾插")
    void shouldValidateCallAndAppendUserContextToArgs() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05710-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);

        HttpResponse<String> noCls = httpPostJson("/api/proxy/call", toJson(Map.of("method", "m")), browserHeaders(tok));
        assertTrue(noCls.body().contains("Missing className"), "status=" + noCls.statusCode() + " body=" + noCls.body());
        HttpResponse<String> noMth = httpPostJson("/api/proxy/call", toJson(Map.of("className", "Svc")), browserHeaders(tok));
        assertTrue(noMth.body().contains("Missing method"), "status=" + noMth.statusCode() + " body=" + noMth.body());

        EngineMessageExecutionService mockExec = mock(EngineMessageExecutionService.class);
        ArgumentCaptor<EngineMessage> cap = ArgumentCaptor.forClass(EngineMessage.class);
        doAnswer(inv -> {
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(Map.of("called", true), null);
            return null;
        }).when(mockExec).call(cap.capture(), any());

        Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, mockExec, () -> {
            JsonNode res = parseJson(httpPostJson("/api/proxy/call",
                    toJson(Map.of("className", "DemoSvc", "method", "run", "args", List.of("arg0"))),
                    browserHeaders(tok)).body());
            assertEquals("ok", res.path("code").asText(), res.toString());
        });
        ServiceCaller caller = (ServiceCaller) cap.getValue();
        assertEquals(Object.class.getName(), caller.getReturnClass());
        assertEquals(2, caller.getArgs().length);
        DataMap ctx = (DataMap) caller.getArgs()[1];
        assertEquals(admin.getUserId(), ctx.get("userId"));

        // 云模式（productComponent.isCloud=true）+ 共享 WorkerExpire：校验 subscribeIds 与 orSubscribeIdSets
        UserDetail shareOwner = seed.seedAdminUser("ext-s8a-05710-sh-" + System.nanoTime());
        Stage8ATm05Support.seedWorkerExpire(seed, mongoTemplate, admin.getUserId(), shareOwner.getUsername(),
                shareOwner.getUserId(), new java.util.Date(System.currentTimeMillis() + 3_600_000L));
        com.tapdata.tm.config.component.ProductComponent origPc =
                (com.tapdata.tm.config.component.ProductComponent) org.springframework.test.util.ReflectionTestUtils.getField(remoteCaller, "productComponent");
        com.tapdata.tm.config.component.ProductComponent spyPc = org.mockito.Mockito.spy(origPc);
        when(spyPc.isCloud()).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(remoteCaller, "productComponent", spyPc);
        ArgumentCaptor<EngineMessage> cloudCap = ArgumentCaptor.forClass(EngineMessage.class);
        EngineMessageExecutionService cloudExec = mock(EngineMessageExecutionService.class);
        doAnswer(inv -> {
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(Map.of("ok", true), null);
            return null;
        }).when(cloudExec).call(cloudCap.capture(), any());
        try {
            Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, cloudExec, () -> {
                JsonNode res = parseJson(httpPostJson("/api/proxy/call",
                        toJson(Map.of("className", "DemoSvc", "method", "run", "args", List.of("a"))),
                        browserHeaders(tok)).body());
                assertEquals("ok", res.path("code").asText());
            });
        } finally {
            org.springframework.test.util.ReflectionTestUtils.setField(remoteCaller, "productComponent", origPc);
        }
        assertTrue(cloudCap.getValue().getSubscribeIds().contains("userId_" + admin.getUserId()));
        assertTrue(cloudCap.getValue().getOrSubscribeIds().toString().contains("userId_" + shareOwner.getUserId()));
    }

    @Test
    @DisplayName("TM-05.7-11 POST /api/proxy/internal 密钥/节点号/Ping 202 与 208 契约")
    void shouldEnforceInternalKeyNodeIdAndPingStatusCodes() throws Exception {
        String origNodeId = CommonUtils.getProperty("tapdata_node_id");
        CommonUtils.setProperty("tapdata_node_id", "local-node-11");
        NodeConnectionFactory mockFactory = mock(NodeConnectionFactory.class);
        try {
            Stage8ATm05Support.withInstanceOverride(NodeConnectionFactory.class, mockFactory, () -> {
                assertEquals(208, httpPostJson("/api/proxy/internal?key=wrong", "", Map.of()).statusCode());
                assertEquals(202, httpPostJson("/api/proxy/internal?key=" + ProxyConstants.INTERNAL_KEY + "&ping=local-node-11", "", Map.of()).statusCode());
                assertEquals(208, httpPostJson("/api/proxy/internal?key=" + ProxyConstants.INTERNAL_KEY + "&ping=other-node", "", Map.of()).statusCode());

                NodeMessage wrongTo = new NodeMessage()
                        .id("m1").fromNodeId("remote").toNodeId("other-node").type("t").encode(Data.ENCODE_JSON)
                        .data("{}".getBytes(StandardCharsets.UTF_8));
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                wrongTo.to(out);
                HttpResponse<byte[]> resp = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(
                        HttpRequest.newBuilder(URI.create(baseHttpUrl() + "/api/proxy/internal?key=" + ProxyConstants.INTERNAL_KEY))
                                .timeout(Duration.ofSeconds(10))
                                .POST(HttpRequest.BodyPublishers.ofByteArray(out.toByteArray()))
                                .build(),
                        HttpResponse.BodyHandlers.ofByteArray());
                assertEquals(208, resp.statusCode());
                verify(mockFactory, never()).received(any(), any(), anyByte(), any(), any());
            });
        } finally {
            if (origNodeId == null) System.clearProperty("tapdata_node_id");
            else CommonUtils.setProperty("tapdata_node_id", origNodeId);
        }
    }

    @Test
    @DisplayName("TM-05.7-12 POST /api/proxy/internal 异步回包与 FileMeta 二进制流下载透传")
    void shouldReturnNodeMessageJsonAndStreamFileMeta() throws Exception {
        String origNodeId = CommonUtils.getProperty("tapdata_node_id");
        CommonUtils.setProperty("tapdata_node_id", "local-node-12");
        NodeConnectionFactory mockFactory = mock(NodeConnectionFactory.class);
        byte[] fileBytes = "binary-payload-05712".getBytes(StandardCharsets.UTF_8);
        doAnswer(inv -> {
            String type = inv.getArgument(1);
            BiConsumer<Object, Throwable> cb = inv.getArgument(4);
            if ("file".equals(type)) {
                FileMeta fm = new FileMeta("dump.bin", (long) fileBytes.length,
                        new ByteArrayInputStream(fileBytes), "OK", true);
                cb.accept(fm, null);
            } else {
                cb.accept(Map.of("ack", 1), null);
            }
            return null;
        }).when(mockFactory).received(any(), any(), anyByte(), any(), any());

        try {
            Stage8ATm05Support.withInstanceOverride(NodeConnectionFactory.class, mockFactory, () -> {
                NodeMessage msg = new NodeMessage().id("m-json").fromNodeId("peer").toNodeId("local-node-12")
                        .type("json").encode(Data.ENCODE_JSON).data("{}".getBytes(StandardCharsets.UTF_8));
                ByteArrayOutputStream baos1 = new ByteArrayOutputStream();
                msg.to(baos1);
                HttpResponse<byte[]> r1 = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(
                        HttpRequest.newBuilder(URI.create(baseHttpUrl() + "/api/proxy/internal?key=" + ProxyConstants.INTERNAL_KEY))
                                .POST(HttpRequest.BodyPublishers.ofByteArray(baos1.toByteArray())).build(),
                        HttpResponse.BodyHandlers.ofByteArray());
                assertEquals(200, r1.statusCode());
                NodeMessage back = new NodeMessage();
                back.from(new ByteArrayInputStream(r1.body()));
                assertEquals("local-node-12", back.getFromNodeId());
                assertEquals("peer", back.getToNodeId());

                NodeMessage fMsg = new NodeMessage().id("m-file").fromNodeId("peer").toNodeId("local-node-12")
                        .type("file").encode(Data.ENCODE_JSON).data("{}".getBytes(StandardCharsets.UTF_8));
                ByteArrayOutputStream baos2 = new ByteArrayOutputStream();
                fMsg.to(baos2);
                HttpResponse<byte[]> r2 = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(
                        HttpRequest.newBuilder(URI.create(baseHttpUrl() + "/api/proxy/internal?key=" + ProxyConstants.INTERNAL_KEY))
                                .POST(HttpRequest.BodyPublishers.ofByteArray(baos2.toByteArray())).build(),
                        HttpResponse.BodyHandlers.ofByteArray());
                assertEquals(200, r2.statusCode());
                assertEquals("OK", r2.headers().firstValue("X-FileMeta-Code").orElse(""));
                assertArrayEquals(fileBytes, r2.body());
            });
        } finally {
            if (origNodeId == null) System.clearProperty("tapdata_node_id");
            else CommonUtils.setProperty("tapdata_node_id", origNodeId);
        }
    }

    @Test
    @DisplayName("TM-05.7-13 带 pid 远端内存/连接器/supervisor 诊断定向路由 MemoryService#memory")
    void shouldRouteRemoteDiagnosticsWithPidToMemoryService() {
        UserDetail op = seed.seedRegularUser("ext-s8a-05713-" + System.nanoTime());
        seed.seedUserPermissions(op, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION);
        String tok = seed.seedAccessToken(op);
        String memToken = CommonUtils.getProperty("tapdata_memory_token", "kajkj234kJFjfewljrlkzvnE34jfkladsdjafF");

        EngineMessageExecutionService mockExec = mock(EngineMessageExecutionService.class);
        List<ServiceCaller> calls = new ArrayList<>();
        doAnswer(inv -> {
            calls.add(inv.getArgument(0));
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(Map.of("heap", 42), null);
            return null;
        }).when(mockExec).call(any(EngineMessage.class), any());

        Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, mockExec, () -> {
            assertEquals(200, httpPostJson("/api/proxy/memory?t=" + memToken,
                    toJson(Map.of("processId", "eng-1", "level", "Detail")), Map.of()).statusCode());
            assertEquals(200, httpGet("/api/proxy/memory/connectors/c.json?pid=eng-1", browserHeaders(tok)).statusCode());
            assertEquals(200, httpGet("/api/proxy/supervisor/s.json?pid=eng-1", browserHeaders(tok)).statusCode());
            assertEquals(200, httpGet("/api/proxy/supervisor/s.json?pid=eng-1&associateIds=a1", browserHeaders(tok)).statusCode());
        });
        assertEquals(4, calls.size());
        assertTrue(calls.stream().allMatch(c -> "MemoryService".equals(c.getClassName()) && "memory".equals(c.getMethod())));
        assertTrue(calls.get(2).getArgs()[2].toString().startsWith("Summary_"));
        assertEquals("Connectors_a1", calls.get(3).getArgs()[2]);
    }

    @Test
    @DisplayName("TM-05.7-14 GET /api/proxy/download 日志下载路由与 processId_ 前缀规范")
    void shouldNormalizeAgentIdPrefixAndRouteLogDownload() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05714-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        assertNotEquals(200, httpGet("/api/proxy/download?filename=a.log&agentId=e1", Map.of()).statusCode());

        EngineMessageExecutionService mockExec = mock(EngineMessageExecutionService.class);
        List<ServiceCaller> calls = new ArrayList<>();
        doAnswer(inv -> {
            calls.add(inv.getArgument(0));
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(Map.of("downloaded", true), null);
            return null;
        }).when(mockExec).call(any(EngineMessage.class), any());

        Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, mockExec, () -> {
            assertEquals(200, httpGet("/api/proxy/download?filename=a%20b.log&agentId=e1", browserHeaders(tok)).statusCode());
            assertEquals(200, httpGet("/api/proxy/download?filename=c.log&agentId=processId_e2", browserHeaders(tok)).statusCode());
        });
        assertTrue(calls.get(0).getSubscribeIds().contains("processId_e1"));
        assertEquals("a b.log", calls.get(0).getArgs()[0]);
        assertTrue(calls.get(1).getSubscribeIds().contains("processId_e2"));
        assertFalse(calls.get(1).getSubscribeIds().contains("processId_processId_e2"));

        // 云模式叠加租户订阅隔离（subscribeIds 含 userId_<uid>）
        com.tapdata.tm.config.component.ProductComponent origPc =
                (com.tapdata.tm.config.component.ProductComponent) org.springframework.test.util.ReflectionTestUtils.getField(remoteCaller, "productComponent");
        com.tapdata.tm.config.component.ProductComponent spyPc = org.mockito.Mockito.spy(origPc);
        when(spyPc.isCloud()).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(remoteCaller, "productComponent", spyPc);
        List<ServiceCaller> cloudCalls = new ArrayList<>();
        EngineMessageExecutionService cloudExec = mock(EngineMessageExecutionService.class);
        doAnswer(inv -> {
            cloudCalls.add(inv.getArgument(0));
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(Map.of("downloaded", true), null);
            return null;
        }).when(cloudExec).call(any(EngineMessage.class), any());
        try {
            Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, cloudExec, () ->
                    assertEquals(200, httpGet("/api/proxy/download?filename=d.log&agentId=e3", browserHeaders(tok)).statusCode()));
        } finally {
            org.springframework.test.util.ReflectionTestUtils.setField(remoteCaller, "productComponent", origPc);
        }
        assertTrue(cloudCalls.get(0).getSubscribeIds().contains("userId_" + admin.getUserId()));
    }

    @Test
    @DisplayName("TM-05.7-15 GET /api/proxy/table/count 远端表计数与 GET /api/proxy/cleanup 死节点清理")
    void shouldForwardTableCountAndCleanupDeadNodes() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05715-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        EngineMessageExecutionService mockExec = mock(EngineMessageExecutionService.class);
        NodeHealthManager mockHealth = mock(NodeHealthManager.class);
        when(mockHealth.cleanUpDeadNodes()).thenReturn(List.of("dead-node-1"));
        ArgumentCaptor<EngineMessage> cap = ArgumentCaptor.forClass(EngineMessage.class);
        doAnswer(inv -> {
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            cb.accept(42L, null);
            return null;
        }).when(mockExec).call(cap.capture(), any());

        Stage8ATm05Support.withInstanceOverride(EngineMessageExecutionService.class, mockExec, () ->
                Stage8ATm05Support.withBeanOverride(NodeHealthManager.class, mockHealth, () -> {
                    JsonNode cnt = parseJson(httpGet("/api/proxy/table/count?connectionId=c1&table=orders&readType=full",
                            browserHeaders(tok)).body());
                    assertEquals("ok", cnt.path("code").asText(), cnt.toString());
                    assertEquals(42L, cnt.path("data").asLong());

                    JsonNode clean = parseJson(httpGet("/api/proxy/cleanup", browserHeaders(tok)).body());
                    assertEquals("dead-node-1", clean.path("data").get(0).asText());
                }));
        ServiceCaller caller = (ServiceCaller) cap.getValue();
        assertEquals("PdkCountService", caller.getClassName());
        assertEquals("count", caller.getMethod());
        assertEquals("orders", caller.getArgs()[1]);
    }
}
