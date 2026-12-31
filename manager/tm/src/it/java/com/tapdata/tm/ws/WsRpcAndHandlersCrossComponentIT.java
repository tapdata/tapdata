package com.tapdata.tm.ws;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.dto.DataSyncMq;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.websocket.AllowRemoteCall;
import com.tapdata.tm.commons.websocket.MessageInfoBuilder;
import com.tapdata.tm.commons.websocket.ReturnCallback;
import com.tapdata.tm.commons.websocket.v1.MessageInfoV1;
import com.tapdata.tm.commons.websocket.v1.ResultWrap;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.utils.DataSourceServiceUtil;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.servingindex.ServingIndexService;
import com.tapdata.tm.utils.AES256Util;
import com.tapdata.tm.worker.WorkerSingletonLock;
import com.tapdata.tm.ws.dto.MessageInfo;
import com.tapdata.tm.ws.dto.WebSocketContext;
import com.tapdata.tm.ws.dto.WebSocketInfo;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.endpoint.WebSocketServer;
import com.tapdata.tm.ws.enums.MessageType;
import com.tapdata.tm.ws.handler.CreateTableDDLHandler;
import com.tapdata.tm.ws.handler.DownLoadConnectorHandler;
import com.tapdata.tm.ws.handler.DropTableHandler;
import com.tapdata.tm.ws.handler.EditFlushHandler;
import com.tapdata.tm.ws.handler.LogsHandler;
import com.tapdata.tm.ws.handler.NotificationHandler;
import com.tapdata.tm.ws.handler.PingHandler;
import com.tapdata.tm.ws.handler.PipeHandler;
import com.tapdata.tm.ws.handler.PongHandler;
import com.tapdata.tm.ws.handler.QueryIndexesHandler;
import com.tapdata.tm.ws.handler.TestConnectionHandler;
import com.tapdata.tm.ws.handler.TestExternalStorageHandler;
import com.tapdata.tm.ws.handler.TransformerHandler;
import com.tapdata.tm.ws.handler.TransformerStatusPushHandler;
import com.tapdata.tm.ws.handler.UnsubscribeHandler;
import com.tapdata.tm.ws.handler.WatchHandler;
import com.tapdata.tm.ws.handler.WebSocketHandler;
import com.tapdata.tm.ws.handler.LoadJarHandler;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.context.support.StaticApplicationContext;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.TextMessage;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_LOGS;
import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_MESSAGE;
import static com.tapdata.tm.ws.Stage8ATm05Support.cleanupMessageQueueBySenderOrReceiver;
import static com.tapdata.tm.ws.Stage8ATm05Support.findAllByFilter;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@Tag("tm-l2")
@DisplayName("TM-05.2 WS 双向 RPC（MessageInfoV1）与 19 类业务 Handler 分发 L2 IT")
class WsRpcAndHandlersCrossComponentIT extends AbstractTmIntegrationTest {

    @Autowired
    private WebSocketServer webSocketServer;

    private final List<String> trackedSessionIds = new ArrayList<>();
    private final List<String> trackedMqIds = new ArrayList<>();

    @AfterEach
    void cleanupWsState() {
        for (String id : trackedSessionIds) {
            WatchHandler.removeSession(id);
            EditFlushHandler.removeSession(id);
            LogsHandler.removeSession(id);
            NotificationHandler.removeSession(id);
            TransformerStatusPushHandler.removeSession(id);
            WebSocketManager.removeSession(id);
        }
        trackedSessionIds.clear();
        for (String id : trackedMqIds) {
            cleanupMessageQueueBySenderOrReceiver(mongoTemplate, id);
        }
        trackedMqIds.clear();
        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE)
                .deleteMany(new Document("type", "v1").append("sender", new Document("$regex", "^agent-s8a-")));
    }

    private String uniqueAgent(String tag) {
        String id = "agent-s8a-" + tag + "-" + System.nanoTime();
        trackedMqIds.add(id);
        return id;
    }

    private void trackSession(String agentId) {
        awaitUntil(Duration.ofSeconds(5), () -> WebSocketManager.getSessionByUid(agentId) != null,
                "等待服务端登记 WebSocket 会话: " + agentId);
        WebSocketInfo info = WebSocketManager.getSessionByUid(agentId);
        trackedSessionIds.add(info.getId());
        trackedMqIds.add(agentId);
    }

    public static class TestPojo {
        public String name;
        public int count;
    }

    public static class TestRpcBean {
        public final AtomicInteger voidCalls = new AtomicInteger();

        @AllowRemoteCall
        public String echoArgs(String raw, UserDetail user, TestPojo pojo) {
            return (user == null ? "null" : user.getUserId()) + "|" + pojo.name + "|" + pojo.count + "|" + raw;
        }

        @AllowRemoteCall
        public void doVoid(String raw) {
            voidCalls.incrementAndGet();
        }

        @AllowRemoteCall
        public String throwErr(String raw) {
            throw new IllegalStateException("rpc-boom-" + raw);
        }

        @AllowRemoteCall
        public String returnNull(String raw) {
            return null;
        }
    }

    @Test
    @DisplayName("TM-03-11 MessageInfoV1 双向 RPC 往返、@AllowRemoteCall 拦截与跨 TM 落 MessageQueue")
    void shouldHandleV1RpcAllowListAndCrossTmMessageQueue() {
        String extUserId = "ext-s8a-0311-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0311");
        seed.seedOnlineWorker(agentId, admin);

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            MessageInfoV1 ok = client.callV1("dataFlowServiceImpl", "pingRunningDataFlow", "{\"ids\":\"t1\"}", Duration.ofSeconds(10));
            assertEquals(MessageInfoV1.RETURN_TYPE, ok.getType());
            assertTrue(ok.getBody().contains("\"code\":\"ok\""), ok.getBody());

            MessageInfoV1 noAnno = client.callV1("settingsServiceImpl", "isCloud", "{}", Duration.ofSeconds(10));
            assertTrue(noAnno.getBody().contains("NotAllowRemoteCall"), noAnno.getBody());

            MessageInfoV1 noBean = client.callV1("nonExistBeanS8a", "anyMethod", "{}", Duration.ofSeconds(10));
            assertTrue(noBean.getBody().contains("NotFoundBean"), noBean.getBody());

            String remoteReqId = "cross-tm-" + UUID.randomUUID().toString().replace("-", "");
            client.sendV1Return(remoteReqId, toJson(Map.of("code", "OK", "data", "pong-remote")));
            awaitUntil(Duration.ofSeconds(5),
                    () -> !findAllByFilter(mongoTemplate, TmTestData.COLL_MESSAGE_QUEUE,
                            new Document("sender", agentId).append("type", "v1")).isEmpty(),
                    "未知 reqId 回执应落入 MessageQueue(type=v1)");
            List<Document> mqDocs = findAllByFilter(mongoTemplate, TmTestData.COLL_MESSAGE_QUEUE,
                    new Document("sender", agentId).append("type", "v1"));
            assertTrue(mqDocs.get(0).getString("data").contains(remoteReqId));
        }
    }

    @Test
    @DisplayName("TM-05.2-01 MessageInfoV1 服务端分发异常矩阵、参数注入与返回 null NPE 缺陷")
    void shouldDispatchV1ExceptionsInjectionVoidAndExposeNullReturnNpe() {
        String extUserId = "ext-s8a-0201-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0201");
        seed.seedOnlineWorker(agentId, admin);

        ApplicationContext originalCtx = (ApplicationContext) ReflectionTestUtils.getField(webSocketServer, "applicationContext");
        StaticApplicationContext testCtx = new StaticApplicationContext(originalCtx);
        TestRpcBean rpcBean = new TestRpcBean();
        testCtx.getBeanFactory().registerSingleton("s8aRpcBean", rpcBean);
        testCtx.refresh();
        ReflectionTestUtils.setField(webSocketServer, "applicationContext", testCtx);
        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            // 空 beanName/methodName（无 '/' 分隔符）静默忽略
            int beforeBlank = client.receivedMessages().size();
            client.sendText("v1:reqblank:noSlash:{}");

            MessageInfoV1 missingMethod = client.callV1("s8aRpcBean", "noSuchMethod", "{}", Duration.ofSeconds(5));
            assertTrue(missingMethod.getBody().contains("NotFoundMethod"), missingMethod.getBody());

            MessageInfoV1 injected = client.callV1("s8aRpcBean", "echoArgs", "{\"name\":\"alpha\",\"count\":7}", Duration.ofSeconds(5));
            assertTrue(injected.getBody().contains("|alpha|7|"), injected.getBody());
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#25/TM-DEF-117",
                    "WebSocketServer#dispatchMessage(L280) 注入 UserDetail 参数时将内部 Mongo ObjectId (webSocketInfo.getUserId()) 传给 loadUserByExternalId，导致注入结果为 null",
                    "null|alpha|7",
                    () -> assertTrue(injected.getBody().contains(admin.getUserId() + "|alpha|7|"),
                            "UserDetail 参数应正确注入当前用户: " + injected.getBody())
            );

            MessageInfoV1 failed = client.callV1("s8aRpcBean", "throwErr", "x1", Duration.ofSeconds(5));
            assertTrue(failed.getBody().contains("MethodInvocationFailed"), failed.getBody());
            assertTrue(failed.getBody().contains("rpc-boom-x1"), failed.getBody());

            String voidReqId = "void-" + UUID.randomUUID().toString().replace("-", "");
            client.sendText("v1:" + voidReqId + ":s8aRpcBean/doVoid:{}");
            awaitUntil(Duration.ofSeconds(5), () -> rpcBean.voidCalls.get() == 1, "void @AllowRemoteCall 应被执行");
            assertTrue(client.receivedMessages().stream().noneMatch(m -> m.contains(voidReqId)), "void 方法不应回包");
            // 另验证 "v1:reqslash:/:{}" 会触发 MessageInfoV1.parse(L50-L52) ArrayIndexOutOfBoundsException（WebSocketServer.java:156 未 try/catch 致断连）
            ItAssertions.expectKnownDefectException(
                    "tapdata/tapdata-baseit#25/TM-DEF-126",
                    "MessageInfoV1#parse(L50-L52) 对 type=\"/\" 执行 split(\"/\") 得到空数组直接取 arr[0] 触发 ArrayIndexOutOfBoundsException，且 WebSocketServer.java:156 未 try/catch 导致 WebSocket 连接异常关闭",
                    ArrayIndexOutOfBoundsException.class,
                    "Index 0",
                    () -> MessageInfoV1.parse("v1:reqslash:/:{}")
            );
            assertTrue(client.receivedMessages().size() >= beforeBlank);

            MessageInfoV1 nullResp = client.callV1("s8aRpcBean", "returnNull", "{}", Duration.ofSeconds(5));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#25/TM-DEF-122",
                    "WebSocketServer#dispatchMessage(L297) 非 void @AllowRemoteCall 返回 null 时执行 returnValue.getClass() 触发 NPE 落入 UnknownException",
                    "UnknownException",
                    () -> assertTrue(nullResp.getBody().contains("\"code\":\"ok\""),
                            "非 void 返回 null 应正常回包 ok 而非 UnknownException: " + nullResp.getBody())
            );
        } finally {
            ReflectionTestUtils.setField(webSocketServer, "applicationContext", originalCtx);
            testCtx.close();
        }
    }

    @Test
    @DisplayName("TM-05.2-02 MessageInfoV1 handlerResult 回调路由、一次性消费与非 RETURN_TYPE 忽略")
    void shouldRouteHandlerResultOnceAndIgnoreNonReturnType() throws Exception {
        String extUserId = "ext-s8a-0202-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0202");
        seed.seedOnlineWorker(agentId, admin);

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            String okReqId = "cb-ok-" + UUID.randomUUID().toString().replace("-", "");
            AtomicReference<TestPojo> pojoRef = new AtomicReference<>();
            AtomicInteger okCalls = new AtomicInteger();
            com.tapdata.tm.commons.websocket.MessageInfo outMsg = MessageInfoBuilder.newMessage()
                    .call("b", "m").body("{}").reqId(okReqId).build();
            WebSocketManager.sendMessage(agentId, outMsg, new ReturnCallback<TestPojo>() {
                @Override
                public void success(TestPojo data) {
                    okCalls.incrementAndGet();
                    pojoRef.set(data);
                }

                @Override
                public void error(String code, String message) {
                    fail("unexpected error: " + code + " " + message);
                }
            });

            ResultWrap okWrap = new ResultWrap();
            okWrap.setCode(ResultWrap.OK);
            okWrap.setData("{\"name\":\"beta\",\"count\":3}");
            client.sendV1Return(okReqId, toJson(okWrap));
            awaitUntil(Duration.ofSeconds(5), () -> okCalls.get() == 1, "首次 RETURN_TYPE 应触发 success 回调");
            assertEquals("beta", pojoRef.get().name);
            assertEquals(3, pojoRef.get().count);
            assertFalse(WebSocketManager.containsResultCallback(okReqId));

            // 重复相同 reqId 应落 MessageQueue 不再触发第二次回调
            client.sendV1Return(okReqId, toJson(okWrap));
            awaitUntil(Duration.ofSeconds(5),
                    () -> !findAllByFilter(mongoTemplate, TmTestData.COLL_MESSAGE_QUEUE,
                            new Document("sender", agentId).append("type", "v1")).isEmpty(),
                    "重复 reqId 第二次回执应落 MessageQueue");
            assertEquals(1, okCalls.get());

            // 非 OK 错误回调
            String errReqId = "cb-err-" + UUID.randomUUID().toString().replace("-", "");
            AtomicReference<String> errRef = new AtomicReference<>();
            WebSocketManager.putResultCallback(errReqId, new ReturnCallback<String>() {
                @Override
                public void success(String data) {
                    fail("unexpected success: " + data);
                }

                @Override
                public void error(String code, String message) {
                    errRef.set(code + ":" + message);
                }
            });
            ResultWrap errWrap = new ResultWrap();
            errWrap.setCode("ERR_CODE");
            errWrap.setMessage("bad-resp");
            client.sendV1Return(errReqId, toJson(errWrap));
            awaitUntil(Duration.ofSeconds(5), () -> "ERR_CODE:bad-resp".equals(errRef.get()), "非 OK 应触发 error 回调");

            // 非 RETURN_TYPE 调用 handlerResult 警告忽略
            String keepReqId = "cb-keep-" + UUID.randomUUID().toString().replace("-", "");
            WebSocketManager.putResultCallback(keepReqId, new ReturnCallback<String>() {
                @Override
                public void success(String data) {
                    fail("should ignore non-return type");
                }

                @Override
                public void error(String code, String message) {
                    fail("should ignore non-return type");
                }
            });
            try {
                MessageInfoV1 nonReturn = MessageInfoV1.parse("v1:" + keepReqId + ":bean/method:{}");
                webSocketServer.handlerResult(nonReturn);
                assertTrue(WebSocketManager.containsResultCallback(keepReqId));
            } finally {
                WebSocketManager.getAndRemoveResultCallback(keepReqId);
            }
        }
    }

    @Test
    @DisplayName("TM-05.2-03 WebSocketServer#handleTextMessage 畸形报文防御与 pipe/dataSync 二次路由")
    void shouldDefendMalformedFramesAndSecondaryRouteDataSync() {
        String extUserId = "ext-s8a-0203-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), admin);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), admin);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("ds"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", admin);
        String agentId = uniqueAgent("0203");
        seed.seedOnlineWorker(agentId, admin);

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            // 非法 V1、畸形 JSON、未知 type 均不崩溃
            client.sendText("v1:broken");
            client.sendText("{not-json");
            client.sendText("{\"type\":\"unknownTypeS8a\",\"data\":{}}");

            // pipe + data.type 以 dataSync 开头 -> 二次路由至 DataSyncHandler，而非 PipeHandler
            String targetReceiver = uniqueAgent("0203-recv");
            Map<String, Object> dsMsg = Map.of(
                    "type", "pipe",
                    "receiver", targetReceiver,
                    "data", Map.of(
                            "type", "dataSyncTask",
                            "status", "SUCCESS",
                            "result", Map.of("opType", DataSyncMq.OP_TYPE_ERROR, "taskId", taskId.toHexString(), "errMsg", "boom-0203", "errStack", "stk")
                    )
            );
            client.sendText(toJson(dsMsg));
            awaitUntil(Duration.ofSeconds(5), () -> {
                Document doc = seed.findTaskDoc(taskId);
                return doc != null && TaskDto.STATUS_ERROR.equals(doc.getString("status"));
            }, "pipe+dataSync 应二次路由至 DataSyncHandler 更新任务状态为 error");
            assertTrue(seed.findMessageQueueDocs(targetReceiver).isEmpty(), "二次路由不应走 PipeHandler 入 MessageQueue");
        }
    }

    @Test
    @DisplayName("TM-05.2-04 PingHandler 之 WEBSOCKET_HEALTH 与 WORKER_PING 单例锁回执契约")
    void shouldHandlePingHealthAndWorkerPingSingletonLock() {
        String extUserId = "ext-s8a-0204-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0204");
        ObjectId workerId = seed.seedOnlineWorker(agentId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerId),
                new Document("$set", new Document("singletonLock", "lock-a").append("ping_time", System.currentTimeMillis()))
        );

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            // 缺 pingType 静默
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of())));

            // WEBSOCKET_HEALTH -> pong ok
            int idx0 = client.receivedMessages().size();
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of("pingType", "WEBSOCKET_HEALTH"))));
            String healthResp = client.awaitMessage(m -> m.contains("\"WEBSOCKET_HEALTH\"") && m.contains("\"pong\""), Duration.ofSeconds(5));
            assertTrue(healthResp.contains("\"pingResult\":\"OK\"") || healthResp.contains("OK"), healthResp);
            assertTrue(client.receivedMessages().size() > idx0);

            // WORKER_PING 锁冲突 -> STOP_AGENT
            String conflictAgent = uniqueAgent("0204-conflict");
            ObjectId cwId = seed.seedOnlineWorker(conflictAgent, admin);
            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                    new Document("_id", cwId),
                    new Document("$set", new Document("singletonLock", "lock-owner").append("ping_time", System.currentTimeMillis()))
            );
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "WORKER_PING",
                    "data", Map.of("process_id", conflictAgent, "worker_type", "connector", "singletonLock", "lock-intruder", "version", "3.0.0")
            ))));
            String stopResp = client.awaitMessage(m -> m.contains(WorkerSingletonLock.STOP_AGENT), Duration.ofSeconds(5));
            assertTrue(stopResp.contains(WorkerSingletonLock.STOP_AGENT), stopResp);

            // WORKER_PING 正常 -> ok
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "WORKER_PING",
                    "data", Map.of("process_id", agentId, "worker_type", "connector", "singletonLock", "lock-a", "version", "3.0.0")
            ))));
            String okResp = client.awaitMessage(m -> m.contains("WORKER_PING") && m.contains("\"OK\""), Duration.ofSeconds(5));
            assertTrue(okResp.contains("OK"), okResp);

            // WORKER_PING data 非 Map -> FAIL
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "WORKER_PING",
                    "data", "not-a-map"
            ))));
            String badResp = client.awaitMessage(m -> m.contains("Expect ping dto data type"), Duration.ofSeconds(5));
            assertTrue(badResp.contains("FAIL"), badResp);

            // WORKER_PING 已软删 Worker -> DELETED（isDeleted=true 时 health 返回原 worker 并回标 isDeleted=true）
            String delAgent = uniqueAgent("0204-del");
            ObjectId delWid = seed.seedOnlineWorker(delAgent, admin);
            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                    new Document("_id", delWid),
                    new Document("$set", new Document("isDeleted", true).append("deleted", false).append("singletonLock", "lock-del"))
            );
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "WORKER_PING",
                    "data", Map.of("process_id", delAgent, "worker_type", "connector", "singletonLock", "lock-del", "version", "3.0.0")
            ))));
            String delResp = client.awaitMessage(m -> m.contains(delAgent) && m.contains("DELETED"), Duration.ofSeconds(5));
            assertTrue(delResp.contains("DELETED"), delResp);
        }
    }

    @Test
    @DisplayName("TM-05.2-05 PingHandler 之 TASK_PING 时间覆写条件、$oid 解析与任务不存在失败")
    void shouldHandleTaskPingOverrideAndOidResolution() {
        String extUserId = "ext-s8a-0205-" + System.nanoTime();
        UserDetail owner = seed.seedRegularUser(extUserId);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), owner);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), owner);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("tp"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", owner);
        String agentId = uniqueAgent("0205");
        seed.seedOnlineWorker(agentId, owner);

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            // 1. 含 $set 且含 pingTime -> 强制覆写为当前时间
            long before = System.currentTimeMillis();
            Map<String, Object> whereOid = Map.of("_id", Map.of("$oid", taskId.toHexString()));
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "TASK_PING",
                    "data", Map.of(
                            "where", toJson(whereOid),
                            "update", toJson(Map.of("$set", Map.of("pingTime", 123L)))
                    )
            ))));
            String setResp = client.awaitMessage(m -> m.contains("TASK_PING") && m.contains("\"OK\""), Duration.ofSeconds(5));
            assertTrue(setResp.contains("OK"), setResp);
            long storedPing = Stage8ATm05Support.asLong(seed.findTaskDoc(taskId), "pingTime");
            assertTrue(storedPing >= before, "含 $set 的 pingTime 应被覆写为当前时间, actual=" + storedPing);

            // 2. 不含 $set 外壳 -> 包裹 $set 但不覆写 pingTime
            long oldTime = 456789L;
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "TASK_PING",
                    "data", Map.of(
                            "where", toJson(Map.of("_id", taskId.toHexString())),
                            "update", toJson(Map.of("pingTime", oldTime))
                    )
            ))));
            awaitUntil(Duration.ofSeconds(5), () -> Stage8ATm05Support.asLong(seed.findTaskDoc(taskId), "pingTime") == oldTime,
                    "不含 $set 外壳应包裹为 $set 且保留原 pingTime");

            // 3. 不存在的任务 -> 失败 pong
            String missingId = new ObjectId().toHexString();
            client.sendText(toJson(Map.of("type", "ping", "data", Map.of(
                    "pingType", "TASK_PING",
                    "data", Map.of(
                            "where", toJson(Map.of("_id", missingId)),
                            "update", toJson(Map.of("$set", Map.of("pingTime", 1L)))
                    )
            ))));
            String failResp = client.awaitMessage(m -> m.contains("Task not found by id: " + missingId), Duration.ofSeconds(5));
            assertTrue(failResp.contains("FAIL"), failResp);
        }
    }

    @Test
    @DisplayName("TM-05.2-06 PipeHandler 防自环、404 提示改写与 loadVika 密码解密补全")
    void shouldHandlePipeSelfLoop404RewriteAndLoadVika() {
        String extUserId = "ext-s8a-0206-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0206");
        String targetAgent = uniqueAgent("0206-tgt");
        String encodedSecret = AES256Util.Aes256Encode("vika-secret-token");
        ObjectId vikaConnId = seed.seedConnection(seed.uniqueName("vika"), "vika", "vika", Map.of(), admin);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", vikaConnId),
                new Document("$set", new Document("database_password", encodedSecret))
        );
        ObjectId qfConnId = seed.seedConnection(seed.uniqueName("qf"), "qingflow", "qf", Map.of(), admin);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", qfConnId),
                new Document("$set", new Document("database_password", AES256Util.Aes256Encode("qf-token")))
        );

        PipeHandler pipeHandler = (PipeHandler) WebSocketManager.getHandler(MessageType.PIPE.getType());
        assertNotNull(pipeHandler);

        // 自环忽略
        MessageInfo selfMsg = new MessageInfo();
        selfMsg.setType("pipe");
        selfMsg.setReceiver(agentId);
        pipeHandler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), selfMsg));
        assertTrue(seed.findMessageQueueDocs(agentId).isEmpty());

        // 空 receiver 忽略
        MessageInfo blankRecv = new MessageInfo();
        blankRecv.setType("pipe");
        pipeHandler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), blankRecv));

        // 404 改写 + loadVika vika 解密
        MessageInfo vikaMsg = new MessageInfo();
        vikaMsg.setType("pipe");
        vikaMsg.setReceiver(targetAgent);
        Map<String, Object> vikaData = new LinkedHashMap<>();
        vikaData.put("type", "loadVika");
        vikaData.put("id", vikaConnId.toHexString());
        vikaData.put("error", "HTTP 404 Not Found");
        vikaMsg.setData(vikaData);
        pipeHandler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), vikaMsg));
        List<Document> sent = seed.findMessageQueueDocs(targetAgent);
        assertEquals(1, sent.size());
        Document dataDoc = sent.get(0).get("data", Document.class);
        assertEquals("Please upgrade agent", dataDoc.getString("error"));
        assertEquals("vika-secret-token", dataDoc.getString("api_token"));
        assertEquals(agentId, sent.get(0).getString("sender"));

        // qingflow 解密写 accessToken
        String targetQf = uniqueAgent("0206-qf");
        MessageInfo qfMsg = new MessageInfo();
        qfMsg.setType("pipe");
        qfMsg.setReceiver(targetQf);
        qfMsg.setData(new LinkedHashMap<>(Map.of("type", "loadVika", "id", qfConnId.toHexString())));
        pipeHandler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), qfMsg));
        Document qfData = seed.findMessageQueueDocs(targetQf).get(0).get("data", Document.class);
        assertEquals("qf-token", qfData.getString("accessToken"));
    }

    @Test
    @DisplayName("TM-05.2-07 DataSyncHandler 五态驱动、data.result 解包与空 status NPE 缺陷")
    void shouldDriveDataSyncStatesAndExposeNullStatusNpe() {
        String extUserId = "ext-s8a-0207-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), admin);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), admin);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("dsh"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", admin);
        String agentId = uniqueAgent("0207");
        seed.seedOnlineWorker(agentId, admin);

        WebSocketHandler handler = WebSocketManager.getHandler(MessageType.DATA_SYNC.getType());
        assertNotNull(handler);

        // started via SUCCESS+result
        MessageInfo started = new MessageInfo();
        started.setType("pipe");
        started.setData(new LinkedHashMap<>(Map.of(
                "type", "dataSync",
                "status", "SUCCESS",
                "result", Map.of("opType", DataSyncMq.OP_TYPE_STARTED, "taskId", taskId.toHexString())
        )));
        try {
            handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), started));
            assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskId).getString("status"));

            // stopped directly from data（先切到 stopping 满足状态机前置状态）
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", taskId),
                    new Document("$set", new Document("status", TaskDto.STATUS_STOPPING))
            );
            MessageInfo stopped = new MessageInfo();
            stopped.setType("pipe");
            stopped.setData(new LinkedHashMap<>(Map.of(
                    "type", "dataSync",
                    "status", "OTHER",
                    "opType", DataSyncMq.OP_TYPE_STOPPED,
                    "taskId", taskId.toHexString()
            )));
            handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), stopped));
            assertEquals(TaskDto.STATUS_STOP, seed.findTaskDoc(taskId).getString("status"));

            // restarted -> running（先置 wait_run 满足状态机）
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", taskId),
                    new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN))
            );
            MessageInfo restarted = new MessageInfo();
            restarted.setType("pipe");
            restarted.setData(new LinkedHashMap<>(Map.of(
                    "type", "dataSync", "status", "SUCCESS",
                    "result", Map.of("opType", DataSyncMq.OP_TYPE_RESTARTED, "taskId", taskId.toHexString())
            )));
            handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), restarted));
            assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskId).getString("status"));

            // 已注释的 reseted / deleted 忽略不改状态
            for (String ignoredOp : List.of(DataSyncMq.OP_TYPE_RESETED, DataSyncMq.OP_TYPE_DELETED)) {
                MessageInfo ignored = new MessageInfo();
                ignored.setType("pipe");
                ignored.setData(new LinkedHashMap<>(Map.of("type", "dataSync", "status", "OTHER", "opType", ignoredOp, "taskId", taskId.toHexString())));
                handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), ignored));
                assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskId).getString("status"));
            }

            // complete -> complete
            MessageInfo completed = new MessageInfo();
            completed.setType("pipe");
            completed.setData(new LinkedHashMap<>(Map.of("type", "dataSync", "status", "OTHER", "opType", DataSyncMq.OP_TYPE_COMPLETE, "taskId", taskId.toHexString())));
            handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), completed));
            assertEquals(TaskDto.STATUS_COMPLETE, seed.findTaskDoc(taskId).getString("status"));

            // status == null -> NPE 缺陷
            MessageInfo nullStatus = new MessageInfo();
            nullStatus.setType("pipe");
            nullStatus.setData(new LinkedHashMap<>(Map.of("type", "dataSync", "opType", DataSyncMq.OP_TYPE_COMPLETE, "taskId", taskId.toHexString())));
            ItAssertions.expectKnownDefectException(
                    "tapdata/tapdata-baseit#25/TM-DEF-123",
                    "DataSyncHandler#handleMessage(L58) 直接调用 data.get(\"status\").equals(\"SUCCESS\")，缺 status 时抛 NullPointerException",
                    NullPointerException.class,
                    "Map.get(Object)\" is null",
                    () -> handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), nullStatus))
            );
        } catch (Exception e) {
            fail("unexpected exception: " + e.getMessage());
        }
    }

    @Test
    @DisplayName("TM-05.2-08 TestConnectionHandler 脱敏凭据还原、无效 ID 拒收与 editTest 密码回填")
    void shouldHandleTestConnectionMaskRestoreAndEditTestBackfill() throws Exception {
        String extUserId = "ext-s8a-0208-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0208");
        seed.seedOnlineWorker(agentId, admin);

        String realMysqlPwd = "real-db-pwd-0208";
        ObjectId mysqlConnId = seed.seedConnection(seed.uniqueName("mysql"), "Mysql", "mysql",
                Map.of("password", realMysqlPwd, "host", "127.0.0.1"), admin);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", mysqlConnId),
                new Document("$set", new Document("database_type", "Mysql"))
        );

        ObjectId mongoConnId = seed.seedConnection(seed.uniqueName("mongo"), "MongoDB", "mongo",
                Map.of("uri", "mongodb://u1:realMongoPwd@127.0.0.1:27017/db"), admin);

        TestConnectionHandler handler = (TestConnectionHandler) WebSocketManager.getHandler(MessageType.TEST_CONNECTION.getType());
        assertNotNull(handler);

        // 1. 无效 connectionId 且带脱敏 SSL -> Invalid connection ID
        MessageInfo badId = new MessageInfo();
        badId.setType("testConnection");
        badId.setData(new LinkedHashMap<>(Map.of(
                "id", "not-an-object-id",
                "database_type", "Mysql",
                "config", Map.of(DataSourceServiceUtil.SSL_KEY_CONFIG_PATH, DataSourceServiceUtil.SSL_KEY_MASK)
        )));
        handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), badId));
        List<Document> badMq = seed.findMessageQueueDocs(agentId);
        assertFalse(badMq.isEmpty());
        assertTrue(toJson(badMq.get(0)).contains("Invalid connection ID"), badMq.toString());
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, agentId);

        // 2. Mongo 脱敏 URI 还原后发往在线引擎
        String engineRecv = uniqueAgent("0208-eng");
        seed.seedOnlineWorker(engineRecv, admin);
        MessageInfo mongoMask = new MessageInfo();
        mongoMask.setType("testConnection");
        mongoMask.setData(new LinkedHashMap<>(Map.of(
                "id", mongoConnId.toHexString(),
                "database_type", "MongoDB",
                "accessNodeType", "MANUALLY_SPECIFIED_BY_THE_USER",
                "accessNodeProcessId", engineRecv,
                "config", new LinkedHashMap<>(Map.of("uri", "mongodb://u1:******@127.0.0.1:27017/db"))
        )));
        handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), mongoMask));
        List<Document> engMq = seed.findMessageQueueDocs(engineRecv);
        assertFalse(engMq.isEmpty(), "合法脱敏 Mongo URI 应还原后转发给引擎");
        assertTrue(toJson(engMq.get(0)).contains("realMongoPwd"), engMq.toString());
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, engineRecv);

        // 3. 非 Mongo editTest=true & "" -> 回填库中密码（passwordTag）
        ObjectId dbTypeId = seed.seedDatabaseType("Mysql", "mysql", "Mysql", "{}");
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", dbTypeId),
                new Document("$set", new Document("scope", "public").append("latest", true)
                        .append("properties", Map.of(
                                "connection", Map.of("properties", Map.of("password", Map.of("type", "string", "x-component", "Password")))
                        )))
        );
        MessageInfo editEmpty = new MessageInfo();
        editEmpty.setType("testConnection");
        editEmpty.setData(new LinkedHashMap<>(Map.of(
                "id", mysqlConnId.toHexString(),
                "database_type", "Mysql",
                "editTest", true,
                "accessNodeType", "MANUALLY_SPECIFIED_BY_THE_USER",
                "accessNodeProcessId", engineRecv,
                "config", new LinkedHashMap<>(Map.of("password", "", "host", "127.0.0.1"))
        )));
        handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), editEmpty));
        List<Document> editMq = seed.findMessageQueueDocs(engineRecv);
        assertFalse(editMq.isEmpty());
        assertTrue(toJson(editMq.get(0)).contains(realMysqlPwd), editMq.toString());
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, engineRecv);
        trackedMqIds.add(engineRecv);

        // 4. 库中缺 SSL 凭据 -> Stored SSL credential is unavailable
        MessageInfo missingSsl = new MessageInfo();
        missingSsl.setType("testConnection");
        missingSsl.setData(new LinkedHashMap<>(Map.of(
                "id", mysqlConnId.toHexString(),
                "database_type", "Mysql",
                "accessNodeType", "MANUALLY_SPECIFIED_BY_THE_USER",
                "accessNodeProcessId", engineRecv,
                "config", new LinkedHashMap<>(Map.of(DataSourceServiceUtil.SSL_KEY_CONFIG_PATH, DataSourceServiceUtil.SSL_KEY_MASK))
        )));
        handler.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), missingSsl));
        List<Document> sslErrMq = seed.findMessageQueueDocs(agentId);
        assertTrue(toJson(sslErrMq).contains("Stored SSL credential is unavailable"), sslErrMq.toString());
    }

    @Test
    @DisplayName("TM-05.2-09 TestConnectionHandler 引擎路由、empty availableAgents 与 platformInfo Boolean NPE 缺陷")
    void shouldExposeTestConnectionEmptyAgentAndPlatformInfoBugs() throws Exception {
        String extUserId = "ext-s8a-0209-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String sender = uniqueAgent("0209-sender");
        TestConnectionHandler handler = (TestConnectionHandler) WebSocketManager.getHandler(MessageType.TEST_CONNECTION.getType());

        // 0. AUTOMATIC_PLATFORM_ALLOCATION / accessNodeTypeEmpty=true 走 scheduleTaskToEngine 正向路由
        String autoTag = "s8a-auto-" + System.nanoTime();
        String autoEngine = uniqueAgent("0209-auto");
        ObjectId autoWid = seed.seedOnlineWorker(autoEngine, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", autoWid), new Document("$set", new Document("agentTags", List.of(autoTag))));
        MessageInfo autoMsg = new MessageInfo();
        autoMsg.setType("testConnection");
        autoMsg.setData(new LinkedHashMap<>(Map.of(
                "database_type", "Mysql",
                "accessNodeTypeEmpty", true,
                "platformInfo", Map.of("zone", autoTag)
        )));
        handler.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), autoMsg));
        assertFalse(seed.findMessageQueueDocs(autoEngine).isEmpty(), "accessNodeTypeEmpty=true 应经 scheduleTaskToEngine 路由至 autoEngine");
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, autoEngine);

        // 0b. 引擎组展开 + priorityProcessId 优选命中目标引擎
        String prio1 = uniqueAgent("0209-p1");
        String prio2 = uniqueAgent("0209-p2");
        seed.seedOnlineWorker(prio1, admin);
        seed.seedOnlineWorker(prio2, admin);
        ObjectId groupId = Stage8ATm05Support.seedAgentGroup(seed, mongoTemplate, "grp-s8a-0209-" + System.nanoTime(),
                List.of(prio1, prio2), false, admin.getUserId(), admin.getCustomerId());
        MessageInfo grpMsg = new MessageInfo();
        grpMsg.setType("testConnection");
        grpMsg.setData(new LinkedHashMap<>(Map.of(
                "database_type", "Mysql",
                "accessNodeType", "MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP",
                "accessNodeProcessId", groupId.toHexString(),
                "priorityProcessId", prio2
        )));
        handler.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), grpMsg));
        assertFalse(seed.findMessageQueueDocs(prio2).isEmpty(), "priorityProcessId 应优先路由至 prio2");
        assertTrue(seed.findMessageQueueDocs(prio1).isEmpty());
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, prio2);

        // 1. availableAgents 为空时 216 行未 return，220 行 get(0) 抛越界被吞后改回 "Worker not found, receiver is blank"（复用 Stage 6 #34/TM-DEF-79）
        String offlineAgent = uniqueAgent("0209-offline");
        MessageInfo offlineMsg = new MessageInfo();
        offlineMsg.setType("testConnection");
        offlineMsg.setData(new LinkedHashMap<>(Map.of(
                "database_type", "Mysql",
                "accessNodeType", "MANUALLY_SPECIFIED_BY_THE_USER",
                "accessNodeProcessId", offlineAgent
        )));
        handler.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), offlineMsg));
        String offlineJson = toJson(seed.findMessageQueueDocs(sender));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#34/TM-DEF-79",
                "TestConnectionHandler#handleMessage(L216-L220) availableAgents 为空时未 return，L220 .get(0) 越界被 catch 吞掉导致错误文案被覆盖为 Worker not found, receiver is blank",
                "Worker not found, receiver is blank",
                () -> assertTrue(offlineJson.contains("Worker " + offlineAgent + " not available"),
                        "应保留 Worker <id> not available 精准文案: " + offlineJson)
        );
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, sender);

        // 2. platformInfo 含 Boolean 键时 L115 platformInfos.get(0) 抛 NPE（复用 Stage 6 #34/TM-DEF-80）
        MessageInfo boolPlatform = new MessageInfo();
        boolPlatform.setType("testConnection");
        boolPlatform.setData(new LinkedHashMap<>(Map.of(
                "database_type", "Mysql",
                "platformInfo", Map.of("internet", Boolean.TRUE)
        )));
        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#34/TM-DEF-80",
                "TestConnectionHandler#handleMessage(L115) 误写 platformInfos.get(0) 而非 platformInfos.get(o)，导致 Boolean 键触发 NullPointerException",
                NullPointerException.class,
                "null",
                () -> handler.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), boolPlatform))
        );
    }

    @Test
    @DisplayName("TM-05.2-10 TestExternalStorageHandler 校验、掩码还原与错包封装格式")
    void shouldHandleTestExternalStorageValidationMaskRestoreAndErrorEnvelope() throws Exception {
        String extUserId = "ext-s8a-0210-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String sender = uniqueAgent("0210-sender");
        TestExternalStorageHandler handler = (TestExternalStorageHandler) WebSocketManager.getHandler(MessageType.TEST_EXTERNAL_STORAGE.getType());

        // 空 userId
        MessageInfo emptyUser = new MessageInfo();
        emptyUser.setType("testExternalStorage");
        emptyUser.setData(new LinkedHashMap<>());
        handler.handleMessage(new WebSocketContext("s1", sender, "", emptyUser));
        String errMq = toJson(seed.findMessageQueueDocs(sender));
        assertTrue(errMq.contains("testConnectionResult"), errMq);
        assertTrue(errMq.contains("UserId is blank"), errMq);
        assertTrue(errMq.contains("\"status\":\"invalid\""), errMq);
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, sender);

        // id != null 不存在 -> NotFoundStorage
        MessageInfo notFound = new MessageInfo();
        notFound.setType("testExternalStorage");
        notFound.setData(new LinkedHashMap<>(Map.of("id", new ObjectId().toHexString())));
        handler.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), notFound));
        String nfJson = toJson(seed.findMessageQueueDocs(sender));
        assertTrue(nfJson.contains("NotFoundStorage"), nfJson);
        cleanupMessageQueueBySenderOrReceiver(mongoTemplate, sender);

        // 已存配置含 MASK_PWD 还原（先播种 MongoDB DatabaseTypes 保证 newMongoDBConnections 非空）
        ObjectId dbTypeId = seed.seedDatabaseType("mongodb", "mongo-hash-0210", "MongoDB", "{}");
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", dbTypeId),
                new Document("$set", new Document("scope", "public").append("latest", true)
                        .append("qcType", "GA").append("tags", List.of("All")))
        );
        String realUri = "mongodb://extUser:realExtPwd@127.0.0.1:27017/extdb";
        ObjectId storageId = seed.seedExternalStorage(seed.uniqueName("es"), "mongodb", realUri, false, admin);
        mongoTemplate.getCollection(TmTestData.COLL_EXTERNAL_STORAGE).updateOne(
                new Document("_id", storageId),
                new Document("$set", new Document("accessToken", "real-ext-token").append("sslKey", "real-ssl-key"))
        );

        MessageInfo wrapped = handler.wrapMessageInfo(admin, new LinkedHashMap<>(Map.of(
                "id", storageId.toHexString(),
                "type", "mongodb",
                "uri", "mongodb://extUser:" + ExternalStorageDto.MASK_PWD + "@127.0.0.1:27017/extdb",
                "accessToken", ExternalStorageDto.MASK_PWD,
                "sslKey", ExternalStorageDto.MASK_PWD
        )), MessageType.TEST_CONNECTION);
        assertNotNull(wrapped);
        String wrappedJson = toJson(wrapped.getData());
        assertTrue(wrappedJson.contains("realExtPwd"), wrappedJson);
        assertTrue(wrappedJson.contains("real-ext-token"), wrappedJson);
        assertTrue(wrappedJson.contains("real-ssl-key"), wrappedJson);
    }

    @Test
    @DisplayName("TM-05.2-11 QueryIndexesHandler 缺参即刻报错与真实 sender 透传")
    void shouldRejectInvalidQueryIndexesAndPassRealSender() throws Exception {
        String extUserId = "ext-s8a-0211-" + System.nanoTime();
        UserDetail owner = seed.seedRegularUser(extUserId);
        ObjectId connId = seed.seedConnection(seed.uniqueName("qi"), "Mysql", "mysql", Map.of(), owner);
        String agentId = uniqueAgent("0211");
        seed.seedOnlineWorker(agentId, owner);

        QueryIndexesHandler handler = (QueryIndexesHandler) WebSocketManager.getHandler(MessageType.QUERY_INDEXES.getType());
        assertNotNull(handler);

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            // 缺 tableName 即刻回发 queryIndexesResult ERROR
            MessageInfo missingTable = new MessageInfo();
            missingTable.setType("queryIndexes");
            missingTable.setData(new LinkedHashMap<>(Map.of("connectionId", connId.toHexString(), "reqId", "req-qi-1")));
            handler.handleMessage(new WebSocketContext("s1", agentId, owner.getUserId(), missingTable));
            String errResp = client.awaitMessage(m -> m.contains("req-qi-1") && m.contains("queryIndexesResult"), Duration.ofSeconds(5));
            assertTrue(errResp.contains("ERROR"), errResp);

            // 合法请求透传真实 context.getSender() 且 context.getUserId() 为空时回退 connectionDto.userId
            ServingIndexService orig = (ServingIndexService) ReflectionTestUtils.getField(handler, "servingIndexService");
            ServingIndexService mockServing = mock(ServingIndexService.class);
            ReflectionTestUtils.setField(handler, "servingIndexService", mockServing);
            try {
                MessageInfo okMsg = new MessageInfo();
                okMsg.setType("queryIndexes");
                okMsg.setData(new LinkedHashMap<>(Map.of(
                        "connectionId", connId.toHexString(),
                        "tableName", "orders",
                        "reqId", "req-qi-2"
                )));
                handler.handleMessage(new WebSocketContext("s1", agentId, null, okMsg));
                verify(mockServing).sendQueryIndexes(any(), eq("orders"), eq("req-qi-2"), eq(agentId), any(UserDetail.class));
            } finally {
                ReflectionTestUtils.setField(handler, "servingIndexService", orig);
            }
        }
    }

    @Test
    @DisplayName("TM-05.2-12 LoadJarHandler/TransformerHandler 转发与 DownLoadConnectorHandler 未注入差异")
    void shouldForwardLoadJarTransformerAndVerifyDownloadConnectorUninjected() throws Exception {
        String extUserId = "ext-s8a-0212-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0212");
        seed.seedOnlineWorker(agentId, admin);

        String sender = uniqueAgent("0212-sender");
        LoadJarHandler loadJar = (LoadJarHandler) WebSocketManager.getHandler(MessageType.LOADJAR.getType());
        TransformerHandler transformer = (TransformerHandler) WebSocketManager.getHandler(MessageType.TRANSFORMER.getType());
        DownLoadConnectorHandler dl = (DownLoadConnectorHandler) WebSocketManager.getHandler(MessageType.DOWNLOAD_CONNECTOR.getType());
        TestConnectionHandler springTestConn = (TestConnectionHandler) WebSocketManager.getHandler(MessageType.TEST_CONNECTION.getType());
        assertNotNull(loadJar);
        assertNotNull(transformer);
        assertNotNull(dl);
        assertNotNull(springTestConn);

        MessageInfo ljMsg = new MessageInfo();
        ljMsg.setType("loadJar");
        ljMsg.setData(new LinkedHashMap<>(Map.of("jarName", "demo.jar")));
        loadJar.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), ljMsg));
        assertEquals("pipe", ljMsg.getType());
        assertEquals("loadJar", ljMsg.getData().get("type"));

        MessageInfo tfMsg = new MessageInfo();
        tfMsg.setType("transformer");
        tfMsg.setData(new LinkedHashMap<>(Map.of("op", "check")));
        transformer.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), tfMsg));
        assertEquals("pipe", tfMsg.getType());
        assertEquals("transformer", tfMsg.getData().get("type"));

        // 对比容器 TestConnectionHandler（webSocketAudit!=null 且触发审计）vs DownLoadConnectorHandler 内部 new（0 次审计）
        com.tapdata.tm.audit.WebSocketAudit origAudit =
                (com.tapdata.tm.audit.WebSocketAudit) ReflectionTestUtils.getField(springTestConn, "webSocketAudit");
        com.tapdata.tm.audit.WebSocketAudit spyAudit = mock(com.tapdata.tm.audit.WebSocketAudit.class);
        ReflectionTestUtils.setField(springTestConn, "webSocketAudit", spyAudit);
        try {
            MessageInfo dlMsg = new MessageInfo();
            dlMsg.setType("downloadConnector");
            dlMsg.setData(new LinkedHashMap<>(Map.of("database_type", "Mysql", "accessNodeType", "AUTOMATIC_PLATFORM_ALLOCATION")));
            dl.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), dlMsg));
            assertEquals("pipe", dlMsg.getType());
            assertEquals("downloadConnector", dlMsg.getData().get("type"));
            org.mockito.Mockito.verifyNoInteractions(spyAudit);

            MessageInfo tcMsg = new MessageInfo();
            tcMsg.setType("testConnection");
            tcMsg.setData(new LinkedHashMap<>(Map.of("database_type", "Mysql", "accessNodeType", "AUTOMATIC_PLATFORM_ALLOCATION")));
            springTestConn.handleMessage(new WebSocketContext("s1", sender, admin.getUserId(), tcMsg));
            verify(spyAudit).testRequested(any(), any(), any());
        } finally {
            ReflectionTestUtils.setField(springTestConn, "webSocketAudit", origAudit);
        }

        List<Document> forwarded = seed.findMessageQueueDocs(agentId);
        List<String> forwardedTypes = forwarded.stream()
                .map(d -> d.get("data", Document.class).getString("type")).toList();
        assertTrue(forwardedTypes.contains("loadJar"), forwardedTypes.toString());
        assertTrue(forwardedTypes.contains("transformer"), forwardedTypes.toString());
        assertTrue(forwardedTypes.contains("downloadConnector"), forwardedTypes.toString());

        // 无在线 Worker 时 loadJar/transformer 回发 sender 含 status=error 与 msg="Worker not found,receiver is blank"
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateMany(
                new Document("worker_type", "connector"),
                new Document("$set", new Document("stopping", true))
        );
        try {
            String noWorkerSender = uniqueAgent("0212-noworker");
            MessageInfo ljNoW = new MessageInfo();
            ljNoW.setType("loadJar");
            ljNoW.setData(new LinkedHashMap<>(Map.of("jarName", "missing.jar")));
            com.tapdata.tm.worker.service.WorkerService origWs =
                    (com.tapdata.tm.worker.service.WorkerService) ReflectionTestUtils.getField(loadJar, "workerService");
            com.tapdata.tm.worker.service.WorkerService delegateWs = mock(
                    com.tapdata.tm.worker.service.WorkerService.class,
                    org.mockito.AdditionalAnswers.delegatesTo(origWs));
            org.mockito.Mockito.doReturn(new com.tapdata.tm.worker.vo.CalculationEngineVo())
                    .when(delegateWs).scheduleTaskToEngine(any(com.tapdata.tm.commons.base.dto.SchedulableDto.class), any(), any(), any());
            ReflectionTestUtils.setField(loadJar, "workerService", delegateWs);
            try {
                loadJar.handleMessage(new WebSocketContext("s1", noWorkerSender, admin.getUserId(), ljNoW));
            } finally {
                ReflectionTestUtils.setField(loadJar, "workerService", origWs);
            }
            String errMq = toJson(seed.findMessageQueueDocs(noWorkerSender));
            assertTrue(errMq.contains("\"status\":\"error\""), errMq);
            assertTrue(errMq.contains("Worker not found,receiver is blank"), errMq);

            com.tapdata.tm.worker.service.WorkerService origTfWs =
                    (com.tapdata.tm.worker.service.WorkerService) ReflectionTestUtils.getField(transformer, "workerService");
            ReflectionTestUtils.setField(transformer, "workerService", delegateWs);
            MessageInfo tfNoW = new MessageInfo();
            tfNoW.setType("transformer");
            tfNoW.setData(new LinkedHashMap<>(Map.of("op", "check")));
            String tfSender = uniqueAgent("0212-tf-noworker");
            try {
                transformer.handleMessage(new WebSocketContext("s1", tfSender, admin.getUserId(), tfNoW));
            } finally {
                ReflectionTestUtils.setField(transformer, "workerService", origTfWs);
            }
            String tfErrMq = toJson(seed.findMessageQueueDocs(tfSender));
            assertTrue(tfErrMq.contains("\"status\":\"error\""), tfErrMq);
            assertTrue(tfErrMq.contains("Worker not found,receiver is blank"), tfErrMq);
        } finally {
            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateMany(
                    new Document("process_id", agentId),
                    new Document("$set", new Document("stopping", false))
            );
        }
    }

    @Test
    @DisplayName("TM-05.2-13 CreateTableDDLHandler/DropTableHandler 空桩缺陷与 PongHandler no-op")
    void shouldVerifyDdlDropEmptyStubsAndPongNoOp() throws Exception {
        String extUserId = "ext-s8a-0213-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String agentId = uniqueAgent("0213");
        seed.seedOnlineWorker(agentId, admin);

        CreateTableDDLHandler ddl = (CreateTableDDLHandler) WebSocketManager.getHandler(MessageType.CREATETABLEDDL.getType());
        DropTableHandler drop = (DropTableHandler) WebSocketManager.getHandler(MessageType.DROP_TABLE.getType());
        PongHandler pong = (PongHandler) WebSocketManager.getHandler(MessageType.PONG.getType());

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);

            // 空 userId 回发提示
            MessageInfo ddlEmpty = new MessageInfo();
            ddlEmpty.setType("createTableDDL");
            ddlEmpty.setData(new LinkedHashMap<>());
            ddl.handleMessage(new WebSocketContext("s1", agentId, "", ddlEmpty));
            assertNotNull(client.awaitMessage(m -> m.contains("UserId is blank"), Duration.ofSeconds(5)));

            // 合法用户下仅改 type=pipe，未发送 MessageQueue
            long beforeMq = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).countDocuments();
            MessageInfo ddlOk = new MessageInfo();
            ddlOk.setType("createTableDDL");
            ddlOk.setData(new LinkedHashMap<>(Map.of("sql", "CREATE TABLE t(id INT)")));
            ddl.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), ddlOk));
            assertEquals("pipe", ddlOk.getType());

            MessageInfo dropOk = new MessageInfo();
            dropOk.setType("dropTable");
            dropOk.setData(new LinkedHashMap<>(Map.of("table", "t")));
            drop.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), dropOk));
            assertEquals("pipe", dropOk.getType());

            long afterMq = mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).countDocuments();
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#25/TM-DEF-124",
                    "CreateTableDDLHandler(L27-L44) 与 DropTableHandler(L27-L44) 在合法用户下仅改写 type=pipe 后直接结束，未发送到 MessageQueueService",
                    "but was: <false>",
                    () -> assertTrue(afterMq > beforeMq, "DDL/Drop 请求应转发消息到 MessageQueue")
            );

            // PongHandler 完全 no-op
            int beforePong = client.receivedMessages().size();
            pong.handleMessage(new WebSocketContext("s1", agentId, admin.getUserId(), new MessageInfo()));
            assertEquals(beforePong, client.receivedMessages().size());
        }
    }

    @Test
    @DisplayName("TM-05.2-14 WatchHandler ChangeStream 订阅、租户归属校验与空 fields NPE 缺陷")
    void shouldVerifyWatchTenantCheckAndNullFieldsNpe() throws Exception {
        String extA = "ext-s8a-0214a-" + System.nanoTime();
        String extB = "ext-s8a-0214b-" + System.nanoTime();
        UserDetail userA = seed.seedRegularUser(extA);
        UserDetail userB = seed.seedRegularUser(extB);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), userA);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), userA);
        ObjectId taskA = seed.seedSyncTask(seed.uniqueName("wa"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", userA);
        ObjectId taskB = seed.seedSyncTask(seed.uniqueName("wb"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", userB);
        String agentId = uniqueAgent("0214");
        seed.seedOnlineWorker(agentId, userA);

        WatchHandler watchHandler = (WatchHandler) WebSocketManager.getHandler(MessageType.WATCH.getType());

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extA)) {
            trackSession(agentId);
            String sid = WebSocketManager.getSessionByUid(agentId).getId();

            // 1. 缺 collection
            MessageInfo noColl = new MessageInfo();
            noColl.setType("watch");
            watchHandler.handleMessage(new WebSocketContext(sid, agentId, userA.getUserId(), noColl));
            assertNotNull(client.awaitMessage(m -> m.contains("CollectionName is empty"), Duration.ofSeconds(5)));

            // 2. 跨租户混合 ID -> 拒绝并返回 Existing ids
            MessageInfo mixed = new MessageInfo();
            mixed.setType("watch");
            mixed.setCollection("DataFlow");
            mixed.setFilter(Map.of("where", Map.of("fullDocument._id", Map.of("$in", List.of(taskA.toHexString(), taskB.toHexString())))));
            watchHandler.handleMessage(new WebSocketContext(sid, agentId, userA.getUserId(), mixed));
            assertNotNull(client.awaitMessage(m -> m.contains("Existing ids"), Duration.ofSeconds(5)));

            // 3. filter.fields == null -> L100 NPE 缺陷（DataFlow 实体映射集合名 DataFlows）
            String dfId = taskA.toHexString();
            mongoTemplate.getCollection("DataFlows").insertOne(new Document("_id", taskA).append("user_id", userA.getUserId()));
            seed.track("DataFlows", taskA);
            MessageInfo nullFields = new MessageInfo();
            nullFields.setType("watch");
            nullFields.setCollection("DataFlows");
            nullFields.setFilter(Map.of("where", Map.of("fullDocument._id", Map.of("$in", List.of(dfId)))));
            ItAssertions.expectKnownDefect(
                    "tapdata/tapdata-baseit#25/TM-DEF-125",
                    "WatchHandler#handleMessage(L100) 当 filter.fields 为 null 时直接调用 fields.keySet() 抛 NullPointerException",
                    NullPointerException.class,
                    ex -> true,
                    () -> watchHandler.handleMessage(new WebSocketContext(sid, agentId, userA.getUserId(), nullFields))
            );

            // 4. 传入非空 filter.fields 成功登记 watchCacheMap（且默认追加 fullDocument._id）
            MessageInfo okWatch = new MessageInfo();
            okWatch.setType("watch");
            okWatch.setCollection("DataFlows");
            okWatch.setFilter(Map.of(
                    "where", Map.of("fullDocument._id", Map.of("$in", List.of(dfId))),
                    "fields", Map.of("fullDocument.status", true)
            ));
            watchHandler.handleMessage(new WebSocketContext(sid, agentId, userA.getUserId(), okWatch));
            assertTrue(WatchHandler.watchCacheMap.containsKey("DataFlows"));
            assertNotNull(WatchHandler.watchCacheMap.get("DataFlows").getContainer());
        }
    }

    @Test
    @DisplayName("TM-05.2-15 EditFlushHandler 任务编辑刷新订阅去重转移与初推最新版本")
    void shouldHandleEditFlushDedupTransferAndInitialPush() {
        String extUserId = "ext-s8a-0215-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), admin);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), admin);
        ObjectId task1 = seed.seedSyncTask(seed.uniqueName("ef1"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", admin);
        ObjectId task2 = seed.seedSyncTask(seed.uniqueName("ef2"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", admin);
        String agentId = uniqueAgent("0215");
        seed.seedOnlineWorker(agentId, admin);

        EditFlushHandler handler = (EditFlushHandler) WebSocketManager.getHandler(MessageType.EDIT_FLUSH.getType());

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);
            String sid = WebSocketManager.getSessionByUid(agentId).getId();

            // 空 taskId / 空 opType 错误回包
            MessageInfo noTask = new MessageInfo();
            noTask.setType("editFlush");
            noTask.setData(Map.of("opType", "subscribe"));
            handler.handleMessage(new WebSocketContext(sid, agentId, admin.getUserId(), noTask));
            assertNotNull(client.awaitMessage(m -> m.contains("task id is blank"), Duration.ofSeconds(5)));

            MessageInfo noOp = new MessageInfo();
            noOp.setType("editFlush");
            noOp.setTaskId(task1.toHexString());
            noOp.setData(Map.of());
            handler.handleMessage(new WebSocketContext(sid, agentId, admin.getUserId(), noOp));
            assertNotNull(client.awaitMessage(m -> m.contains("operation type is blank"), Duration.ofSeconds(5)));

            MessageInfo m1 = new MessageInfo();
            m1.setType("editFlush");
            m1.setTaskId(task1.toHexString());
            m1.setData(Map.of("opType", "subscribe"));
            handler.handleMessage(new WebSocketContext(sid, agentId, admin.getUserId(), m1));
            assertNotNull(client.awaitMessage(m -> m.contains("updateVersion") && m.contains(task1.toHexString()), Duration.ofSeconds(5)));

            // 同 sessionId 再订阅 task2：EditFlushHandler.java:89 仅查新任务列表导致旧 task1 仍残留 sid（TM-DEF-127）
            MessageInfo m2 = new MessageInfo();
            m2.setType("editFlush");
            m2.setTaskId(task2.toHexString());
            m2.setData(Map.of("opType", "subscribe"));
            handler.handleMessage(new WebSocketContext(sid, agentId, admin.getUserId(), m2));
            assertNotNull(client.awaitMessage(m -> m.contains("updateVersion") && m.contains(task2.toHexString()), Duration.ofSeconds(5)));
            assertTrue(EditFlushHandler.editFlushMap.containsKey(task2.toHexString()));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#25/TM-DEF-127",
                    "EditFlushHandler(L89) 与 TransformerStatusPushHandler(L100) 切换任务订阅时仅在新任务列表判重，导致旧任务列表中仍残留当前 sessionId",
                    "but was: <true>",
                    () -> assertFalse(EditFlushHandler.editFlushMap.getOrDefault(task1.toHexString(), Collections.emptyList())
                            .stream().anyMatch(c -> sid.equals(c.getSessionId())), "切换任务后 task1 不应再残留 sid")
            );

            EditFlushHandler.removeSession(sid);
            assertTrue(EditFlushHandler.editFlushMap.getOrDefault(task2.toHexString(), Collections.emptyList()).isEmpty());
            assertTrue(EditFlushHandler.cacheEmptyTime.get() > 0L);
        }
    }

    @Test
    @DisplayName("TM-05.2-16 LogsHandler Mongo 分支归属校验与历史回放及 NotificationHandler 订阅")
    void shouldVerifyLogsMongoHistoryAndNotificationSubscription() throws Exception {
        String extA = "ext-s8a-0216a-" + System.nanoTime();
        String extB = "ext-s8a-0216b-" + System.nanoTime();
        UserDetail userA = seed.seedRegularUser(extA);
        UserDetail userB = seed.seedRegularUser(extB);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), userA);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), userA);
        ObjectId taskA = seed.seedSyncTask(seed.uniqueName("lg"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", userA);
        ObjectId logId = new ObjectId();
        mongoTemplate.getCollection(COLL_LOGS).insertOne(new Document("_id", logId)
                .append("contextMap", new Document("dataFlowId", taskA.toHexString()))
                .append("message", "hello-log-0216")
                .append("createAt", new Date()));
        seed.track(COLL_LOGS, logId);
        String agentId = uniqueAgent("0216");
        seed.seedOnlineWorker(agentId, userA);

        LogsHandler logsHandler = (LogsHandler) WebSocketManager.getHandler(MessageType.LOGS.getType());
        NotificationHandler notifHandler = (NotificationHandler) WebSocketManager.getHandler(MessageType.NOTIFICATION.getType());

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extA)) {
            trackSession(agentId);
            String sid = WebSocketManager.getSessionByUid(agentId).getId();

            // 越权查他人任务日志
            MessageInfo unauthLog = new MessageInfo();
            unauthLog.setType("logs");
            unauthLog.setFilter(Map.of("where", Map.of("contextMap.dataFlowId", Map.of("eq", taskA.toHexString()))));
            logsHandler.handleMessage(new WebSocketContext(sid, agentId, userB.getUserId(), unauthLog));
            assertNotNull(client.awaitMessage(m -> m.contains("DataFlow info was not found"), Duration.ofSeconds(5)));

            // 本人查询历史日志并完成消费置 enabled=false
            MessageInfo okLog = new MessageInfo();
            okLog.setType("logs");
            okLog.setFilter(Map.of("where", Map.of("contextMap.dataFlowId", Map.of("eq", taskA.toHexString())), "order", "desc", "limit", 5));
            logsHandler.handleMessage(new WebSocketContext(sid, agentId, userA.getUserId(), okLog));
            String logResp = client.awaitMessage(m -> m.contains("hello-log-0216"), Duration.ofSeconds(5));
            assertTrue(logResp.contains("logs"), logResp);
            assertFalse(LogsHandler.logsMap.get(taskA.toHexString()).get(0).getEnabled());

            // NotificationHandler 空 userId 报错，合法 userId 登记 notificationMap
            MessageInfo notifEmpty = new MessageInfo();
            notifEmpty.setType("notification");
            notifHandler.handleMessage(new WebSocketContext(sid, agentId, "", notifEmpty));
            assertNotNull(client.awaitMessage(m -> m.contains("UserId is blank"), Duration.ofSeconds(5)));

            MessageInfo notif = new MessageInfo();
            notif.setType("notification");
            notifHandler.handleMessage(new WebSocketContext(sid, agentId, userA.getUserId(), notif));
            assertTrue(NotificationHandler.notificationMap.get(userA.getUserId()).containsKey(sid));
            NotificationHandler.removeSession(sid);
            assertFalse(NotificationHandler.notificationMap.containsKey(userA.getUserId()));
        }
    }

    @Test
    @DisplayName("TM-05.2-17 TransformerStatusPushHandler、UnsubscribeHandler(logs已修/insight未修) 与 DataFlowInsight 未注册缺陷")
    void shouldVerifyTransformerStatusUnsubscribeFixAndDataFlowInsightUnregistered() throws Exception {
        String extUserId = "ext-s8a-0217-" + System.nanoTime();
        UserDetail user = seed.seedRegularUser(extUserId);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), user);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), user);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("tfp"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", user);
        String agentId = uniqueAgent("0217");
        seed.seedOnlineWorker(agentId, user);

        TransformerStatusPushHandler tfHandler = (TransformerStatusPushHandler) WebSocketManager.getHandler(MessageType.TRANSFORMER_STATUS_PUSH.getType());
        UnsubscribeHandler unsubHandler = (UnsubscribeHandler) WebSocketManager.getHandler(MessageType.UNSUBSCRIBE.getType());
        LogsHandler logsHandler = (LogsHandler) WebSocketManager.getHandler(MessageType.LOGS.getType());
        NotificationHandler notifHandler = (NotificationHandler) WebSocketManager.getHandler(MessageType.NOTIFICATION.getType());

        try (MinimalEngineClient client = MinimalEngineClient.connect(localPort, agentId, extUserId)) {
            trackSession(agentId);
            String sid = WebSocketManager.getSessionByUid(agentId).getId();

            MessageInfo tfMsg = new MessageInfo();
            tfMsg.setType("metadataTransformerProgress");
            tfMsg.setData(Map.of("dataFlowId", taskId.toHexString(), "stageId", "s1"));
            tfHandler.handleMessage(new WebSocketContext(sid, agentId, user.getUserId(), tfMsg));
            assertTrue(TransformerStatusPushHandler.transformMap.containsKey(taskId.toHexString()));

            // 同 sessionId 切换订阅至 task2，验证 TransformerStatusPushHandler.java:100 仅在新列表判重导致 task1 残留 sid（TM-DEF-127）
            ObjectId task2 = seed.seedSyncTask(seed.uniqueName("tfp2"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", user);
            MessageInfo tfMsg2 = new MessageInfo();
            tfMsg2.setType("metadataTransformerProgress");
            tfMsg2.setData(Map.of("dataFlowId", task2.toHexString(), "stageId", "s2"));
            tfHandler.handleMessage(new WebSocketContext(sid, agentId, user.getUserId(), tfMsg2));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#25/TM-DEF-127",
                    "EditFlushHandler(L89) 与 TransformerStatusPushHandler(L100) 切换任务订阅时仅在新任务列表判重，导致旧任务列表中仍残留当前 sessionId",
                    "but was: <true>",
                    () -> assertFalse(TransformerStatusPushHandler.transformMap.getOrDefault(taskId.toHexString(), Collections.emptyList())
                            .stream().anyMatch(c -> sid.equals(c.getSessionId())), "切换任务后 task1 不应再残留 sid")
            );

            MessageInfo logMsg = new MessageInfo();
            logMsg.setType("logs");
            logMsg.setFilter(Map.of("where", Map.of("contextMap.dataFlowId", Map.of("eq", taskId.toHexString()))));
            logsHandler.handleMessage(new WebSocketContext(sid, agentId, user.getUserId(), logMsg));
            assertTrue(LogsHandler.logsMap.containsKey(taskId.toHexString()));

            MessageInfo notifMsg = new MessageInfo();
            notifMsg.setType("notification");
            notifHandler.handleMessage(new WebSocketContext(sid, agentId, user.getUserId(), notifMsg));
            assertTrue(NotificationHandler.notificationMap.containsKey(user.getUserId()));

            // 退订 logs,notification,metadataTransformerProgress —— FixOps 6ec2162d84 已修复 logs 真清理！
            MessageInfo unsub = new MessageInfo();
            unsub.setType("unsubscribe");
            unsub.setMessageType("logs,notification,metadataTransformerProgress,dataFlowInsight");
            unsubHandler.handleMessage(new WebSocketContext(sid, agentId, user.getUserId(), unsub));
            assertNotNull(client.awaitMessage(m -> m.contains("unsubscribed successfully"), Duration.ofSeconds(5)));

            // 硬断言 FixOps 已修项
            assertFalse(LogsHandler.logsMap.containsKey(taskId.toHexString()), "FixOps 6ec2162d84 后退订 logs 必须真清理 logsMap");
            assertFalse(NotificationHandler.notificationMap.containsKey(user.getUserId()));
            assertFalse(TransformerStatusPushHandler.transformMap.containsKey(taskId.toHexString()));

            // DataFlowInsightHandler @WebSocketMessageHandler 被注释，运行时无法命中处理器
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#25/TM-DEF-140",
                    "DataFlowInsightHandler(L43) @WebSocketMessageHandler 注解被注释导致运行时未注册，且 UnsubscribeHandler(L45) 仍注释掉 DataFlowInsightHandler.removeSession",
                    "not <null>",
                    () -> assertNotNull(WebSocketManager.getHandler(MessageType.DATA_FLOW_INSIGHT.getType()),
                            "type=dataFlowInsight 应在 WebSocketManager 中注册处理器")
            );
        }
    }
}
