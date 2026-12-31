package com.tapdata.tm.cluster;

import com.tapdata.tm.cluster.dto.ComponentStoppedRequest;
import com.tapdata.tm.cluster.service.ClusterComponentStopService;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.clusterOperation.constant.AgentStatusEnum;
import com.tapdata.tm.clusterOperation.service.ClusterOperationService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalClusterClient;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskRestartSchedule;
import com.tapdata.tm.ws.endpoint.WebSocketClusterServer;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.http.HttpResponse;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_CLUSTER_OPERATION;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.cleanupMessageQueueBySenderOrReceiver;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedClusterOperation;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Tag("tm-l2")
@DisplayName("TM-05.3 /ws/cluster/ MD5 签名、运维指令、故障转移与诊断包下载 L2 IT")
class WsClusterAndDiagnosticsCrossComponentIT extends AbstractTmIntegrationTest {

    @Autowired
    private WebSocketClusterServer webSocketClusterServer;

    @Autowired
    private ClusterComponentStopService clusterComponentStopService;

    @Autowired
    private ClusterOperationService clusterOperationService;

    @Autowired
    private ClusterStateService clusterStateService;

    @Autowired
    private TaskRestartSchedule taskRestartSchedule;

    private final List<String> cleanupUuids = new ArrayList<>();

    @AfterEach
    void cleanupClusterWs() {
        for (String uuid : cleanupUuids) {
            WebSocketClusterServer.agentMap.remove(uuid);
            mongoTemplate.getCollection(COLL_CLUSTER_OPERATION).deleteMany(new Document("uuid", uuid));
            mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).deleteMany(new Document("systemInfo.uuid", uuid));
            cleanupMessageQueueBySenderOrReceiver(mongoTemplate, uuid);
        }
        cleanupUuids.clear();
    }

    private String uniqueUuid(String tag) {
        String uuid = "cl-s8a-" + tag + "-" + System.nanoTime();
        cleanupUuids.add(uuid);
        return uuid;
    }

    @Test
    @DisplayName("TM-03-14 /ws/cluster/ MD5 验签、10min 防重放与组件健康/停机/恢复闭环")
    void shouldVerifyMd5ReplayStopAndRecoveryLoop() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-0314-" + System.nanoTime());
        String uuid = uniqueUuid("0314");
        String pid = "pid-" + uuid;
        long now = System.currentTimeMillis();

        try (MinimalClusterClient cluster = MinimalClusterClient.connect(localPort)) {
            // 1. 合法签名上线
            Map<String, Object> sysInfo = new LinkedHashMap<>();
            sysInfo.put("uuid", uuid);
            sysInfo.put("process_id", pid);
            sysInfo.put("hostname", "h-0314");
            sysInfo.put("ip", "127.0.0.1");
            sysInfo.put("time", now);
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("reportInterval", 10.0);
            data.put("systemInfo", sysInfo);
            data.put("engine", Map.of("status", "running"));
            cluster.sendSigned("statusInfo", now, Map.of("data", data));

            awaitUntil(Duration.ofSeconds(5), () -> {
                Document cs = seed.findClusterStateByUuid(uuid);
                return cs != null && "running".equals(cs.getString("status"));
            }, "合法签名 statusInfo 应写入 running ClusterState");

            // 2. 篡改与超 10min 重放拒绝
            cluster.sendRaw("{\"type\":\"statusInfo\",\"timestamp\":" + now + ",\"sign\":\"bad\"}");
            assertNotNull(cluster.awaitMessage(m -> m.contains("Check sign failed"), Duration.ofSeconds(5)));

            int idx = cluster.receivedMessages().size();
            cluster.sendSigned("statusInfo", now - 11 * 60_000L, Map.of("data", data));
            assertNotNull(cluster.awaitMessageSince(idx, m -> m.contains("Check sign failed"), Duration.ofSeconds(5)));

            // 3. 停机后再次上报更新恢复
            ComponentStoppedRequest stop = new ComponentStoppedRequest();
            stop.setUuid(uuid);
            stop.setComponent(ComponentStoppedRequest.COMPONENT_FRONTEND);
            clusterComponentStopService.componentStopped(stop, admin);
            assertEquals("stopped", seed.findClusterStateByUuid(uuid).get("management", Document.class).getString("status"));

            long afterStop = System.currentTimeMillis() + 50L;
            Map<String, Object> recoverData = new LinkedHashMap<>(data);
            recoverData.put("management", Map.of("status", "running"));
            cluster.sendSigned("statusInfo", afterStop, Map.of("data", recoverData));
            awaitUntil(Duration.ofSeconds(5), () -> {
                Document cs = seed.findClusterStateByUuid(uuid);
                return cs != null && cs.get("management", Document.class) != null
                        && "running".equals(cs.get("management", Document.class).getString("status"));
            }, "停机后新时间戳 statusInfo 应恢复 management=running");
        }
    }

    @Test
    @DisplayName("TM-03-15 引擎主动停机切备机 + 无备机停留 scheduling 待重连自动恢复")
    void shouldFailoverToBackupAndRescheduleWhenEngineReconnects() {
        seed.forceBuildProfile("DAAS");
        String extUserId = "ext-s8a-0315-" + System.nanoTime();
        UserDetail admin = seed.seedAdminUser(extUserId);
        String uuid1 = uniqueUuid("0315-a");
        String pid1 = "eng-a-" + uuid1;
        String pid2 = "eng-b-" + uuid1;
        seed.seedClusterState(uuid1, pid1, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ObjectId w1 = seed.seedOnlineWorker(pid1, admin);
        ObjectId w2 = seed.seedOnlineWorker(pid2, admin);

        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), admin);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), admin);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("fo"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("agentId", pid1))
        );

        // 1. 有备机 pid2 -> 主动停机切到 pid2
        ComponentStoppedRequest stop1 = new ComponentStoppedRequest();
        stop1.setUuid(uuid1);
        stop1.setComponent(ComponentStoppedRequest.COMPONENT_ENGINE);
        stop1.setProcessId(pid1);
        Map<String, Object> r1 = clusterComponentStopService.componentStopped(stop1, admin);
        assertEquals(1, r1.get("taskRescheduled"));
        awaitUntil(Duration.ofSeconds(5), () -> pid2.equals(seed.findTaskDoc(taskId).getString("agentId")),
                "有备机时引擎主动停机应将任务切换至备机 pid2");

        // 2. 停唯一引擎 -> 停留 scheduling，新引擎上线后触发重连派发
        String uuid2 = uniqueUuid("0315-b");
        seed.seedClusterState(uuid2, pid2, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ComponentStoppedRequest stop2 = new ComponentStoppedRequest();
        stop2.setUuid(uuid2);
        stop2.setComponent(ComponentStoppedRequest.COMPONENT_ENGINE);
        stop2.setProcessId(pid2);
        clusterComponentStopService.componentStopped(stop2, admin);
        // 确认 w1 已停、将任务设为 wait_run/scheduling 无可用节点场景并触发重连
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", w1),
                new Document("$set", new Document("stopping", false).append("ping_time", System.currentTimeMillis()))
        );
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("status", TaskDto.STATUS_SCHEDULING)
                        .append("agentId", "")
                        .append("pingTime", System.currentTimeMillis() - 30_000L))
        );
        try (MinimalEngineClient reconnected = MinimalEngineClient.connect(localPort, pid1, extUserId)) {
            awaitUntil(Duration.ofSeconds(5),
                    () -> com.tapdata.tm.ws.endpoint.WebSocketManager.getSessionByUid(pid1) != null,
                    "等待重连引擎会话注册");
            int dispatched = taskRestartSchedule.reDispatchSchedulingTasksOf(pid1);
            assertTrue(dispatched >= 1 || pid1.equals(seed.findTaskDoc(taskId).getString("agentId")),
                    "引擎重连后应重新派发 scheduling 任务, dispatched=" + dispatched + " task=" + seed.findTaskDoc(taskId));
            awaitUntil(Duration.ofSeconds(10), () -> {
                Document doc = seed.findTaskDoc(taskId);
                return doc != null && pid1.equals(doc.getString("agentId"));
            }, "引擎重连上线后应重新派发停留在 scheduling 的任务");
            assertNotNull(w2);
        }
    }

    @Test
    @DisplayName("TM-05.3-12 /ws/cluster/ 协议校验、未来时间戳单边检查与 ping_time=1 缺陷")
    void shouldValidateClusterProtocolAndExposeCheckSignAndPingTimeBugs() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05312-" + System.nanoTime());
        String pid = "pid-s8a-05312-" + System.nanoTime();
        ObjectId workerId = seed.seedOnlineWorker(pid, admin);
        long now = System.currentTimeMillis();

        try (MinimalClusterClient cluster = MinimalClusterClient.connect(localPort)) {
            // 缺 sign
            cluster.sendRaw("{\"type\":\"statusInfo\"}");
            assertNotNull(cluster.awaitMessage(m -> m.contains("Payload or sign is null"), Duration.ofSeconds(5)));

            // 缺 type
            int idx1 = cluster.receivedMessages().size();
            Map<String, Object> noType = new LinkedHashMap<>();
            noType.put("timestamp", now);
            String noTypeSign = MinimalClusterClient.signPayload(noType);
            noType.put("sign", noTypeSign);
            cluster.sendRaw(com.alibaba.fastjson.JSON.toJSONString(noType));
            assertNotNull(cluster.awaitMessageSince(idx1, m -> m.contains("Type is empty"), Duration.ofSeconds(5)));

            // 未知 type
            int idx2 = cluster.receivedMessages().size();
            cluster.sendSigned("notSupportedType", now, Map.of());
            assertNotNull(cluster.awaitMessageSince(idx2, m -> m.contains("Type is not supported"), Duration.ofSeconds(5)));

            // timestamp=null -> NPE 包装返回 Handle message failed
            int idx3 = cluster.receivedMessages().size();
            Map<String, Object> nullTs = new LinkedHashMap<>();
            nullTs.put("type", "version");
            nullTs.put("sign", "any");
            cluster.sendRaw(com.alibaba.fastjson.JSON.toJSONString(nullTs));
            assertNotNull(cluster.awaitMessageSince(idx3, m -> m.contains("Handle message failed"), Duration.ofSeconds(5)));

            // 未来时间戳 (+1h) 仍通过单边校验
            int idx4 = cluster.receivedMessages().size();
            cluster.sendSigned("futureUnknownType", now + 3_600_000L, Map.of());
            String futureResp = cluster.awaitMessageSince(idx4, m -> m.contains("Type is not supported") || m.contains("Check sign failed"), Duration.ofSeconds(5));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#26/TBD-8A-13",
                    "WebSocketClusterServer#checkSign(L294) 仅校验 time + 10min < now 单边条件，未来时间戳仍通过验签（且 timestamp=null 抛 NPE）",
                    "Type is not supported",
                    () -> assertTrue(futureResp.contains("Check sign failed"), "未来时间戳应被拒绝验签: " + futureResp)
            );

            // updateWorkerPingTime 将 ping_time 硬编码为 1（L383）
            cluster.sendSigned("updateWorkerPingTime", now, Map.of("process_id", pid));
            awaitUntil(Duration.ofSeconds(5), () -> com.tapdata.tm.ws.Stage8ATm05Support.asLong(seed.findWorkerDoc(workerId), "ping_time") == 1L,
                    "updateWorkerPingTime 执行后应观察到 DB ping_time 被改为 1");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#26/TBD-8A-14",
                    "WebSocketClusterServer#updateWorkerPingTime(L383) 将 ping_time 硬编码为 1 而非当前时间戳",
                    "but was: <false>",
                    () -> assertTrue(com.tapdata.tm.ws.Stage8ATm05Support.asLong(seed.findWorkerDoc(workerId), "ping_time") > 1L, "ping_time 不应被硬编码为 1")
            );
        }
    }

    @Test
    @DisplayName("TM-05.3-13 /ws/cluster/ 运维交互：changeStatus/updateMsg/downloadUrl/checkTapdataAgentVersion")
    void shouldHandleClusterOpsChangeStatusUpdateMsgAndVersion() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05313-" + System.nanoTime());
        String uuid = uniqueUuid("05313");
        String pid = "pid-" + uuid;
        ObjectId csId = seed.seedClusterState(uuid, pid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ObjectId opId = seedClusterOperation(seed, mongoTemplate, uuid, pid, "changeStatus", "engine", "stop",
                AgentStatusEnum.UPDATING.getValue(), System.currentTimeMillis() + 60_000L);
        mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).updateOne(
                new Document("_id", csId),
                new Document("$set", new Document("engineOperation", new Document("_id", opId).append("status", 1)))
        );
        ObjectId workerId = seed.seedOnlineWorker(pid, admin);
        long now = System.currentTimeMillis();

        try (MinimalClusterClient cluster = MinimalClusterClient.connect(localPort)) {
            cluster.sendSigned("checkTapdataAgentVersion", now, Map.of("data", Map.of("version", "3.0.0")));
            assertNotNull(cluster.awaitMessage(m -> m.contains("checkTapdataAgentVersion"), Duration.ofSeconds(5)));

            cluster.sendSigned("downloadUrl", now, Map.of());
            assertNotNull(cluster.awaitMessage(m -> m.contains("downloadUrl"), Duration.ofSeconds(5)));

            cluster.sendSigned("changeStatus", now, Map.of("data", Map.of(
                    "_id", opId.toHexString(), "server", "engine", "status", "true", "msg", "ok"
            )));
            awaitUntil(Duration.ofSeconds(5), () -> {
                Document op = mongoTemplate.getCollection(COLL_CLUSTER_OPERATION).find(new Document("_id", opId)).first();
                return op != null && Integer.valueOf(2).equals(op.getInteger("status"));
            }, "changeStatus status=true 应将 ClusterOperation 翻为 2");
            assertEquals(2, seed.findClusterStateDoc(csId).get("engineOperation", Document.class).getInteger("status"));

            cluster.sendSigned("updateMsg", now, Map.of("data", Map.of(
                    "id", opId.toHexString(), "process_id", pid, "progres", "80", "status", "downloading", "msg", "dl"
            )));
            awaitUntil(Duration.ofSeconds(5), () -> "80".equals(seed.findWorkerDoc(workerId).getString("progres")),
                    "updateMsg 应联动更新 Worker 升级进度");
            assertEquals("downloading", seed.findWorkerDoc(workerId).getString("updateStatus"));
        }
    }

    @Test
    @DisplayName("TM-05.3-14 集群命令在线推送/离线落队列与旧会话关闭引用比较保护")
    void shouldPushOnlineQueueOfflineAndProtectNewSessionOnOldClose() throws IOException {
        String uuid = uniqueUuid("05314");
        String pid = "pid-" + uuid;

        // 1. 离线降级写 MessageQueue(type=pipeCluster)
        webSocketClusterServer.sendDistributeClusterMessage(uuid, "{\"cmd\":\"ping\"}");
        List<Document> offlineDocs = seed.findMessageQueueDocs(uuid);
        assertEquals(1, offlineDocs.size());
        assertEquals("pipeCluster", offlineDocs.get(0).getString("type"));

        // 2. 在线 sendOperation 下发并置 UPDATING
        WebSocketSession oldSession = mock(WebSocketSession.class);
        when(oldSession.getId()).thenReturn("old-sid-" + uuid);
        when(oldSession.isOpen()).thenReturn(true);
        WebSocketSession newSession = mock(WebSocketSession.class);
        when(newSession.getId()).thenReturn("new-sid-" + uuid);
        when(newSession.isOpen()).thenReturn(true);

        webSocketClusterServer.afterConnectionEstablished(oldSession);
        // 用反射构造或通过真实 WS 注册新旧会话验证 == 保护
        ObjectId opId = seedClusterOperation(seed, mongoTemplate, uuid, pid, "update", "engine", "upgrade",
                AgentStatusEnum.NEED_UPDATE.getValue(), System.currentTimeMillis() + 60_000L);
        try (MinimalClusterClient cluster = MinimalClusterClient.connect(localPort)) {
            long now = System.currentTimeMillis();
            cluster.sendSigned("statusInfo", now, Map.of("data", Map.of(
                    "reportInterval", 10.0,
                    "systemInfo", new LinkedHashMap<>(Map.of("uuid", uuid, "process_id", pid))
            )));
            awaitUntil(Duration.ofSeconds(5), () -> WebSocketClusterServer.agentMap.containsKey(uuid),
                    "新会话 statusInfo 应登记 agentMap");

            // 关闭旧会话，不得移除已替换的新会话
            webSocketClusterServer.afterConnectionClosed(oldSession, CloseStatus.NORMAL);
            assertTrue(WebSocketClusterServer.agentMap.containsKey(uuid), "关闭旧会话不得误删重连后的新会话");

            clusterOperationService.sendOperation();
            Document sentOp = mongoTemplate.getCollection(COLL_CLUSTER_OPERATION).find(new Document("_id", opId)).first();
            assertEquals(AgentStatusEnum.UPDATING.getValue(), sentOp.getInteger("status"));
            assertTrue(sentOp.getLong("ttl") > now);
            assertNotNull(cluster.awaitMessage(m -> m.contains("\"type\":\"update\""), Duration.ofSeconds(5)));
        }
    }

    @Test
    @DisplayName("TM-05.3-15 POST /api/Task/analyze/{id} 诊断包 .tar 下载与引擎离线容错")
    void shouldDownloadAnalyzeTarBundleWithEngineOfflineFallback() throws Exception {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05315-" + System.nanoTime());
        String token = seed.seedAccessToken(admin);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), admin);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), admin);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("an"), TaskDto.STATUS_WAIT_RUN, src, "t1", tgt, "t2", admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("agentId", "offline-agent-" + System.nanoTime()))
        );

        HttpRequest req = HttpRequest.newBuilder(URI.create(baseHttpUrl() + "/api/Task/analyze/" + taskId.toHexString()))
                .timeout(Duration.ofSeconds(45))
                .header("Authorization", "Bearer " + token)
                .header("Accept-Language", "en-US")
                .header("User-Agent", DEFAULT_BROWSER_USER_AGENT)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<byte[]> resp = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(req, HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(200, resp.statusCode());
        assertTrue(resp.headers().firstValue("Content-Type").orElse("").contains("octet-stream"));

        Map<String, String> entries = new HashMap<>();
        try (TarArchiveInputStream tais = new TarArchiveInputStream(new ByteArrayInputStream(resp.body()))) {
            TarArchiveEntry entry;
            while ((entry = tais.getNextTarEntry()) != null) {
                entries.put(entry.getName(), new String(tais.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        assertTrue(entries.containsKey("task.json.gz"), entries.keySet().toString());
        assertTrue(entries.containsKey("task_records.txt"), entries.keySet().toString());
        assertTrue(entries.containsKey("log.txt"), entries.keySet().toString());
        assertTrue(entries.containsKey("metric.txt"), entries.keySet().toString());
        assertTrue(entries.containsKey("tm_jstack.txt"), entries.keySet().toString());
        assertTrue(entries.containsKey("tm_memory.txt"), entries.keySet().toString());
        assertTrue(entries.containsKey("engine_jstack.txt"), entries.keySet().toString());
        assertNotNull(clusterStateService);
    }
}
