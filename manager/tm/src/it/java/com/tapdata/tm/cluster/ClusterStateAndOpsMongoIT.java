package com.tapdata.tm.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.dto.ClusterStateMonitorRequest;
import com.tapdata.tm.cluster.dto.ComponentStoppedRequest;
import com.tapdata.tm.cluster.dto.UpdataStatusRequest;
import com.tapdata.tm.cluster.dto.UpdateAgentVersionParam;
import com.tapdata.tm.cluster.service.ClusterComponentStopService;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.clusterOperation.constant.AgentStatusEnum;
import com.tapdata.tm.clusterOperation.service.ClusterOperationService;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.schedule.AgentUpdateSchedule;
import com.tapdata.tm.ws.Stage8ATm05Support;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_CLUSTER_OPERATION;
import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_MESSAGE;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.encodeQueryParam;
import static com.tapdata.tm.ws.Stage8ATm05Support.findAllByFilter;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedClusterOperation;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l1")
@DisplayName("TM-05.3 ClusterState 生命周期、权限隔离、原子停机与超时收口 L1 IT")
class ClusterStateAndOpsMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private com.tapdata.tm.cluster.controller.ClusterStateController clusterStateController;

    @Autowired
    private ClusterStateService clusterStateService;

    @Autowired
    private ClusterComponentStopService clusterComponentStopService;

    @Autowired
    private ClusterOperationService clusterOperationService;

    @Autowired
    private AgentUpdateSchedule agentUpdateSchedule;

    private final List<String> cleanupUuids = new ArrayList<>();
    private final List<String> cleanupProcessIds = new ArrayList<>();

    @AfterEach
    void cleanupClusterSideEffects() {
        for (String uuid : cleanupUuids) {
            mongoTemplate.getCollection(COLL_CLUSTER_OPERATION).deleteMany(new Document("uuid", uuid));
            mongoTemplate.getCollection(COLL_MESSAGE).deleteMany(new Document("sourceId", uuid));
            mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).deleteMany(new Document("systemInfo.uuid", uuid));
        }
        cleanupUuids.clear();
        for (String pid : cleanupProcessIds) {
            mongoTemplate.getCollection(COLL_CLUSTER_OPERATION).deleteMany(new Document("process_id", pid));
        }
        cleanupProcessIds.clear();
    }

    private String uniqueUuid(String tag) {
        String uuid = "uuid-s8a-" + tag + "-" + System.nanoTime();
        cleanupUuids.add(uuid);
        return uuid;
    }

    private String uniquePid(String tag) {
        String pid = "pid-s8a-" + tag + "-" + System.nanoTime();
        cleanupProcessIds.add(pid);
        return pid;
    }

    @Test
    @DisplayName("TM-03-03 ClusterState 注册、TTL 过期离线判定与活 Worker 防误杀")
    void shouldStopExpiredClusterWithoutLiveWorkerAndProtectLiveWorker() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-0303-" + System.nanoTime());
        String deadUuid = uniqueUuid("0303-dead");
        String deadPid = uniquePid("0303-dead");
        ObjectId deadId = seed.seedClusterState(deadUuid, deadPid, "running",
                new Date(System.currentTimeMillis() - 60_000L), "running", "running", "running");
        seed.seedOfflineWorker(deadPid, admin, System.currentTimeMillis() - 120_000L);

        String aliveUuid = uniqueUuid("0303-alive");
        String alivePid = uniquePid("0303-alive");
        ObjectId aliveId = seed.seedClusterState(aliveUuid, alivePid, "running",
                new Date(System.currentTimeMillis() - 60_000L), "running", "running", "running");
        seed.seedOnlineWorker(alivePid, admin);

        clusterStateService.stopCluster();

        assertEquals("stopped", seed.findClusterStateDoc(deadId).getString("status"));
        assertEquals("running", seed.findClusterStateDoc(aliveId).getString("status"));
    }

    @Test
    @DisplayName("TM-03-04 ClusterState 滞后 statusInfo 早于 componentStoppedAt 丢弃防回滚")
    void shouldDropStaleStatusInfoOlderThanComponentStoppedAt() {
        String uuid = uniqueUuid("0304");
        String pid = uniquePid("0304");
        ObjectId csId = seed.seedClusterState(uuid, pid, "stopped",
                new Date(System.currentTimeMillis() - 5_000L), "stopped", "stopped", "stopped");
        long stoppedAt = System.currentTimeMillis() + 5_000L;
        mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).updateOne(
                new Document("_id", csId),
                new Document("$set", new Document("componentStoppedAt", new Date(stoppedAt)))
        );

        // 发送携带较早 receivedAt 的 statusInfo
        clusterStateService.statusInfo(Map.of("data", Map.of(
                "reportInterval", 10.0,
                "systemInfo", new java.util.LinkedHashMap<>(Map.of("uuid", uuid, "process_id", pid, "work_dir", "/tmp/w")),
                "engine", Map.of("status", "running")
        )));

        // 等待异步单线程 executor 处理完毕后验证未被回滚
        awaitUntil(Duration.ofSeconds(3), () -> {
            Document doc = seed.findClusterStateDoc(csId);
            return doc != null && "stopped".equals(doc.getString("status"));
        }, "滞后 statusInfo 不应将 stopped 状态回滚为 running");
        // 再推一条无干扰哨兵确认队列已排空
        String sentinelUuid = uniqueUuid("0304-sentinel");
        clusterStateService.statusInfo(Map.of("data", Map.of(
                "reportInterval", 10.0,
                "systemInfo", new java.util.LinkedHashMap<>(Map.of("uuid", sentinelUuid, "process_id", uniquePid("s"), "work_dir", "/tmp/s"))
        )));
        awaitUntil(Duration.ofSeconds(5), () -> seed.findClusterStateByUuid(sentinelUuid) != null, "哨兵 statusInfo 应落库表明 executor 队列已排空");
        assertEquals("stopped", seed.findClusterStateDoc(csId).getString("status"));
        assertEquals("stopped", seed.findClusterStateDoc(csId).get("engine", Document.class).getString("status"));
    }

    @Test
    @DisplayName("TM-03-05 componentStopped 三组件独立隔离与三全停原子翻态")
    void shouldIsolateThreeComponentsAndAtomicallyStopClusterWhenAllDown() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-0305-" + System.nanoTime());
        String uuid = uniqueUuid("0305");
        String pid = uniquePid("0305");
        ObjectId csId = seed.seedClusterState(uuid, pid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ObjectId engWorker = seed.seedOnlineWorker(pid, admin);
        ObjectId apiWorker = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", apiWorker),
                new Document("$set", new Document("worker_type", "api-server"))
        );

        ComponentStoppedRequest stopFrontend = new ComponentStoppedRequest();
        stopFrontend.setUuid(uuid);
        stopFrontend.setComponent(ComponentStoppedRequest.COMPONENT_FRONTEND);
        clusterComponentStopService.componentStopped(stopFrontend, admin);
        Document afterFe = seed.findClusterStateDoc(csId);
        assertEquals("stopped", afterFe.get("management", Document.class).getString("status"));
        assertEquals("running", afterFe.getString("status"));

        ComponentStoppedRequest stopApi = new ComponentStoppedRequest();
        stopApi.setUuid(uuid);
        stopApi.setComponent(ComponentStoppedRequest.COMPONENT_APISERVER);
        stopApi.setProcessId(pid);
        clusterComponentStopService.componentStopped(stopApi, admin);
        Document afterApi = seed.findClusterStateDoc(csId);
        assertEquals("stopped", afterApi.get("apiServer", Document.class).getString("status"));
        assertEquals("running", afterApi.getString("status"));
        assertEquals(true, seed.findWorkerDoc(apiWorker).getBoolean("stopping"));
        assertNotEquals(true, seed.findWorkerDoc(engWorker).getBoolean("stopping"));

        ComponentStoppedRequest stopEng = new ComponentStoppedRequest();
        stopEng.setUuid(uuid);
        stopEng.setComponent(ComponentStoppedRequest.COMPONENT_ENGINE);
        stopEng.setProcessId(pid);
        clusterComponentStopService.componentStopped(stopEng, admin);
        Document afterAll = seed.findClusterStateDoc(csId);
        assertEquals("stopped", afterAll.getString("status"));
        assertTrue(afterAll.getDate("ttl").before(new Date()), "三组件全停应原子过期 ttl");
        assertEquals(true, seed.findWorkerDoc(engWorker).getBoolean("stopping"));
        assertNotNull(afterAll.getDate("componentStoppedAt"));
    }

    @Test
    @DisplayName("TM-03-06 删除集群节点级联软删 Worker 解绑 License 与孤立 Worker 不出现")
    void shouldCascadeSoftDeleteWorkerAndHideOrphanWorkersFromAccessNodes() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-0306-" + System.nanoTime());
        String uuid = uniqueUuid("0306");
        String pid = uniquePid("0306");
        ObjectId csId = seed.seedClusterState(uuid, pid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ObjectId workerId = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerId),
                new Document("$set", new Document("licenseBind", true))
        );

        String orphanPid = uniquePid("0306-orphan");
        seed.seedOnlineWorker(orphanPid, admin);

        // 删除前：关联集群的节点出现，无主孤立节点不出现
        String beforeJson = toJson(clusterStateService.findAccessNodeInfo(admin));
        assertTrue(beforeJson.contains(pid), beforeJson);
        assertFalse(beforeJson.contains(orphanPid), beforeJson);

        assertTrue(clusterStateService.deleteCluster(csId, admin));
        assertNull(seed.findClusterStateDoc(csId));
        Document deletedWorker = seed.findWorkerDoc(workerId);
        assertEquals(true, deletedWorker.getBoolean("isDeleted"));
        assertEquals(0L, deletedWorker.getLong("ping_time"));
        assertEquals(false, deletedWorker.getBoolean("licenseBind"));
        assertFalse(toJson(clusterStateService.findAccessNodeInfo(admin)).contains(pid));
    }

    @Test
    @DisplayName("TM-05.3-01 ClusterStateController 读写权限矩阵与 findAccessNodeInfo 未鉴权边界")
    void shouldEnforceClusterRbacMatrixAndExposeUnauthFindAccessNodeInfo() {
        seed.forceBuildProfile("DAAS");
        UserDetail noPerm = seed.seedRegularUser("ext-s8a-05301-none-" + System.nanoTime());
        UserDetail viewer = seed.seedRegularUser("ext-s8a-05301-view-" + System.nanoTime());
        UserDetail operator = seed.seedRegularUser("ext-s8a-05301-op-" + System.nanoTime());
        seed.seedUserPermissions(viewer, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT);
        seed.seedUserPermissions(operator, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION);

        String noneTok = seed.seedAccessToken(noPerm);
        String viewTok = seed.seedAccessToken(viewer);
        String opTok = seed.seedAccessToken(operator);

        Stage8ATm05Support.withPermissionService(clusterStateController, Stage8ATm05Support.roleAwarePermissionService(mongoTemplate), () -> {
            // 无权限用户读/写均被拒绝
            JsonNode noneRead = parseJson(httpGet("/api/clusterStates", browserHeaders(noneTok)).body());
            assertEquals("NotAuthorized", noneRead.path("code").asText());
            JsonNode noneWrite = parseJson(httpPostJson("/api/clusterStates/componentStopped",
                    toJson(Map.of("uuid", "x", "component", "frontend")), browserHeaders(noneTok)).body());
            assertEquals("NotAuthorized", noneWrite.path("code").asText());

            // 仅查看权限：读放行、写拒绝
            JsonNode viewRead = parseJson(httpGet("/api/clusterStates", browserHeaders(viewTok)).body());
            assertEquals("ok", viewRead.path("code").asText());
            JsonNode viewWrite = parseJson(httpPostJson("/api/clusterStates/updataAgent",
                    toJson(Map.of("processId", "p", "op", "restart")), browserHeaders(viewTok)).body());
            assertEquals("NotAuthorized", viewWrite.path("code").asText());

            // 运维权限：写放行（进入业务校验）
            HttpResponse<String> opWrite = httpPostJson("/api/clusterStates/updataAgent",
                    toJson(Map.of("processId", "", "op", "restart")), browserHeaders(opTok));
            assertTrue(opWrite.body().contains("Cluster.ProcessId.Null"), opWrite.body());

            // findAccessNodeInfo 未调用 requireClusterView()
            HttpResponse<String> bypassResp = httpGet("/api/clusterStates/findAccessNodeInfo", browserHeaders(noneTok));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#26/TM-DEF-118",
                    "ClusterStateController#findAccessNodeInfo(L395-L398) 未调用 requireClusterView()，导致无集群查看权限用户仍可访问节点列表",
                    "but was: <ok>",
                    () -> assertEquals("NotAuthorized", parseJson(bypassResp.body()).path("code").asText(),
                            "无集群权限用户访问 findAccessNodeInfo 应返回 NotAuthorized: " + bypassResp.body())
            );
        });
    }

    @Test
    @DisplayName("TM-05.3-02 ClusterComponentStopService#validate 非法参数拦截与 frontend 免 processId")
    void shouldValidateComponentStopRequestsAndAllowFrontendWithoutProcessId() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05302-" + System.nanoTime());
        assertThrows(IllegalArgumentException.class, () -> clusterComponentStopService.componentStopped(null, admin));

        ComponentStoppedRequest noUuid = new ComponentStoppedRequest();
        noUuid.setComponent("frontend");
        assertThrows(IllegalArgumentException.class, () -> clusterComponentStopService.componentStopped(noUuid, admin));

        ComponentStoppedRequest noComp = new ComponentStoppedRequest();
        noComp.setUuid("u1");
        assertThrows(IllegalArgumentException.class, () -> clusterComponentStopService.componentStopped(noComp, admin));

        ComponentStoppedRequest unknownComp = new ComponentStoppedRequest();
        unknownComp.setUuid("u1");
        unknownComp.setComponent("mystery");
        assertThrows(IllegalArgumentException.class, () -> clusterComponentStopService.componentStopped(unknownComp, admin));

        ComponentStoppedRequest engNoPid = new ComponentStoppedRequest();
        engNoPid.setUuid("u1");
        engNoPid.setComponent("engine");
        assertThrows(IllegalArgumentException.class, () -> clusterComponentStopService.componentStopped(engNoPid, admin));

        ComponentStoppedRequest missingUuid = new ComponentStoppedRequest();
        missingUuid.setUuid("non-exist-uuid-" + System.nanoTime());
        missingUuid.setComponent("frontend");
        Map<String, Object> res = clusterComponentStopService.componentStopped(missingUuid, admin);
        assertEquals(false, res.get("clusterStateUpdated"));
    }

    @Test
    @DisplayName("TM-05.3-03 componentStopped 之 apiserver stopping=true 短路保护")
    void shouldShortCircuitApiServerStatusWhenStoppingTrue() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05303-" + System.nanoTime());
        String uuid = uniqueUuid("05303");
        String pid = uniquePid("05303");
        String apiId = "api-" + pid;
        ObjectId csId = seed.seedClusterState(uuid, pid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).updateOne(
                new Document("_id", csId),
                new Document("$set", new Document("apiServer.serverId", apiId))
        );
        ObjectId apiWorkerId = seed.seedOnlineWorker(apiId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", apiWorkerId),
                new Document("$set", new Document("worker_type", "api-server")
                        .append("worker_status", new Document("status", "running").append("activeTime", System.currentTimeMillis())))
        );

        ComponentStoppedRequest req = new ComponentStoppedRequest();
        req.setUuid(uuid);
        req.setComponent(ComponentStoppedRequest.COMPONENT_APISERVER);
        req.setProcessId(apiId);
        Map<String, Object> stopRes = clusterComponentStopService.componentStopped(req, admin);
        assertEquals(true, stopRes.get("workerUpdated"));
        assertEquals(0, stopRes.get("taskRescheduled"));

        // 即便刷新新鲜 activeTime，因 stopping=true 读路径仍强制短路返回 stopped
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", apiWorkerId),
                new Document("$set", new Document("worker_status.activeTime", System.currentTimeMillis()))
        );
        String filter = toJson(Map.of("where", Map.of("systemInfo.uuid", uuid)));
        JsonNode page = parseJson(httpGet("/api/clusterStates?filter=" + encodeQueryParam(filter),
                browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals("stopped", page.path("data").path("items").get(0).path("apiServer").path("serviceStatus").asText());
        assertEquals("stopped", page.path("data").path("items").get(0).path("apiServer").path("status").asText());
    }

    @Test
    @DisplayName("TM-05.3-04 ClusterStateService#getAll 双信号提升、activeTime 三态与空 apiServer NPE 缺陷")
    void shouldPromoteAliveClusterAndExposeMissingApiServerNpe() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05304-" + System.nanoTime());
        String uuid = uniqueUuid("05304");
        String pid = uniquePid("05304");
        String apiId = "api-" + pid;
        ObjectId csId = seed.seedClusterState(uuid, pid, "stopped",
                new Date(System.currentTimeMillis() - 60_000L), "running", "stopped", "running");
        mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).updateOne(
                new Document("_id", csId),
                new Document("$set", new Document("apiServer.serverId", apiId))
        );
        seed.seedOnlineWorker(pid, admin);
        ObjectId apiWorker = seed.seedOnlineWorker(apiId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", apiWorker),
                new Document("$set", new Document("worker_type", "api-server")
                        .append("worker_status", new Document("status", "running").append("activeTime", new Date())))
        );

        String token = seed.seedAccessToken(admin);
        String filter = toJson(Map.of("where", Map.of("systemInfo.uuid", uuid)));
        JsonNode item = parseJson(httpGet("/api/clusterStates?filter=" + encodeQueryParam(filter),
                browserHeaders(token)).body()).path("data").path("items").get(0);
        assertEquals("running", item.path("status").asText(), "workerAlive=true 应将返回态提升为 running");
        assertEquals("running", item.path("apiServer").path("serviceStatus").asText(), "Date 类型 activeTime 应正确解析为 running");

        // 缺少 apiServer 对象 -> ClusterStateService#getAll L562 NPE 缺陷
        String badUuid = uniqueUuid("05304-noapi");
        ObjectId badId = seed.seedClusterState(badUuid, uniquePid("05304-noapi"), "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).updateOne(
                new Document("_id", badId),
                new Document("$unset", new Document("apiServer", ""))
        );
        // 删掉多余 badFilter 变量
        com.tapdata.tm.base.dto.Filter f = new com.tapdata.tm.base.dto.Filter();
        f.setWhere(com.tapdata.tm.base.dto.Where.where("systemInfo.uuid", badUuid));
        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#26/TM-DEF-119",
                "ClusterStateService#getAll(L562) 直接调用 items.stream().map(ClusterStateDto::getApiServer).map(Component::getServerId)，缺 apiServer 时抛 NullPointerException",
                NullPointerException.class,
                ex -> true,
                () -> clusterStateService.getAll(f)
        );
    }

    @Test
    @DisplayName("TM-05.3-05 ClusterStateService#deleteCluster 无 process_id/解绑失败阻断与全同 process_id 级联软删")
    void shouldRejectDeleteClusterWhenProcessIdIsNull() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05305-" + System.nanoTime());
        String uuid = uniqueUuid("05305");
        ObjectId csId = seed.seedClusterState(uuid, null, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        assertFalse(clusterStateService.deleteCluster(csId, admin));
        assertNotNull(seed.findClusterStateDoc(csId));

        // 同一 process_id 多条 Worker（connector + 残留 connector + transformer）且绑定 License：unbindByProcessId=false 阻断删除
        String blockUuid = uniqueUuid("05305-blk");
        String blockPid = uniquePid("05305-blk");
        ObjectId blockCsId = seed.seedClusterState(blockUuid, blockPid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ObjectId c1 = seed.seedOnlineWorker(blockPid, admin);
        ObjectId c2 = seed.seedOnlineWorker(blockPid, admin);
        ObjectId t1 = seed.seedOnlineWorker(blockPid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", c1), new Document("$set", new Document("licenseBind", true)));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", t1), new Document("$set", new Document("worker_type", "transformer")));

        com.tapdata.tm.worker.service.WorkerService origWorkerSvc =
                (com.tapdata.tm.worker.service.WorkerService) org.springframework.test.util.ReflectionTestUtils.getField(clusterStateService, "workerService");
        com.tapdata.tm.worker.service.WorkerService delegateWorkerSvc = org.mockito.Mockito.mock(
                com.tapdata.tm.worker.service.WorkerService.class,
                org.mockito.AdditionalAnswers.delegatesTo(origWorkerSvc));
        org.mockito.Mockito.doReturn(false).when(delegateWorkerSvc).unbindByProcessId(blockPid);
        org.springframework.test.util.ReflectionTestUtils.setField(clusterStateService, "workerService", delegateWorkerSvc);
        try {
            assertFalse(clusterStateService.deleteCluster(blockCsId, admin));
            assertNotNull(seed.findClusterStateDoc(blockCsId));
            assertNotEquals(true, seed.findWorkerDoc(c1).getBoolean("isDeleted"));
            assertNotEquals(true, seed.findWorkerDoc(c2).getBoolean("isDeleted"));
            assertNotEquals(true, seed.findWorkerDoc(t1).getBoolean("isDeleted"));
        } finally {
            org.springframework.test.util.ReflectionTestUtils.setField(clusterStateService, "workerService", origWorkerSvc);
        }

        // 正常解绑后，该 process_id 下全部 3 条 Worker 均被置 isDeleted=true, ping_time=0L 且 ClusterState 被删
        assertTrue(clusterStateService.deleteCluster(blockCsId, admin));
        assertNull(seed.findClusterStateDoc(blockCsId));
        for (ObjectId wid : List.of(c1, c2, t1)) {
            Document w = seed.findWorkerDoc(wid);
            assertEquals(true, w.getBoolean("isDeleted"), "Worker 应被级联软删: " + wid);
            assertEquals(0L, Stage8ATm05Support.asLong(w, "ping_time"));
        }
    }

    @Test
    @DisplayName("TM-05.3-06 findAccessNodeInfo 同 process_id 5 级去重优选")
    void shouldSelectPreferredWorkerByFiveLevelRule() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05306-" + System.nanoTime());
        String uuid = uniqueUuid("05306");
        String pid = uniquePid("05306");
        seed.seedClusterState(uuid, pid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");

        long now = System.currentTimeMillis();
        ObjectId deleted = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", deleted),
                new Document("$set", new Document("isDeleted", true).append("hostname", "deleted-host"))
        );
        ObjectId stale = seed.seedOfflineWorker(pid, admin, now - 120_000L);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", stale),
                new Document("$set", new Document("hostname", "stale-host"))
        );
        ObjectId preferred = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", preferred),
                new Document("$set", new Document("hostname", "preferred-host").append("ping_time", now))
        );

        var nodes = clusterStateService.findAccessNodeInfo(admin);
        var matched = nodes.stream().filter(n -> pid.equals(n.getProcessId())).toList();
        assertEquals(1, matched.size());
        assertEquals("preferred-host", matched.get(0).getHostName());
        assertEquals("running", matched.get(0).getStatus());
    }

    @Test
    @DisplayName("TM-05.3-07 updateAgent 参数校验、指令落库与未命中集群误查 query 缺陷")
    void shouldValidateUpdateAgentAndExposeMissClusterQueryBug() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05307-" + System.nanoTime());
        UpdateAgentVersionParam emptyPid = new UpdateAgentVersionParam();
        emptyPid.setOp("upgrade");
        assertThrows(com.tapdata.tm.base.exception.BizException.class,
                () -> clusterStateService.updateAgent(emptyPid, admin));

        UpdateAgentVersionParam noUrl = new UpdateAgentVersionParam();
        noUrl.setProcessId(uniquePid("05307-nourl"));
        noUrl.setOp("upgrade");
        assertThrows(com.tapdata.tm.base.exception.BizException.class,
                () -> clusterStateService.updateAgent(noUrl, admin));

        // 命中集群 -> 写 ClusterOperation(status=0) + 更新 Worker preparing + engine.status=starting
        String uuid = uniqueUuid("05307");
        String pid = uniquePid("05307");
        ObjectId csId = seed.seedClusterState(uuid, pid, "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");
        ObjectId workerId = seed.seedOnlineWorker(pid, admin);
        UpdateAgentVersionParam okParam = new UpdateAgentVersionParam();
        okParam.setProcessId(pid);
        okParam.setOp("upgrade");
        okParam.setVersion("3.9.9");
        okParam.setDownloadUrl("http://127.0.0.1/agent.tar");
        clusterStateService.updateAgent(okParam, admin);
        assertEquals(ClusterStateDto.ENGINE_STARTING, seed.findClusterStateDoc(csId).get("engine", Document.class).getString("status"));
        assertEquals("preparing", seed.findWorkerDoc(workerId).getString("updateStatus"));
        assertFalse(findAllByFilter(mongoTemplate, COLL_CLUSTER_OPERATION, new Document("process_id", pid)).isEmpty());

        // 未命中集群 -> L138 误传 query(systemInfo.process_id) 而非 workQuery(process_id)
        String orphanPid = uniquePid("05307-miss");
        ObjectId orphanWorker = seed.seedOnlineWorker(orphanPid, admin);
        UpdateAgentVersionParam missParam = new UpdateAgentVersionParam();
        missParam.setProcessId(orphanPid);
        missParam.setOp("upgrade");
        missParam.setVersion("3.9.9");
        missParam.setDownloadUrl("http://127.0.0.1/agent.tar");
        clusterStateService.updateAgent(missParam, admin);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#26/TM-DEF-128",
                "ClusterStateService#updateAgent(L138) 未命中集群时误传 query(systemInfo.process_id) 而非 workQuery(process_id)，导致 Workers 记录未置 fail",
                "but was: <null>",
                () -> assertEquals("fail", seed.findWorkerDoc(orphanWorker).getString("updateStatus"),
                        "未命中集群时应将 Worker updateStatus 更新为 fail")
        );
    }

    @Test
    @DisplayName("TM-05.3-08 ClusterStateService 自定义监控项 add/edit/remove CRUD")
    void shouldCrudCustomMonitorItemsAndReturnZeroForMissingUuid() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05308-" + System.nanoTime());
        String uuid = uniqueUuid("05308");
        ObjectId csId = seed.seedClusterState(uuid, uniquePid("05308"), "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");

        ClusterStateMonitorRequest addReq = new ClusterStateMonitorRequest();
        addReq.setUuid(uuid);
        addReq.setName("m1");
        addReq.setCommand("echo");
        addReq.setArguments("ok");
        assertEquals(1, clusterStateService.addMonitor(addReq, admin));

        Document afterAdd = seed.findClusterStateDoc(csId);
        List<Document> monitors = afterAdd.getList("customMonitor", Document.class);
        assertEquals(1, monitors.size());
        ObjectId rawMonId = monitors.get(0).getObjectId("_id");
        if (rawMonId == null) {
            rawMonId = monitors.get(0).getObjectId("id");
        }
        String monitorId = rawMonId.toHexString();
        assertFalse(findAllByFilter(mongoTemplate, COLL_MESSAGE, new Document("sourceId", uuid).append("level", "info")).isEmpty());

        ClusterStateMonitorRequest editReq = new ClusterStateMonitorRequest();
        editReq.setId(monitorId);
        editReq.setUuid(uuid);
        editReq.setName("m1-edited");
        editReq.setCommand("echo2");
        editReq.setArguments("ok2");
        assertEquals(1, clusterStateService.editMonitor(editReq));
        assertEquals("m1-edited", seed.findClusterStateDoc(csId).getList("customMonitor", Document.class).get(0).getString("name"));

        ClusterStateMonitorRequest remReq = new ClusterStateMonitorRequest();
        remReq.setId(monitorId);
        remReq.setUuid(uuid);
        assertEquals(1, clusterStateService.removeMonitor(remReq, admin));
        assertTrue(seed.findClusterStateDoc(csId).getList("customMonitor", Document.class).isEmpty());
        assertFalse(findAllByFilter(mongoTemplate, COLL_MESSAGE, new Document("sourceId", uuid).append("level", "warn")).isEmpty());

        remReq.setUuid("missing-uuid-" + System.nanoTime());
        assertEquals(0, clusterStateService.removeMonitor(remReq, admin));
    }

    @Test
    @DisplayName("TM-05.3-09 updateStatus 查键偏差与 logsFinished Positional $ Mongo 报错缺陷")
    void shouldExposeUpdateStatusKeyMismatchAndLogsFinishedPositionalBug() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05309-" + System.nanoTime());
        String uuid = uniqueUuid("05309");
        ObjectId csId = seed.seedClusterState(uuid, uniquePid("05309"), "running",
                new Date(System.currentTimeMillis() + 60_000L), "running", "running", "running");

        UpdataStatusRequest req = new UpdataStatusRequest();
        req.setUuid(uuid);
        req.setServer("backend");
        req.setOperation("stop");
        long modified = clusterStateService.updateStatus(req, admin);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#26/TM-DEF-129",
                "ClusterStateService#updateStatus(L182) 更新条件误用顶层 uuid 而非 systemInfo.uuid，仅含 systemInfo.uuid 的 ClusterState 无法更新 engine.status=stopping",
                "but was: <0>",
                () -> assertEquals(1L, modified, "updateStatus 应命中 systemInfo.uuid 并更新 1 条 ClusterState")
        );
        assertNotNull(seed.findClusterStateDoc(csId));

        // logsFinished L422 set("getLogs.$.state", 2) 缺数组匹配条件（需含顶层 uuid 才会进入 positional 更新报错）
        mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE).updateOne(
                new Document("_id", csId),
                new Document("$set", new Document("uuid", uuid).append("getLogs", List.of(new Document("state", 1))))
        );
        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#26/TM-DEF-130",
                "ClusterStateService#logsFinished(L422) 执行 getLogs.$.state positional update 但 Query 缺数组匹配条件触发 Mongo 报错",
                RuntimeException.class,
                ex -> String.valueOf(ex.getMessage()).toLowerCase().contains("positional"),
                () -> clusterStateService.logsFinished(Map.of("data", Map.of("uuid", uuid, "server", "engine")))
        );
    }

    @Test
    @DisplayName("TM-05.3-10 findRawServerInfo IP/Port 脱敏与 Oracle Log Parser 5 类校验拦截")
    void shouldMaskRawServerInfoAndValidateOracleLogParserInputs() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05310-" + System.nanoTime());
        String token = seed.seedAccessToken(admin);
        String serviceId = "olp-s8a-05310-" + System.nanoTime();
        Stage8ATm05Support.seedRawServerState(seed, mongoTemplate, serviceId, "OracleLogParser",
                "10.0.0.8", 8989, "sleep", new Date(), false);

        JsonNode raw = parseJson(httpGet("/api/clusterStates/findRawServerInfo", browserHeaders(token)).body());
        assertEquals("ok", raw.path("code").asText());
        JsonNode matched = null;
        for (JsonNode n : raw.path("data").path("items")) {
            if (serviceId.equals(n.path("serviceId").asText())) {
                matched = n;
                break;
            }
        }
        assertNotNull(matched, "findRawServerInfo 应包含已播种记录");
        assertTrue(matched.path("serviceIP").isNull() || matched.path("serviceIP").isMissingNode());
        assertTrue(matched.path("servicePort").isNull() || matched.path("servicePort").isMissingNode());

        // 空文件
        JsonNode emptyFile = parseJson(httpPostMultipart("/api/clusterStates/oracle-log-parser/upgrade-sn?serverId=" + serviceId,
                "file", "sn.txt", new byte[0], "text/plain", Map.of(), browserHeaders(token)).body());
        assertEquals("oracle.log.parser.sn.file.empty", emptyFile.path("code").asText());

        // 非文本文件
        JsonNode binFile = parseJson(httpPostMultipart("/api/clusterStates/oracle-log-parser/upgrade-sn?serverId=" + serviceId,
                "file", "sn.bin", new byte[]{1, 2, 3}, "application/octet-stream", Map.of(), browserHeaders(token)).body());
        assertEquals("oracle.log.parser.sn.file.not.text", binFile.path("code").asText());

        // 空配置
        JsonNode emptyCfg = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser/update-config?serverId=" + serviceId,
                "{}", browserHeaders(token)).body());
        assertEquals("oracle.log.parser.update.config.cannot.be.empty", emptyCfg.path("code").asText());

        // 非法命令
        JsonNode badCmd = parseJson(httpPostJson("/api/clusterStates/oracle-log-parser?serverId=" + serviceId + "&command=boom",
                "", browserHeaders(token)).body());
        assertEquals("oracle.log.parser.unable.invalid.command", badCmd.path("code").asText());

        // 不存在 serverId
        JsonNode missingServer = parseJson(httpGet("/api/clusterStates/oracle-log-parser/sn?serverId=no-such-olp-" + System.nanoTime(),
                browserHeaders(token)).body());
        assertEquals("oracle.log.parser.unable.find.server", missingServer.path("code").asText());
    }

    @Test
    @DisplayName("TM-05.3-11 AgentUpdateSchedule 超时收口 cleanOperation 与 DAAS 豁免 cleanWorkers")
    void shouldTimeoutOperationsAndRespectDaasCleanWorkersExemption() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05311-" + System.nanoTime());
        String uuid = uniqueUuid("05311");
        String pid = uniquePid("05311");
        ObjectId opId = seedClusterOperation(seed, mongoTemplate, uuid, pid, "update", "engine", "upgrade",
                AgentStatusEnum.UPDATING.getValue(), System.currentTimeMillis() - 5_000L);
        ObjectId workerId = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerId),
                new Document("$set", new Document("updateStatus", "downloading")
                        .append("updatePingTime", System.currentTimeMillis() - 180_000L))
        );

        // DAAS 模式下跳过 cleanWorkers（注意 AgentUpdateSchedule 用 String.valueOf(settingsService.getByCategoryAndKey)）
        seed.forceBuildProfile("DAAS");
        seed.clearScheduleLock("AgentUpdateSchedule");
        agentUpdateSchedule.execute();
        Document opAfter = mongoTemplate.getCollection(COLL_CLUSTER_OPERATION).find(new Document("_id", opId)).first();
        assertEquals(AgentStatusEnum.UPDATED_TIME_OUT.getValue(), opAfter.getInteger("status"));
        assertEquals("执行超时", opAfter.getString("msg"));
        assertEquals("downloading", seed.findWorkerDoc(workerId).getString("updateStatus"),
                "DAAS 模式下 AgentUpdateSchedule 应跳过 cleanWorkers");

        // 非 DAAS 模式下超时翻 fail
        seed.forceBuildProfile("CLOUD");
        seed.clearScheduleLock("AgentUpdateSchedule");
        agentUpdateSchedule.execute();
        Document workerAfter = seed.findWorkerDoc(workerId);
        assertEquals("fail", workerAfter.getString("updateStatus"));
        assertEquals("time out", workerAfter.getString("updateMsg"));
    }
}
