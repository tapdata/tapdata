package com.tapdata.tm.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.base.dto.SchedulableDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.schedule.WorkerExpireScheduler;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.dto.WorkerExpireDto;
import com.tapdata.tm.worker.dto.WorkerProcessInfoDto;
import com.tapdata.tm.worker.service.WorkerServiceImpl;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import com.tapdata.tm.ws.Stage8ATm05Support;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_SERVER_USAGE;
import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_WORKER_EXPIRE;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.encodeQueryParam;
import static com.tapdata.tm.ws.Stage8ATm05Support.findAllByFilter;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedWorkerExpire;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l1")
@DisplayName("TM-05.4 Worker 心跳安全边际、SingletonLock 防双启与共享 Worker 配额 L1 IT")
class WorkerLifecycleAndLockMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private com.tapdata.tm.worker.controller.WorkerController workerController;

    @Autowired
    private WorkerServiceImpl workerService;

    @Autowired
    private WorkerExpireScheduler workerExpireScheduler;

    private final List<String> cleanupProcessIds = new ArrayList<>();
    private final List<String> cleanupUserIds = new ArrayList<>();

    @AfterEach
    void cleanupWorkers() {
        for (String pid : cleanupProcessIds) {
            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).deleteMany(new Document("process_id", pid));
            mongoTemplate.getCollection(COLL_SERVER_USAGE).deleteMany(new Document("process_id", pid));
        }
        cleanupProcessIds.clear();
        for (String uid : cleanupUserIds) {
            mongoTemplate.getCollection(COLL_WORKER_EXPIRE).deleteMany(new Document("userId", uid));
        }
        cleanupUserIds.clear();
    }

    private String uniquePid(String tag) {
        String pid = "wk-s8a-" + tag + "-" + System.nanoTime();
        cleanupProcessIds.add(pid);
        return pid;
    }

    @Test
    @DisplayName("TM-02-09 GET /api/Workers/getProcessInfo 引擎运行任务数权限口径（Admin vs 普通用户）")
    void shouldScopeGetProcessInfoDataFlowsBetweenAdminAndRegularUser() {
        seed.forceBuildProfile("DAAS");
        UserDetail admin = seed.seedAdminUser("ext-s8a-0209w-a-" + System.nanoTime());
        UserDetail ownerA = seed.seedRegularUser("ext-s8a-0209w-oa-" + System.nanoTime());
        UserDetail ownerB = seed.seedRegularUser("ext-s8a-0209w-ob-" + System.nanoTime());
        seed.seedUserPermissions(ownerB, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT);
        String pid = uniquePid("0209");
        seed.seedOnlineWorker(pid, admin);

        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), ownerA);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), ownerA);
        ObjectId taskA = seed.seedSyncTask(seed.uniqueName("ta"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", ownerA);
        ObjectId taskB = seed.seedSyncTask(seed.uniqueName("tb"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", ownerB);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateMany(
                new Document("_id", new Document("$in", List.of(taskA, taskB))),
                new Document("$set", new Document("agentId", pid))
        );

        String param = encodeQueryParam(toJson(List.of(pid)));
        JsonNode adminResp = parseJson(httpGet("/api/Workers/getProcessInfo?process_id=" + param,
                browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals(2, adminResp.path("data").path(pid).path("runningNum").asInt());
        assertEquals(2, adminResp.path("data").path(pid).path("dataFlows").size());

        JsonNode userBResp = parseJson(httpGet("/api/Workers/getProcessInfo?process_id=" + param,
                browserHeaders(seed.seedAccessToken(ownerB))).body());
        assertEquals(1, userBResp.path("data").path(pid).path("dataFlows").size());
        assertEquals(taskB.toHexString(), userBResp.path("data").path(pid).path("dataFlows").get(0).path("id").asText());
    }

    @Test
    @DisplayName("TM-03-07 Worker 心跳健康上报与 eviction/selection 3 档安全边际判定")
    void shouldDistinguishEvictionAndSelectionSafetyMarginThresholds() {
        seed.forceBuildProfile("DAAS");
        seed.upsertSetting("Worker", "lastHeartbeat", "30");
        seed.upsertSetting("Worker", "workerScheduleSafetyMarginSeconds", "5");
        UserDetail admin = seed.seedAdminUser("ext-s8a-0307-" + System.nanoTime());

        long now = System.currentTimeMillis();
        String okPid = uniquePid("0307-ok");
        String marginPid = uniquePid("0307-margin");
        String deadPid = uniquePid("0307-dead");
        String marginTag = "s8a-0307-" + System.nanoTime();
        ObjectId okWid = seed.seedOfflineWorker(okPid, admin, now - 5_000L);
        ObjectId marginWid = seed.seedOfflineWorker(marginPid, admin, now - 27_000L);
        ObjectId deadWid = seed.seedOfflineWorker(deadPid, admin, now - 35_000L);
        for (ObjectId wid : List.of(okWid, marginWid, deadWid)) {
            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                    new Document("_id", wid),
                    new Document("$set", new Document("agentTags", List.of(marginTag)))
            );
        }

        List<String> availableIds = workerService.findAvailableAgentBySystem(List.of(okPid, marginPid, deadPid))
                .stream().map(w -> w.getProcessId()).toList();
        assertTrue(availableIds.contains(okPid));
        assertTrue(availableIds.contains(marginPid), "27s 前心跳仍在 eviction(30s) 内");
        assertFalse(availableIds.contains(deadPid), "35s 前心跳已被驱逐");

        // 调度 selection 阈值 = 30-5 = 25s，CLOUD + 专属 agentTags 精准断言只选中 okPid
        seed.forceBuildProfile("CLOUD");
        SchedulableDto dto = new SchedulableDto();
        dto.setUserId(admin.getUserId());
        dto.setAgentTags(List.of(marginTag));
        CalculationEngineVo picked = workerService.calculationEngine(dto, admin, "sync");
        assertEquals(okPid, picked.getProcessId(), "仅 okPid 位于 selection(25s) 阈值内");
    }

    @Test
    @DisplayName("TM-03-08 SingletonLock 同 process_id 活锁争抢与过期接管")
    void shouldRejectLiveLockMismatchAndAllowExpiredTakeover() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-0308-" + System.nanoTime());
        String pid = uniquePid("0308");
        ObjectId workerId = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerId),
                new Document("$set", new Document("singletonLock", "active-lock"))
        );

        String whereConflict = encodeQueryParam(toJson(Map.of(
                "process_id", pid, "worker_type", "connector", "singletonLock", "other-lock"
        )));
        JsonNode conflict = parseJson(httpPostJson("/api/Workers/singleton-lock/upsertWithWhere?where=" + whereConflict,
                toJson(Map.of("singletonLock", "other-lock")), browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals("ok", conflict.path("code").asText());
        assertTrue(conflict.path("data").asText().contains("White agent timeout"), conflict.toString());

        // 过期后新锁可接管
        seed.backdateEpochMillis(TmTestData.COLL_WORKERS, workerId, "ping_time", Duration.ofSeconds(60));
        JsonNode taken = parseJson(httpPostJson("/api/Workers/singleton-lock/upsertWithWhere?where=" + whereConflict,
                toJson(Map.of("singletonLock", "new-lock")), browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals("ok", taken.path("data").asText());
        assertEquals("new-lock", seed.findWorkerDoc(workerId).getString("singletonLock"));
    }

    @Test
    @DisplayName("TM-03-09 共享 Worker 过期窗口自动停任务与重复申请 SHARE_AGENT_USER_EXISTED")
    void shouldStopExpiredShareWorkerTasksAndRejectDuplicateApply() {
        seed.forceBuildProfile("CLOUD");
        seed.upsertSetting("System", "shareAgentExprireDays", "7");
        UserDetail shareOwner = seed.seedAdminUser("ext-s8a-0309-sh-" + System.nanoTime());
        seed.upsertSetting("System", "shareAgentCreateUser", shareOwner.getUsername());
        UserDetail userA = seed.seedRegularUser("ext-s8a-0309-a-" + System.nanoTime());
        UserDetail userB = seed.seedRegularUser("ext-s8a-0309-b-" + System.nanoTime());
        cleanupUserIds.add(userA.getUserId());
        cleanupUserIds.add(userB.getUserId());

        String pid = uniquePid("0309");
        seed.seedOnlineWorker(pid, shareOwner);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), userA);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), userA);
        ObjectId taskA = seed.seedSyncTask(seed.uniqueName("sha"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", userA);
        ObjectId taskB = seed.seedSyncTask(seed.uniqueName("shb"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", userB);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateMany(
                new Document("_id", new Document("$in", List.of(taskA, taskB))),
                new Document("$set", new Document("agentId", pid))
        );

        // 仅 userA 过期（now - 30m 落在 1h 窗口内）
        seedWorkerExpire(seed, mongoTemplate, userA.getUserId(), shareOwner.getUsername(), shareOwner.getUserId(),
                new Date(System.currentTimeMillis() - 30 * 60_000L));
        seed.clearScheduleLock("checkWorkerExpire");
        workerExpireScheduler.checkWorkerExpire();
        assertNotEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskA).getString("status"), "过期用户任务应被停止");
        assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(taskB).getString("status"), "未过期用户任务不应被影响");

        // 重复申请抛 SHARE_AGENT_USER_EXISTED
        WorkerExpireDto dup = new WorkerExpireDto();
        dup.setUserId(userA.getUserId());
        BizException ex = assertThrows(BizException.class, () -> workerService.createShareWorker(dup, userA));
        assertEquals("SHARE_AGENT_USER_EXISTED", ex.getErrorCode());
    }

    @Test
    @DisplayName("TM-05.4-01 WorkerController api-server 状态窄放行与写操作鉴权")
    void shouldAllowNarrowApiServerStatusQueryAndRejectUnauthorizedWrites() {
        seed.forceBuildProfile("DAAS");
        UserDetail apiMonitor = seed.seedRegularUser("ext-s8a-05401-am-" + System.nanoTime());
        seed.seedUserPermissions(apiMonitor, DataPermissionEnumsName.V2_API_MONITOR);
        String tok = seed.seedAccessToken(apiMonitor);

        Stage8ATm05Support.withPermissionService(workerController, Stage8ATm05Support.roleAwarePermissionService(mongoTemplate), () -> {
            String narrowFilter = encodeQueryParam(toJson(Map.of(
                    "where", Map.of("worker_type", "api-server"),
                    "fields", Map.of("worker_status", true)
            )));
            JsonNode allowed = parseJson(httpGet("/api/Workers?filter=" + narrowFilter, browserHeaders(tok)).body());
            assertEquals("ok", allowed.path("code").asText(), allowed.toString());

            // 放宽字段或条件应拒绝
            String wideFilter = encodeQueryParam(toJson(Map.of(
                    "where", Map.of("worker_type", "connector"),
                    "fields", Map.of("worker_status", true)
            )));
            assertEquals("NotAuthorized", parseJson(httpGet("/api/Workers?filter=" + wideFilter, browserHeaders(tok)).body()).path("code").asText());

            // 无运维权限写操作拒绝
            assertEquals("NotAuthorized", parseJson(httpPostJson("/api/Workers/createWorker",
                    toJson(Map.of("process_id", "x")), browserHeaders(tok)).body()).path("code").asText());
            assertEquals("NotAuthorized", parseJson(httpPostJson("/api/Workers/share/delete",
                    "", browserHeaders(tok)).body()).path("code").asText());
        });
    }

    @Test
    @DisplayName("TM-05.4-02 POST /api/Workers/health 非法入参、pingTime=1 被覆写缺陷与软删回标")
    void shouldValidateHealthAndExposePingTimeOneOverrideBug() {
        seed.forceBuildProfile("CLOUD");
        UserDetail admin = seed.seedAdminUser("ext-s8a-05402-" + System.nanoTime());

        BizException bad = assertThrows(BizException.class, () -> workerService.health(null, admin));
        assertEquals("IllegalArgument", bad.getErrorCode());

        String pid = uniquePid("05402");
        WorkerDto dto = new WorkerDto();
        dto.setProcessId(pid);
        dto.setWorkerType("connector");
        dto.setVersion("3.0.0");
        dto.setPingTime(1L);
        WorkerDto res = workerService.health(dto, admin);
        assertNotNull(res);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#27/TM-DEF-133",
                "WorkerServiceImpl#health(L865) 注释掉了 pingTime==1 保护分支，导致 pingTime=1 仍被覆写为 System.currentTimeMillis()",
                "expected: <1>",
                () -> assertEquals(1L, res.getPingTime(), "传入 pingTime=1 时应保留停止语义不被覆写")
        );

        // 活锁不匹配返回 null
        dto.setSingletonLock("lock-owner");
        workerService.health(dto, admin);
        WorkerDto intruder = new WorkerDto();
        intruder.setProcessId(pid);
        intruder.setWorkerType("connector");
        intruder.setVersion("3.0.0");
        intruder.setSingletonLock("lock-intruder");
        assertNull(workerService.health(intruder, admin));

        // 已软删 Worker 在 health 响应中回标 isDeleted=true
        String delPid = uniquePid("05402-del");
        ObjectId delWid = seed.seedOnlineWorker(delPid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", delWid),
                new Document("$set", new Document("isDeleted", true).append("deleted", false).append("singletonLock", "del-lock"))
        );
        WorkerDto delReq = new WorkerDto();
        delReq.setProcessId(delPid);
        delReq.setWorkerType("connector");
        delReq.setVersion("3.0.0");
        delReq.setSingletonLock("del-lock");
        assertEquals(true, workerService.health(delReq, admin).getIsDeleted());
    }

    @Test
    @DisplayName("TM-05.4-03 singleton-lock force 强占与 startTime 递增及 0 行失败")
    void shouldForceTakeoverSingletonLockAndIncrementStartTime() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05403-" + System.nanoTime());
        String pid = uniquePid("05403");
        long futureStart = System.currentTimeMillis() + 50_000L;
        ObjectId wid = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", wid),
                new Document("$set", new Document("singletonLock", "old").append("startTime", futureStart))
        );

        String absentWhere = encodeQueryParam(toJson(Map.of("process_id", uniquePid("05403-none"), "worker_type", "connector")));
        JsonNode absent = parseJson(httpPostJson("/api/Workers/singleton-lock/upsertWithWhere?where=" + absentWhere,
                toJson(Map.of("singletonLock", "any")), browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals("ok", absent.path("data").asText());

        String forceWhere = encodeQueryParam(toJson(Map.of(
                "process_id", pid, "worker_type", "connector", "singletonLock", "force"
        )));
        JsonNode forced = parseJson(httpPostJson("/api/Workers/singleton-lock/upsertWithWhere?where=" + forceWhere,
                toJson(Map.of("singletonLock", "forced-lock")), browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals("ok", forced.path("data").asText());
        assertEquals("forced-lock", seed.findWorkerDoc(wid).getString("singletonLock"));
        assertTrue(seed.findWorkerDoc(wid).getLong("startTime") >= futureStart + 1L);
    }

    @Test
    @DisplayName("TM-05.4-04 calculationEngine 权重优选、disabledScheduleTask 隔离与 strictAgent 拦截")
    void shouldSelectByWeightExcludeDisabledTagAndEnforceStrictAgent() {
        seed.forceBuildProfile("CLOUD");
        UserDetail shareOwner = seed.seedAdminUser("ext-s8a-05404-sh-" + System.nanoTime());
        UserDetail user = seed.seedRegularUser("ext-s8a-05404-u-" + System.nanoTime());
        cleanupUserIds.add(user.getUserId());
        seedWorkerExpire(seed, mongoTemplate, user.getUserId(), shareOwner.getUsername(), shareOwner.getUserId(),
                new Date(System.currentTimeMillis() + 3_600_000L));

        String sharedPid = uniquePid("05404-shared");
        String ownPid = uniquePid("05404-own");
        String disabledPid = uniquePid("05404-disabled");
        seed.seedOnlineWorker(sharedPid, shareOwner);
        seed.seedOnlineWorker(ownPid, user);
        ObjectId disId = seed.seedOnlineWorker(disabledPid, user);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", disId),
                new Document("$set", new Document("agentTags", List.of("disabledScheduleTask")))
        );

        SchedulableDto dto = new SchedulableDto();
        dto.setUserId(user.getUserId());
        CalculationEngineVo chosen = workerService.calculationEngine(dto, user, "sync");
        assertEquals(ownPid, chosen.getProcessId(), "Cloud 下自有 Worker 权重 99 应优先于共享 Worker 权重 1");

        // strictAgent 指定不存在节点抛 Task.AgentNotFound
        SchedulableDto strict = new SchedulableDto();
        strict.setUserId(user.getUserId());
        strict.setAgentId(uniquePid("05404-missing"));
        BizException ex = assertThrows(BizException.class,
                () -> workerService.scheduleTaskToEngineWithStrictAgent(strict, user, "sync", "t"));
        assertEquals("Task.AgentNotFound", ex.getErrorCode());
    }

    @Test
    @DisplayName("TM-05.4-05 getLimitTaskNum 配额解析与 calculationEngine 超额 1 个缺陷")
    void shouldParseLimitScheduleTaskAndExposeOverQuotaByOneBug() {
        seed.forceBuildProfile("DAAS");
        UserDetail owner = seed.seedRegularUser("ext-s8a-05405-o-" + System.nanoTime());
        UserDetail other = seed.seedRegularUser("ext-s8a-05405-x-" + System.nanoTime());

        WorkerDto own = new WorkerDto();
        own.setProcessId(uniquePid("05405"));
        own.setUserId(owner.getUserId());
        own.setAgentTags(List.of("limitScheduleTask:5"));
        assertEquals(Integer.MAX_VALUE, workerService.getLimitTaskNum(own, owner));

        seed.forceBuildProfile("CLOUD");
        assertEquals(2, workerService.getLimitTaskNum(own, other));
        assertEquals(5, workerService.getLimitTaskNum(own, owner));
        own.setAgentTags(List.of("limitScheduleTask"));
        assertEquals(Integer.MAX_VALUE, workerService.getLimitTaskNum(own, owner));

        // 严格 runningNum > taskLimit 缺陷：limit=1 且 runningNum=1 仍会被选中（超额 1 个）
        String limPid = uniquePid("05405-lim");
        ObjectId wid = seed.seedOnlineWorker(limPid, owner);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", wid),
                new Document("$set", new Document("agentTags", List.of("limitScheduleTask:1")))
        );
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), owner);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), owner);
        ObjectId t1 = seed.seedSyncTask(seed.uniqueName("l1"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", owner);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", t1),
                new Document("$set", new Document("agentId", limPid))
        );
        SchedulableDto dto = new SchedulableDto();
        dto.setUserId(owner.getUserId());
        CalculationEngineVo vo = workerService.calculationEngine(dto, owner, "sync");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#27/TM-DEF-134",
                "WorkerServiceImpl#calculationEngine(L570) 使用 runningNum > taskLimit 导致已达上限(runningNum==taskLimit)的节点仍允许超额调度 1 个任务",
                limPid,
                () -> assertNotEquals(limPid, vo.getProcessId(), "runningNum==taskLimit 时不应再调度至该 Worker")
        );
    }

    @Test
    @DisplayName("TM-05.4-06 getProcessInfo 非 Cloud 全局计数与 dataFlows 可见性分裂缺陷")
    void shouldExposeGetProcessInfoCountVsDataFlowsSplitInDaas() {
        seed.forceBuildProfile("DAAS");
        UserDetail ownerA = seed.seedRegularUser("ext-s8a-05406-a-" + System.nanoTime());
        UserDetail ownerB = seed.seedRegularUser("ext-s8a-05406-b-" + System.nanoTime());
        String pid = uniquePid("05406");
        seed.seedOnlineWorker(pid, ownerA);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), ownerA);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), ownerA);
        ObjectId tA = seed.seedSyncTask(seed.uniqueName("pa"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", ownerA);
        ObjectId tB = seed.seedSyncTask(seed.uniqueName("pb"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", ownerB);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateMany(
                new Document("_id", new Document("$in", List.of(tA, tB))),
                new Document("$set", new Document("agentId", pid))
        );

        Map<String, WorkerProcessInfoDto> infoMap = workerService.getProcessInfo(List.of(pid), ownerB);
        WorkerProcessInfoDto info = infoMap.get(pid);
        assertEquals(1, info.getDataFlows().size(), "dataFlows 经 filterVisibleWorkerTasks 仅含本人任务");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#27/TM-DEF-120",
                "WorkerServiceImpl#getProcessInfo(L355) 仅在 isCloud 加任务归属过滤，非 Cloud 下普通用户 runningNum 计入全局任务而 dataFlows 仅计可见任务",
                "but was: <2>",
                () -> assertEquals(info.getDataFlows().size(), info.getRunningNum(),
                        "runningNum 应与可见 dataFlows 数量保持一致")
        );
    }

    @Test
    @DisplayName("TM-05.4-07 createWorker 双类型落库与 POST /api/Workers/update $set 外壳漏重置缺陷")
    void shouldCreateDualWorkersAndExposeUpdateSetEnvelopeBug() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05407-" + System.nanoTime());
        WorkerDto req = new WorkerDto();
        req.setHostname("dual-host");
        WorkerDto created = workerService.createWorker(req, admin);
        cleanupProcessIds.add(created.getProcessId());
        List<Document> dualDocs = findAllByFilter(mongoTemplate, TmTestData.COLL_WORKERS,
                new Document("process_id", created.getProcessId()));
        assertEquals(2, dualDocs.size());
        assertTrue(dualDocs.stream().anyMatch(d -> "connector".equals(d.getString("worker_type"))));
        assertTrue(dualDocs.stream().anyMatch(d -> "transformer".equals(d.getString("worker_type"))));

        String tok = seed.seedAccessToken(admin);
        ObjectId flatWorker = seed.seedOnlineWorker(uniquePid("05407-flat"), admin);
        String flatWhere = encodeQueryParam(toJson(Map.of("_id", flatWorker.toHexString())));
        httpPostJson("/api/Workers/update?where=" + flatWhere, toJson(Map.of("isDeleted", true)), browserHeaders(tok));
        assertEquals(0L, seed.findWorkerDoc(flatWorker).getLong("ping_time"));

        // $set 外壳漏重置 ping_time
        ObjectId setWorker = seed.seedOnlineWorker(uniquePid("05407-set"), admin);
        String setWhere = encodeQueryParam(toJson(Map.of("_id", setWorker.toHexString())));
        httpPostJson("/api/Workers/update?where=" + setWhere,
                toJson(Map.of("$set", Map.of("isDeleted", true))), browserHeaders(tok));
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#27/TM-DEF-135",
                "WorkerController#updateByWhere(L420) 仅检查顶层 isDeleted，传入 {$set:{isDeleted:true}} 时反而补写当前 ping_time 而未置 0L",
                "expected: <0> but was:",
                () -> assertEquals(0L, seed.findWorkerDoc(setWorker).getLong("ping_time"),
                        "$set 包裹 isDeleted=true 时 ping_time 也应置为 0L")
        );
    }

    @Test
    @DisplayName("TM-05.4-08 taskUsedAgent 三态判定与 buildProfile=null NPE 缺陷")
    void shouldClassifyTaskUsedAgentStatesAndExposeNullBuildProfileNpe() {
        seed.forceBuildProfile("DAAS");
        UserDetail owner = seed.seedRegularUser("ext-s8a-05408-" + System.nanoTime());
        String pid = uniquePid("05408");
        ObjectId wid = seed.seedOnlineWorker(pid, owner);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), owner);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), owner);
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("ua"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", owner);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("agentId", pid))
        );

        String tok = seed.seedAccessToken(owner);
        // 跨租户 requireTaskView 越权拦截
        UserDetail stranger = seed.seedRegularUser("ext-s8a-05408-other-" + System.nanoTime());
        String strangerTok = seed.seedAccessToken(stranger);
        seed.forceBuildProfile("CLOUD");
        HttpResponse<String> unauthTask = httpGet("/api/Workers/available/taskUsedAgent?taskId=" + taskId.toHexString(),
                browserHeaders(strangerTok));
        assertTrue(unauthTask.statusCode() != 200 || !unauthTask.body().contains("\"code\":\"ok\""),
                "跨租户访问 taskUsedAgent 应被 requireTaskView 拦截: " + unauthTask.body());
        seed.forceBuildProfile("DAAS");

        assertEquals("online", parseJson(httpGet("/api/Workers/available/taskUsedAgent?taskId=" + taskId.toHexString(),
                browserHeaders(tok)).body()).path("data").path("status").asText());

        seed.backdateEpochMillis(TmTestData.COLL_WORKERS, wid, "ping_time", Duration.ofSeconds(15));
        assertEquals("offline", parseJson(httpGet("/api/Workers/available/taskUsedAgent?taskId=" + taskId.toHexString(),
                browserHeaders(tok)).body()).path("data").path("status").asText());

        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", wid),
                new Document("$set", new Document("isDeleted", true))
        );
        assertEquals("deleted", parseJson(httpGet("/api/Workers/available/taskUsedAgent?taskId=" + taskId.toHexString(),
                browserHeaders(tok)).body()).path("data").path("status").asText());

        // buildProfile=null 时 NPE 边界（将 Settings value 置 null 后清缓存）
        seed.upsertSetting("System", "buildProfile", null);
        JsonNode nullProfileResp = parseJson(httpGet("/api/Workers/available/taskUsedAgent?taskId=" + taskId.toHexString(),
                browserHeaders(tok)).body());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#27/TM-DEF-141",
                "WorkerController#checkTaskUsedAgent(L578) 未判空直接执行 buildProfile.equals(\"CLOUD\")，buildProfile 为 null 时触发 NullPointerException",
                "SystemError",
                () -> assertEquals("ok", nullProfileResp.path("code").asText(),
                        "buildProfile 为 null 时不应触发 NPE: " + nullProfileResp)
        );
    }

    @Test
    @DisplayName("TM-05.4-09 共享 Worker 参数校验、软删回收与 1h 过期窗口边界")
    void shouldValidateShareWorkerLifecycleAndOneHourWindow() {
        seed.forceBuildProfile("CLOUD");
        seed.upsertSetting("System", "shareAgentExprireDays", "3");
        UserDetail shareOwner = seed.seedAdminUser("ext-s8a-05409-sh-" + System.nanoTime());
        UserDetail user = seed.seedRegularUser("ext-s8a-05409-u-" + System.nanoTime());
        cleanupUserIds.add(user.getUserId());

        WorkerExpireDto noUid = new WorkerExpireDto();
        assertEquals("SHARE_AGENT_USER_ID_IS_NULL",
                assertThrows(BizException.class, () -> workerService.createShareWorker(noUid, user)).getErrorCode());

        seed.upsertSetting("System", "shareAgentCreateUser", null);
        WorkerExpireDto missingCreator = new WorkerExpireDto();
        missingCreator.setUserId(user.getUserId());
        assertEquals("SHARE_AGENT_CREATE_USER_NOT_FOUND",
                assertThrows(BizException.class, () -> workerService.createShareWorker(missingCreator, user)).getErrorCode());

        seed.upsertSetting("System", "shareAgentCreateUser", shareOwner.getUsername());
        workerService.createShareWorker(missingCreator, user);
        assertNotNull(workerService.getShareWorker(user));
        workerService.deleteShareWorker(user);
        Document deletedDoc = mongoTemplate.getCollection(COLL_WORKER_EXPIRE)
                .find(new Document("userId", user.getUserId())).first();
        assertEquals(true, deletedDoc.getBoolean("is_deleted"));

        // 超过 1h 的历史过期记录不再触发停任务
        UserDetail oldUser = seed.seedRegularUser("ext-s8a-05409-old-" + System.nanoTime());
        cleanupUserIds.add(oldUser.getUserId());
        String pid = uniquePid("05409");
        seed.seedOnlineWorker(pid, shareOwner);
        ObjectId src = seed.seedConnection(seed.uniqueName("src"), "Mysql", "h1", Map.of(), oldUser);
        ObjectId tgt = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "h1", Map.of(), oldUser);
        ObjectId oldTask = seed.seedSyncTask(seed.uniqueName("old"), TaskDto.STATUS_RUNNING, src, "t1", tgt, "t2", oldUser);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", oldTask), new Document("$set", new Document("agentId", pid)));
        seedWorkerExpire(seed, mongoTemplate, oldUser.getUserId(), shareOwner.getUsername(), shareOwner.getUserId(),
                new Date(System.currentTimeMillis() - 2 * 3_600_000L));
        workerService.checkWorkerExpire();
        assertEquals(TaskDto.STATUS_RUNNING, seed.findTaskDoc(oldTask).getString("status"));
    }

    @Test
    @DisplayName("TM-05.4-10 License 绑解绑、API Server upsertWithWhere 与 find list.get(0) 缺陷")
    void shouldBindUnbindLicenseReportApiServerAndExposeListGetZeroBug() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05410-" + System.nanoTime());
        assertThrows(IllegalArgumentException.class, () -> workerService.bindByProcessId(new WorkerDto(), "", admin));
        assertThrows(IllegalArgumentException.class, () -> workerService.unbindByProcessId(""));

        String pid = uniquePid("05410");
        WorkerDto w = new WorkerDto();
        w.setProcessId(pid);
        w.setWorkerType("connector");
        assertTrue(workerService.bindByProcessId(w, pid, admin));
        assertTrue(workerService.queryAllBindWorker().stream().anyMatch(x -> pid.equals(x.getProcessId())));
        assertTrue(workerService.unbindByProcessId(pid));

        // API Server upsertWithWhere
        String apiPid = uniquePid("05410-api");
        String where = encodeQueryParam(toJson(Map.of("process_id", apiPid, "worker_type", "api-server")));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("process_id", apiPid);
        body.put("worker_type", "api-server");
        body.put("worker_status", Map.of(
                "status", "running",
                "updateCpuMem", true,
                "metricValues", Map.of("cpuUsage", 0.25, "heapMemoryUsage", 100L, "heapMemoryMax", 500L, "lastUpdateTime", System.currentTimeMillis())
        ));
        JsonNode upsertResp = parseJson(httpPostJson("/api/Workers/upsertWithWhere?where=" + where,
                toJson(body), browserHeaders(seed.seedAccessToken(admin))).body());
        assertEquals("ok", upsertResp.path("code").asText(), upsertResp.toString());
        assertFalse(findAllByFilter(mongoTemplate, COLL_SERVER_USAGE, new Document("processId", apiPid)).isEmpty());

        // WorkerServiceImpl#find L293 错用 list.get(0) 导致第二个 Worker 匹配不到自身运行作业
        ObjectId df1 = new ObjectId();
        ObjectId df2 = new ObjectId();
        mongoTemplate.getCollection("DataFlow").insertMany(List.of(
                new Document("_id", df1).append("name", "df1"),
                new Document("_id", df2).append("name", "df2")
        ));
        seed.track("DataFlow", df1);
        seed.track("DataFlow", df2);
        ObjectId wk1 = seed.seedOnlineWorker(uniquePid("05410-j1"), admin);
        ObjectId wk2 = seed.seedOnlineWorker(uniquePid("05410-j2"), admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(new Document("_id", wk1),
                new Document("$set", new Document("runningJobs", List.of(df1.toHexString()))));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(new Document("_id", wk2),
                new Document("$set", new Document("runningJobs", List.of(df2.toHexString()))));
        Filter filter = new Filter();
        filter.setWhere(Where.where("_id", Map.of("$in", List.of(wk1, wk2))));
        List<WorkerDto> items = workerService.find(filter).getItems();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#27/TM-DEF-136",
                "WorkerServiceImpl#find(L293) 循环中使用 list.get(0) 而非 list.get(i)，当 df1 属于 wk2 而 wk1 排在前面时误跳过匹配",
                "but was: <false>",
                () -> assertTrue(items.stream().allMatch(it -> it.getJobs() != null && !it.getJobs().isEmpty()),
                        "每个带 runningJobs 的 Worker 都应匹配到自己的 DataFlow")
        );
    }
}
