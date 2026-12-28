package com.tapdata.tm.taskrebalance;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.agent.dto.GroupDto;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.dblock.DBLockConfiguration;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.taskrebalance.constant.TaskRebalanceJobStatus;
import com.tapdata.tm.taskrebalance.constant.TaskRebalanceStatus;
import com.tapdata.tm.taskrebalance.dto.TaskRebalanceDto;
import com.tapdata.tm.taskrebalance.dto.TaskRebalanceJobDto;
import com.tapdata.tm.taskrebalance.schedule.TaskRebalanceScheduler;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceJobService;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceService;
import com.tapdata.tm.taskrebalance.vo.TaskRebalanceDetailVo;
import com.tapdata.tm.taskrebalance.vo.TaskRebalancePreviewVo;
import com.tapdata.tm.taskrebalance.vo.TaskRebalanceVo;
import io.tapdata.testsupport.ItAwait;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l2")
class TaskRebalanceMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_REBALANCE = "TaskRebalance";
    private static final String COLL_REBALANCE_JOB = "TaskRebalanceJob";
    private static final String COLL_AGENT_GROUP = "AgentGroup";

    @Autowired
    private TaskRebalanceService rebalanceService;

    @Autowired
    private TaskRebalanceJobService jobService;

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private AgentGroupService agentGroupService;

    @Autowired
    private SettingsService settingsService;

    @Autowired
    private DBLockConfiguration dbLockConfiguration;

    @Autowired
    private TaskRebalanceScheduler taskRebalanceScheduler;

    private static volatile TaskRebalanceScheduler schedulerToRestore;
    private static volatile Boolean initialSchedulerRunning;

    private UserDetail admin;
    private String suffix;
    private final List<String> trackedGroupIds = new ArrayList<>();
    private final Set<ObjectId> trackedRebalanceIds = ConcurrentHashMap.newKeySet();
    private final Set<String> trackedRebalanceIdHexes = ConcurrentHashMap.newKeySet();
    private final Set<ObjectId> trackedRebalanceJobIds = ConcurrentHashMap.newKeySet();
    private final Set<String> trackedRebalanceUserIds = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void setUpBase() {
        schedulerToRestore = taskRebalanceScheduler;
        if (initialSchedulerRunning == null) {
            @SuppressWarnings("unchecked")
            AtomicReference<ScheduledFuture<?>> futureRef = (AtomicReference<ScheduledFuture<?>>) ReflectionTestUtils
                    .getField(taskRebalanceScheduler, "scheduleFuture");
            ScheduledFuture<?> currentFuture = futureRef == null ? null : futureRef.get();
            initialSchedulerRunning = currentFuture != null && !currentFuture.isCancelled() && !currentFuture.isDone();
        }
        ReflectionTestUtils.invokeMethod(taskRebalanceScheduler, "stopSchedule");
        seed.forceBuildProfile("DAAS");
        suffix = UUID.randomUUID().toString().substring(0, 8);
        admin = seed.seedAdminUser("it-tm036-" + suffix);
        trackedGroupIds.clear();
        trackedRebalanceIds.clear();
        trackedRebalanceIdHexes.clear();
        trackedRebalanceJobIds.clear();
        trackedRebalanceUserIds.clear();
        trackedRebalanceUserIds.add(admin.getUserId());
    }

    @AfterAll
    static void restoreRebalanceScheduler() {
        if (schedulerToRestore != null && Boolean.TRUE.equals(initialSchedulerRunning)) {
            ReflectionTestUtils.invokeMethod(schedulerToRestore, "startSchedule");
        }
    }

    @AfterEach
    void cleanExtra() {
        cleanTrackedRebalanceDocs();
        for (String groupId : trackedGroupIds) {
            mongoTemplate.getCollection(COLL_AGENT_GROUP).deleteMany(new Document("groupId", groupId));
        }
    }

    @Test
    @DisplayName("TM-02-12: 重平衡预览规则（不可迁移分支/标签组隔离）与单活并发锁拦截")
    void tm02_12_shouldPreviewMovabilityTagGroupIsolationAndSingleActiveLock() {
        String agentA = "it-0212-a-" + suffix;
        String agentB = "it-0212-b-" + suffix;
        String agentC = "it-0212-c-" + suffix;
        String offlineAgent = "it-0212-off-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        seed.seedOnlineWorker(agentC, admin);
        seed.seedOfflineWorker(offlineAgent, admin, System.currentTimeMillis() - 120_000L);

        String groupAB = seedAgentGroup("grp-0212-" + suffix, List.of(agentA, agentB), admin);

        ObjectId tMov1 = seedCdcRunningTask("0212-mov1", agentA, admin, d -> d
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", groupAB));
        ObjectId tMov2 = seedCdcRunningTask("0212-mov2", agentA, admin, d -> d
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", groupAB));
        ObjectId tOffline = seedCdcRunningTask("0212-off", offlineAgent, admin, null);
        ObjectId tManual = seedCdcRunningTask("0212-man", agentA, admin, d -> d
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                .append("accessNodeProcessId", agentA));
        ObjectId tNotInc = seedCdcRunningTask("0212-noinc", agentA, admin, d -> d
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("currentEventTimestamp", 0L));

        TaskRebalancePreviewVo preview = rebalanceService.preview(admin);
        Map<String, TaskRebalancePreviewVo.TaskPreview> byId = indexByTaskId(preview);

        assertThat(byId.get(tOffline.toHexString()).getSchedulableStatus()).isEqualTo("AGENT_OFFLINE");
        assertThat(byId.get(tManual.toHexString()).getSchedulableStatus()).isEqualTo("MANUAL_AGENT");
        assertThat(byId.get(tNotInc.toHexString()).getSchedulableStatus()).isEqualTo("INCREMENTAL_NOT_STARTED");
        assertThat(byId.get(tMov1.toHexString()).getAllowedAgentIds()).containsExactlyInAnyOrder(agentA, agentB);
        assertThat(byId.get(tMov2.toHexString()).getAllowedAgentIds()).containsExactlyInAnyOrder(agentA, agentB);
        assertThat(preview.getTasks().stream()
                .filter(t -> Boolean.TRUE.equals(t.getChanged()))
                .map(TaskRebalancePreviewVo.TaskPreview::getTargetAgentId))
                .allMatch(target -> target.equals(agentB));

        TaskRebalanceVo created = rebalanceService.createAndExecute(preview, admin);
        assertThat(created.getStatus()).isEqualTo(TaskRebalanceStatus.RUNNING);

        BizException lockEx = assertThrows(BizException.class, () -> rebalanceService.createAndExecute(preview, admin));
        assertThat(lockEx.getErrorCode()).isEqualTo("task.rebalance.alreadyRunning");
    }

    @Test
    @DisplayName("TM-02-13: 取消仅限 PENDING（拒绝 STOPPING/STARTING）与 60s 过期 CREATING 自动回收释锁")
    void tm02_13_shouldEnforcePendingOnlyCancelAndExpireStaleCreatingAfter60s() {
        ObjectId expiredCreatingId = new ObjectId();
        trackRebalanceId(expiredCreatingId);
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", expiredCreatingId)
                .append("name", "stale-creating")
                .append("status", TaskRebalanceStatus.CREATING)
                .append("isActived", true)
                .append("createTime", new Date(System.currentTimeMillis() - 90_000L))
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));

        assertThat(rebalanceService.hasActive(admin)).isFalse();
        Document expiredDoc = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", expiredCreatingId)).first();
        assertThat(expiredDoc.getString("status")).isEqualTo(TaskRebalanceStatus.FAILED);
        assertThat(expiredDoc.containsKey("isActived")).isFalse();

        ObjectId rebId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        String rebHex = rebId.toHexString();
        String taskPending = new ObjectId().toHexString();
        String taskStopping = new ObjectId().toHexString();
        String taskStarting = new ObjectId().toHexString();
        seedJob(rebHex, taskPending, TaskRebalanceJobStatus.PENDING, "a", "b", admin);
        seedJob(rebHex, taskStopping, TaskRebalanceJobStatus.STOPPING, "a", "b", admin);
        seedJob(rebHex, taskStarting, TaskRebalanceJobStatus.STARTING, "a", "b", admin);

        assertDoesNotThrow(() -> rebalanceService.cancelJob(rebHex, taskPending, admin));
        assertThat(findJobDoc(rebHex, taskPending).getString("status")).isEqualTo(TaskRebalanceJobStatus.CANCELLED);

        BizException stopCancelEx = assertThrows(BizException.class,
                () -> rebalanceService.cancelJob(rebHex, taskStopping, admin));
        assertThat(stopCancelEx.getErrorCode()).isEqualTo("task.rebalance.jobCannotCancel");

        BizException startCancelEx = assertThrows(BizException.class,
                () -> rebalanceService.cancelJob(rebHex, taskStarting, admin));
        assertThat(startCancelEx.getErrorCode()).isEqualTo("task.rebalance.jobCannotCancel");
    }

    @Test
    @DisplayName("TM-02-22: 跨组件重平衡执行闭环（正常迁移收敛 OK 与目标掉线回滚收敛父单进度）")
    void tm02_22_shouldExecuteCrossComponentMigrationAndRollbackWhenTargetOffline() throws Exception {
        seed.upsertSetting("Job", "jobHeartTimeout", "6000");
        String srcAgent = "it-0222-src-" + suffix;
        String tgtAgent = "it-0222-tgt-" + suffix;
        seed.seedOnlineWorker(srcAgent, admin);
        seed.seedOnlineWorker(tgtAgent, admin);

        ObjectId taskOkId = seedCdcRunningTask("0222-ok", srcAgent, admin, null);
        ObjectId rebOkId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        seedJob(rebOkId.toHexString(), taskOkId.toHexString(), TaskRebalanceJobStatus.PENDING, srcAgent, tgtAgent, admin);

        try (MinimalEngineClient srcClient = MinimalEngineClient.connect(localPort, srcAgent, admin.getExternalUserId());
             MinimalEngineClient tgtClient = MinimalEngineClient.connect(localPort, tgtAgent, admin.getExternalUserId())) {
            attachAutoStopAndStartHandlers(srcClient, tgtClient, taskOkId, true);

            rebalanceService.execute(rebOkId.toHexString(), admin);

            Document taskDoc = seed.findTaskDoc(taskOkId);
            assertThat(taskDoc.getString("agentId")).isEqualTo(tgtAgent);
            assertThat(taskDoc.getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            Document jobDoc = findJobDoc(rebOkId.toHexString(), taskOkId.toHexString());
            assertThat(jobDoc.getString("status")).isEqualTo(TaskRebalanceJobStatus.OK);
            Document rebDoc = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", rebOkId)).first();
            assertThat(rebDoc.getString("status")).isEqualTo(TaskRebalanceStatus.OK);
            assertThat(rebDoc.containsKey("isActived")).isFalse();

            cleanTrackedRebalanceDocs();
            seed.upsertSetting("Job", "jobHeartTimeout", "1500");
            ObjectId taskRollbackId = seedCdcRunningTask("0222-rb", srcAgent, admin, null);
            ObjectId rebRbId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
            seedJob(rebRbId.toHexString(), taskRollbackId.toHexString(),
                    TaskRebalanceJobStatus.PENDING, srcAgent, tgtAgent, admin);
            attachAutoStopAndStartHandlers(srcClient, tgtClient, taskRollbackId, false);

            rebalanceService.execute(rebRbId.toHexString(), admin);

            Document rbTaskDoc = seed.findTaskDoc(taskRollbackId);
            assertThat(rbTaskDoc.getString("agentId")).isEqualTo(srcAgent);
            Document rbJobDoc = findJobDoc(rebRbId.toHexString(), taskRollbackId.toHexString());
            assertThat(rbJobDoc.getString("status")).isEqualTo(TaskRebalanceJobStatus.START_TIMEOUT);
            assertThat(rbJobDoc.getString("errorMesg")).contains("rolled back from target agent");
            Document rbRebDoc = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", rebRbId)).first();
            assertThat(rbRebDoc.getString("status")).isEqualTo(TaskRebalanceStatus.FAILED);
            assertThat(rbRebDoc.getInteger("failedCount")).isEqualTo(1);
            assertThat(rbRebDoc.containsKey("isActived")).isFalse();
        }
    }

    @Test
    @DisplayName("TM-03.6-01: 云版禁用重平衡全 7 接口拦截与非 root 角色 View/Edit 权限矩阵校验（Enterprise 真实 RBAC；OSS 验证 Controller 权限调用与动作分流）")
    void tm036_01_shouldBlockCloudRebalanceEndpointsAndEnforceNonRootPermissionMatrix() throws Exception {
        seed.forceBuildProfile("CLOUD");
        String anyId = new ObjectId().toHexString();
        String anyTaskId = new ObjectId().toHexString();
        assertCloudDisabled(mockMvc.perform(asUser(post("/api/task/rebalance/preview"), admin)).andReturn().getResponse().getContentAsString());
        assertCloudDisabled(mockMvc.perform(asUser(post("/api/task/rebalance")
                .contentType(MediaType.APPLICATION_JSON).content("{}"), admin)).andReturn().getResponse().getContentAsString());
        assertCloudDisabled(mockMvc.perform(asUser(get("/api/task/rebalance"), admin)).andReturn().getResponse().getContentAsString());
        assertCloudDisabled(mockMvc.perform(asUser(get("/api/task/rebalance/active"), admin)).andReturn().getResponse().getContentAsString());
        assertCloudDisabled(mockMvc.perform(asUser(get("/api/task/rebalance/" + anyId), admin)).andReturn().getResponse().getContentAsString());
        assertCloudDisabled(mockMvc.perform(asUser(post("/api/task/rebalance/" + anyId + "/cancel"), admin)).andReturn().getResponse().getContentAsString());
        assertCloudDisabled(mockMvc.perform(asUser(post("/api/task/rebalance/" + anyId + "/cancel/" + anyTaskId), admin)).andReturn().getResponse().getContentAsString());

        seed.forceBuildProfile("DAAS");
        UserDetail viewUser = auth.userWithPermissions(
                "it-0361-view-" + suffix, DataPermissionEnumsName.V2_TASK_REBALANCE).user();
        UserDetail editUser = auth.userWithPermissions(
                "it-0361-edit-" + suffix, DataPermissionEnumsName.V2_TASK_REBALANCE_EDIT).user();
        UserDetail noPermUser = auth.regularUser("it-0361-none-" + suffix).user();

        Object targetService = AopTestUtils.getUltimateTargetObject(rebalanceService);
        ModuleAccess origModuleAccess = (ModuleAccess) ReflectionTestUtils.getField(targetService, "moduleAccess");
        try {
            if (!isEnterpriseRuntime()) {
                // Enterprise 运行时严禁替换，直接使用真实 RBAC PermissionServiceImpl 与 auth.userWithPermissions；
                // OSS 无真实企业权限实现，仅验证 Controller/Service 权限调用与 View/Edit 动作分流。
                PermissionService fakePerm = mock(PermissionService.class);
                when(fakePerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_TASK_REBALANCE, viewUser.getUserId())).thenReturn(true);
                when(fakePerm.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_TASK_REBALANCE_EDIT, editUser.getUserId())).thenReturn(true);
                ModuleAccess strictAccess = new ModuleAccess(fakePerm, settingsService);
                ReflectionTestUtils.setField(targetService, "moduleAccess", strictAccess);
            }
            assertInsufficientPerm(mockMvc.perform(asUser(get("/api/task/rebalance/active"), noPermUser)).andReturn().getResponse().getContentAsString());

            mockMvc.perform(asUser(get("/api/task/rebalance/active"), viewUser))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"));
            mockMvc.perform(asUser(get("/api/task/rebalance"), viewUser))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"));
            mockMvc.perform(asUser(get("/api/task/rebalance/" + anyId), viewUser))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"));

            assertInsufficientPerm(mockMvc.perform(asUser(post("/api/task/rebalance/preview"), viewUser)).andReturn().getResponse().getContentAsString());
            assertInsufficientPerm(mockMvc.perform(asUser(post("/api/task/rebalance")
                    .contentType(MediaType.APPLICATION_JSON).content("{}"), viewUser)).andReturn().getResponse().getContentAsString());
            assertInsufficientPerm(mockMvc.perform(asUser(post("/api/task/rebalance/" + anyId + "/cancel"), viewUser)).andReturn().getResponse().getContentAsString());
            assertInsufficientPerm(mockMvc.perform(asUser(post("/api/task/rebalance/" + anyId + "/cancel/" + anyTaskId), viewUser)).andReturn().getResponse().getContentAsString());

            mockMvc.perform(asUser(post("/api/task/rebalance/preview"), editUser))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"));
            mockMvc.perform(asUser(post("/api/task/rebalance/preview"), admin))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("ok"));
        } finally {
            if (!isEnterpriseRuntime()) {
                ReflectionTestUtils.setField(targetService, "moduleAccess", origModuleAccess);
            }
        }
    }

    @Test
    @DisplayName("TM-03.6-02: 跨租户全局共享视图与 TaskRebalanceRepository#applyUserDetail 去过滤边界")
    void tm036_02_shouldShareGlobalRebalanceViewAndSingleActiveLockAcrossTenants() {
        UserDetail tenantA = auth.userWithPermissions(
                "tenant-a-" + suffix,
                DataPermissionEnumsName.V2_TASK_REBALANCE,
                DataPermissionEnumsName.V2_TASK_REBALANCE_EDIT).user();
        UserDetail tenantB = auth.userWithPermissions(
                "tenant-b-" + suffix,
                DataPermissionEnumsName.V2_TASK_REBALANCE,
                DataPermissionEnumsName.V2_TASK_REBALANCE_EDIT).user();
        trackedRebalanceUserIds.add(tenantA.getUserId());
        trackedRebalanceUserIds.add(tenantB.getUserId());

        String agent1 = "it-0362-1-" + suffix;
        String agent2 = "it-0362-2-" + suffix;
        seed.seedOnlineWorker(agent1, tenantA);
        seed.seedOnlineWorker(agent2, tenantA);
        seedCdcRunningTask("0362-t1", agent1, tenantA, null);
        seedCdcRunningTask("0362-t2", agent1, tenantA, null);

        TaskRebalancePreviewVo preview = rebalanceService.preview(tenantA);
        TaskRebalanceVo createdByA = rebalanceService.createAndExecute(preview, tenantA);

        assertThat(rebalanceService.hasActive(tenantB)).isTrue();
        Page<TaskRebalanceVo> historyForB = rebalanceService.findHistory(new Filter(), tenantB);
        assertThat(historyForB.getItems()).extracting(TaskRebalanceVo::getId).contains(createdByA.getId());
        TaskRebalanceDetailVo detailForB = rebalanceService.detail(createdByA.getId(), tenantB);
        assertThat(detailForB.getRebalance()).isNotNull();
        assertThat(detailForB.getRebalance().getId()).isEqualTo(createdByA.getId());

        BizException crossTenantLockEx = assertThrows(BizException.class,
                () -> rebalanceService.createAndExecute(preview, tenantB));
        assertThat(crossTenantLockEx.getErrorCode()).isEqualTo("task.rebalance.alreadyRunning");
    }

    @Test
    @DisplayName("TM-03.6-03: 真实副本集 isActived 唯一稀疏索引并发单活锁争抢，严格仅 1 条成功")
    void tm036_03_shouldEnforceUniqueSparseIsActivedIndexUnderRealConcurrentCreate() throws Exception {
        boolean hasUniqueSparseIndex = false;
        for (Document idx : mongoTemplate.getCollection(COLL_REBALANCE).listIndexes()) {
            Document key = idx.get("key", Document.class);
            if (key != null && Objects.equals(1, key.get("isActived"))
                    && Boolean.TRUE.equals(idx.getBoolean("unique"))
                    && Boolean.TRUE.equals(idx.getBoolean("sparse"))) {
                hasUniqueSparseIndex = true;
                break;
            }
        }
        assertThat(hasUniqueSparseIndex).isTrue();

        String agent1 = "it-0363-1-" + suffix;
        String agent2 = "it-0363-2-" + suffix;
        seed.seedOnlineWorker(agent1, admin);
        seed.seedOnlineWorker(agent2, admin);
        seedCdcRunningTask("0363-t1", agent1, admin, null);
        seedCdcRunningTask("0363-t2", agent1, admin, null);

        TaskRebalancePreviewVo preview = rebalanceService.preview(admin);
        int threads = 8;
        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger alreadyRunningCount = new AtomicInteger(0);

        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    try {
                        barrier.await(5, TimeUnit.SECONDS);
                        TaskRebalanceVo vo = rebalanceService.createAndExecute(preview, admin);
                        if (TaskRebalanceStatus.RUNNING.equals(vo.getStatus())) {
                            successCount.incrementAndGet();
                        }
                    } catch (BizException e) {
                        if ("task.rebalance.alreadyRunning".equals(e.getErrorCode())) {
                            alreadyRunningCount.incrementAndGet();
                        } else {
                            throw e;
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(successCount.get()).isEqualTo(1);
        assertThat(alreadyRunningCount.get()).isEqualTo(threads - 1);
        assertThat(mongoTemplate.getCollection(COLL_REBALANCE)
                .countDocuments(new Document("isActived", true))).isEqualTo(1L);
    }

    @Test
    @DisplayName("TM-03.6-04: 提交预览全分支重校验（onlyOneAgent / invalidPreview）与重复 taskId 去重")
    void tm036_04_shouldRevalidateSubmittedPreviewBranchesAndDeduplicateTaskIds() {
        String agent1 = "it-0364-1-" + suffix;
        String agent2 = "it-0364-2-" + suffix;
        String offlineAgent = "it-0364-off-" + suffix;
        seed.seedOnlineWorker(agent1, admin);
        ObjectId t1 = seedCdcRunningTask("0364-t1", agent1, admin, null);

        TaskRebalancePreviewVo singleAgentPreview = buildSingleItemPreview(t1.toHexString(), agent1, agent2);
        BizException onlyOneEx = assertThrows(BizException.class,
                () -> rebalanceService.createAndExecute(singleAgentPreview, admin));
        assertThat(onlyOneEx.getErrorCode()).isEqualTo("task.rebalance.onlyOneAgent");

        seed.seedOnlineWorker(agent2, admin);
        seed.seedOfflineWorker(offlineAgent, admin, System.currentTimeMillis() - 120_000L);

        assertInvalidPreview(buildSingleItemPreview(t1.toHexString(), agent1, agent1));
        assertInvalidPreview(buildSingleItemPreview(t1.toHexString(), agent1, offlineAgent));
        assertInvalidPreview(buildSingleItemPreview("not-valid-oid", agent1, agent2));
        assertInvalidPreview(buildSingleItemPreview(new ObjectId().toHexString(), agent1, agent2));
        assertInvalidPreview(buildSingleItemPreview(t1.toHexString(), agent2, agent1));

        ObjectId nonMovableId = seedCdcRunningTask("0364-stop", agent1, admin, d -> d.append("status", TaskDto.STATUS_STOP));
        assertInvalidPreview(buildSingleItemPreview(nonMovableId.toHexString(), agent1, agent2));

        TaskRebalancePreviewVo dupPreview = buildSingleItemPreview(t1.toHexString(), agent1, agent2);
        dupPreview.getTasks().add(dupPreview.getTasks().get(0));
        TaskRebalanceVo created = rebalanceService.createAndExecute(dupPreview, admin);
        assertThat(created.getTotalCount()).isEqualTo(1);
        assertThat(mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                .countDocuments(new Document("rebalanceId", created.getId()))).isEqualTo(1L);
    }

    @Test
    @DisplayName("TM-03.6-05: 活跃子任务互斥回滚 failCreatingRebalance 释锁与 CREATING 激活超时 creationTimeout")
    void tm036_05_shouldRollbackCreatingLockOnActiveJobConflictAndHandleCreationTimeout() throws Exception {
        String agent1 = "it-0365-1-" + suffix;
        String agent2 = "it-0365-2-" + suffix;
        seed.seedOnlineWorker(agent1, admin);
        seed.seedOnlineWorker(agent2, admin);
        ObjectId t1 = seedCdcRunningTask("0365-t1", agent1, admin, null);

        seedJob(new ObjectId().toHexString(), t1.toHexString(), TaskRebalanceJobStatus.STARTING, agent1, agent2, admin);
        TaskRebalancePreviewVo preview = buildSingleItemPreview(t1.toHexString(), agent1, agent2);

        BizException activeJobEx = assertThrows(BizException.class,
                () -> rebalanceService.createAndExecute(preview, admin));
        assertThat(activeJobEx.getErrorCode()).isEqualTo("task.rebalance.taskRebalancing");

        assertThat(mongoTemplate.getCollection(COLL_REBALANCE)
                .countDocuments(new Document("isActived", true))).isZero();
        Document failedCreating = mongoTemplate.getCollection(COLL_REBALANCE)
                .find(new Document("status", TaskRebalanceStatus.FAILED)).first();
        assertThat(failedCreating).isNotNull();
        assertThat(failedCreating.containsKey("isActived")).isFalse();

        Method activateMethod = TaskRebalanceService.class.getDeclaredMethod(
                "activateCreatingRebalance", ObjectId.class, UserDetail.class);
        activateMethod.setAccessible(true);
        Throwable invoked = assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> activateMethod.invoke(rebalanceService, new ObjectId(), admin)).getCause();
        assertThat(invoked).isInstanceOf(BizException.class);
        assertThat(((BizException) invoked).getErrorCode()).isEqualTo("task.rebalance.creationTimeout");
    }

    @Test
    @DisplayName("TM-03.6-06: 6 类不可迁移状态严格优先级短路与 initial_sync+cdc 增量凭证三选一")
    void tm036_06_shouldEnforceSixUnmovablePriorityOrderAndThreeIncrementalProofs() {
        String onlineA = "it-0366-a-" + suffix;
        String onlineB = "it-0366-b-" + suffix;
        String offlineX = "it-0366-off-" + suffix;
        seed.seedOnlineWorker(onlineA, admin);
        seed.seedOnlineWorker(onlineB, admin);
        seed.seedOfflineWorker(offlineX, admin, System.currentTimeMillis() - 120_000L);
        String emptyGroup = seedAgentGroup("grp-0366-empty-" + suffix, List.of(), admin);

        ObjectId t1OffOverStatus = seedCdcRunningTask("0366-p1", offlineX, admin, d -> d
                .append("status", TaskDto.STATUS_WAIT_RUN)
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT));
        ObjectId t2StatusOverSource = seedCdcRunningTask("0366-p2", onlineA, admin, d -> d
                .append("status", TaskDto.STATUS_WAIT_RUN)
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR));
        ObjectId t3SourceOverManual = seedCdcRunningTask("0366-p3", onlineA, admin, d -> d
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                .append("accessNodeProcessId", onlineA));
        ObjectId t4ManualOverNotInc = seedCdcRunningTask("0366-p4", onlineA, admin, d -> d
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("currentEventTimestamp", 0L)
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                .append("accessNodeProcessId", onlineA));
        ObjectId t5NotIncOverGroup = seedCdcRunningTask("0366-p5", onlineA, admin, d -> d
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("currentEventTimestamp", 0L)
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", emptyGroup));
        ObjectId t6InvalidGroup = seedCdcRunningTask("0366-p6", onlineA, admin, d -> d
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", emptyGroup));

        ObjectId proofMilestone = seedCdcRunningTask("0366-proof-ms", onlineA, admin, d -> d
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("currentEventTimestamp", 0L)
                .append("milestones", List.of(new Document("code", "READ_CDC_EVENT").append("start", System.currentTimeMillis()))));
        ObjectId proofEventTs = seedCdcRunningTask("0366-proof-ts", onlineA, admin, d -> d
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("currentEventTimestamp", System.currentTimeMillis()));
        ObjectId proofSnapshotDone = seedCdcRunningTask("0366-proof-snap", onlineA, admin, d -> d
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("currentEventTimestamp", 0L)
                .append("snapshotDoneAt", System.currentTimeMillis()));

        Map<String, TaskRebalancePreviewVo.TaskPreview> byId = indexByTaskId(rebalanceService.preview(admin));
        assertThat(byId.get(t1OffOverStatus.toHexString()).getSchedulableStatus()).isEqualTo("AGENT_OFFLINE");
        assertThat(byId.get(t2StatusOverSource.toHexString()).getSchedulableStatus()).isEqualTo("STATUS_ERROR");
        assertThat(byId.get(t3SourceOverManual.toHexString()).getSchedulableStatus()).isEqualTo("SOURCE_AGENT_POLICY");
        assertThat(byId.get(t4ManualOverNotInc.toHexString()).getSchedulableStatus()).isEqualTo("MANUAL_AGENT");
        assertThat(byId.get(t5NotIncOverGroup.toHexString()).getSchedulableStatus()).isEqualTo("INCREMENTAL_NOT_STARTED");
        assertThat(byId.get(t6InvalidGroup.toHexString()).getSchedulableStatus()).isEqualTo("INVALID_AGENT_GROUP");

        assertThat(byId.get(proofMilestone.toHexString()).getMovable()).isTrue();
        assertThat(byId.get(proofEventTs.toHexString()).getMovable()).isTrue();
        assertThat(byId.get(proofSnapshotDone.toHexString()).getMovable()).isTrue();
    }

    @Test
    @DisplayName("TM-03.6-07: 预览贪心均衡差值阈值(>1)、优先级评分排序与跳过受限高优任务")
    void tm036_07_shouldApplyGreedyThresholdGt1PriorityScoringAndSkipBlockedHighPriority() {
        String agentA = "it-0367-a-" + suffix;
        String agentB = "it-0367-b-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        String onlyAGroup = seedAgentGroup("grp-0367-onlyA-" + suffix, List.of(agentA), admin);

        ObjectId tA1 = seedCdcRunningTask("0367-a1", agentA, admin, null);
        TaskRebalancePreviewVo diff1 = rebalanceService.preview(admin);
        assertThat(diff1.getMoveCount()).isZero();

        ObjectId highBlocked = seedCdcRunningTask("0367-high-blk", agentA, admin, d -> d
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("startTime", new Date(System.currentTimeMillis() - 300_000L))
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", onlyAGroup));
        ObjectId lowMovable = seedCdcRunningTask("0367-low-mov", agentA, admin, d -> d
                .append("syncType", TaskDto.SYNC_TYPE_MEM_CACHE)
                .append("startTime", new Date(System.currentTimeMillis() - 10_000L)));
        ObjectId hbTask = seedCdcRunningTask("0367-hb-score", agentB, admin, d -> d
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT));

        TaskRebalancePreviewVo preview = rebalanceService.preview(admin);
        Map<String, TaskRebalancePreviewVo.TaskPreview> byId = indexByTaskId(preview);

        assertThat(byId.get(hbTask.toHexString()).getPriorityScoreItems().get("syncType")).isEqualTo(30000);
        assertThat(byId.get(highBlocked.toHexString()).getPriorityScoreItems().get("syncType")).isEqualTo(20000);
        assertThat(byId.get(lowMovable.toHexString()).getPriorityScoreItems().get("syncType")).isEqualTo(10000);
        assertThat(byId.get(highBlocked.toHexString()).getTargetAgentId()).isEqualTo(agentA);
        assertThat(preview.getMoveCount()).isEqualTo(1);
        assertThat(byId.get(tA1.toHexString()).getChanged()).isTrue();
    }

    @Test
    @DisplayName("TM-03.6-08: assertTaskNotRebalancing 门控人工 start/pause/renew，PENDING/超时/runAsRebalanceOperation 放行")
    void tm036_08_shouldGateManualStartPauseRenewWhileRebalancingAndAllowTimeoutOrBypass() {
        seed.upsertSetting("Job", "jobHeartTimeout", "30000");
        String agentA = "it-0368-a-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        ObjectId taskId = seedCdcRunningTask("0368-gate", agentA, admin, d -> d.append("status", TaskDto.STATUS_STOP));
        ObjectId jobId = seedJob(new ObjectId().toHexString(), taskId.toHexString(),
                TaskRebalanceJobStatus.STOPPING, agentA, "other-agent", admin);

        assertThat(assertThrows(BizException.class, () -> taskService.start(taskId, admin)).getErrorCode())
                .isEqualTo("task.rebalance.taskRebalancing");
        assertThat(assertThrows(BizException.class, () -> taskService.pause(taskId, admin, false)).getErrorCode())
                .isEqualTo("task.rebalance.taskRebalancing");
        assertThat(assertThrows(BizException.class, () -> taskService.renew(taskId, admin, false)).getErrorCode())
                .isEqualTo("task.rebalance.taskRebalancing");

        jobService.runAsRebalanceOperation(() -> assertDoesNotThrow(() -> taskService.renew(taskId, admin, false)));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));

        mongoTemplate.getCollection(COLL_REBALANCE_JOB).updateOne(
                new Document("_id", jobId), new Document("$set", new Document("status", TaskRebalanceJobStatus.PENDING)));
        assertDoesNotThrow(() -> taskService.renew(taskId, admin, false));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));

        mongoTemplate.getCollection(COLL_REBALANCE_JOB).updateOne(
                new Document("_id", jobId),
                new Document("$set", new Document("status", TaskRebalanceJobStatus.STARTING)
                        .append("beginAt", new Date(System.currentTimeMillis() - 60_000L))));
        assertDoesNotThrow(() -> taskService.start(taskId, admin));
    }

    @Test
    @DisplayName("TM-03.6-09: cancel/cancelJob 部分取消、无 PENDING 拒绝、jobNotFound 与终态聚合释锁")
    void tm036_09_shouldHandlePartialCancelRejectNonPendingAndAggregateTerminalStatus() {
        ObjectId rebId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        String rebHex = rebId.toHexString();
        String tPending = new ObjectId().toHexString();
        String tStarting = new ObjectId().toHexString();
        seedJob(rebHex, tPending, TaskRebalanceJobStatus.PENDING, "a", "b", admin);
        seedJob(rebHex, tStarting, TaskRebalanceJobStatus.STARTING, "a", "b", admin);

        rebalanceService.cancel(rebHex, admin);
        assertThat(findJobDoc(rebHex, tPending).getString("status")).isEqualTo(TaskRebalanceJobStatus.CANCELLED);
        assertThat(findJobDoc(rebHex, tStarting).getString("status")).isEqualTo(TaskRebalanceJobStatus.STARTING);
        Document midReb = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", rebId)).first();
        assertThat(midReb.getString("status")).isEqualTo(TaskRebalanceStatus.RUNNING);
        assertThat(midReb.getBoolean("isActived")).isTrue();

        BizException noPendingEx = assertThrows(BizException.class, () -> rebalanceService.cancel(rebHex, admin));
        assertThat(noPendingEx.getErrorCode()).isEqualTo("task.rebalance.jobCannotCancel");

        BizException missingJobEx = assertThrows(BizException.class,
                () -> rebalanceService.cancelJob(rebHex, new ObjectId().toHexString(), admin));
        assertThat(missingJobEx.getErrorCode()).isEqualTo("task.rebalance.jobNotFound");

        mongoTemplate.getCollection(COLL_REBALANCE_JOB).updateOne(
                new Document("rebalanceId", rebHex).append("taskId", tStarting),
                new Document("$set", new Document("status", TaskRebalanceJobStatus.OK)));
        rebalanceService.execute(rebHex, admin);

        Document doneReb = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", rebId)).first();
        assertThat(doneReb.getString("status")).isEqualTo(TaskRebalanceStatus.CANCELLED);
        assertThat(doneReb.containsKey("isActived")).isFalse();
        assertThat(doneReb.getInteger("okCount")).isEqualTo(1);
        assertThat(doneReb.getInteger("cancelledCount")).isEqualTo(1);
    }

    @Test
    @DisplayName("TM-03.6-10: scheduleOnce 按创建序选最老任务、入口及执行中 executeOwner 切换防脑裂与坏创建者失败落库")
    void tm036_10_shouldSelectOldestRunningFailOnInvalidCreatorAndAbortOnExecuteOwnerChange() throws Exception {
        ObjectId alienOwnerRebId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, "other-tm-owner-" + suffix, admin);
        String taskIdHex = new ObjectId().toHexString();
        seedJob(alienOwnerRebId.toHexString(), taskIdHex, TaskRebalanceJobStatus.PENDING, "a", "b", admin);

        rebalanceService.execute(alienOwnerRebId.toHexString(), admin);

        assertThat(findJobDoc(alienOwnerRebId.toHexString(), taskIdHex).getString("status"))
                .isEqualTo(TaskRebalanceJobStatus.PENDING);
        Document alienDoc = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", alienOwnerRebId)).first();
        assertThat(alienDoc.getString("status")).isEqualTo(TaskRebalanceStatus.RUNNING);

        // 执行中途切主：首个子任务刚执行停止时，并发修改 Mongo 中 executeOwner 为另一节点，验证后续子任务中止且旧 owner 不覆盖进度/终态
        cleanTrackedRebalanceDocs();
        seed.upsertSetting("Job", "jobHeartTimeout", "6000");
        String midSrcAgent = "it-03610-src-" + suffix;
        String midTgtAgent = "it-03610-tgt-" + suffix;
        seed.seedOnlineWorker(midSrcAgent, admin);
        seed.seedOnlineWorker(midTgtAgent, admin);
        ObjectId midTask1 = seedCdcRunningTask("03610-mid1", midSrcAgent, admin, null);
        ObjectId midTask2 = seedCdcRunningTask("03610-mid2", midSrcAgent, admin, null);
        ObjectId midRebId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        seedJob(midRebId.toHexString(), midTask1.toHexString(), TaskRebalanceJobStatus.PENDING, midSrcAgent, midTgtAgent, admin);
        seedJob(midRebId.toHexString(), midTask2.toHexString(), TaskRebalanceJobStatus.PENDING, midSrcAgent, midTgtAgent, admin);
        String newOwner = "new-tm-owner-" + suffix;
        AtomicReference<ObjectId> firstStoppedTask = new AtomicReference<>();

        try (MinimalEngineClient srcClient = MinimalEngineClient.connect(localPort, midSrcAgent, admin.getExternalUserId())) {
            // 对 midTask1 与 midTask2 均注册停止回调：无论 Mongo 先返回哪一个，都对实际先收到 stop 的任务执行切主
            srcClient.registerAutoResponder(
                    msg -> msg.contains("stop")
                            && (msg.contains(midTask1.toHexString()) || msg.contains(midTask2.toHexString())),
                    raw -> {
                        ObjectId matched = raw.contains(midTask1.toHexString()) ? midTask1 : midTask2;
                        if (firstStoppedTask.compareAndSet(null, matched)) {
                            mongoTemplate.getCollection(COLL_REBALANCE).updateOne(
                                    new Document("_id", midRebId),
                                    new Document("$set", new Document(TaskRebalanceDto.FIELD_EXECUTE_OWNER, newOwner)));
                            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                    new Document("_id", matched),
                                    new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                        }
                        return null;
                    });

            rebalanceService.execute(midRebId.toHexString(), admin);
        }

        ObjectId stoppedFirst = firstStoppedTask.get();
        assertThat(stoppedFirst).as("one of the two rebalance jobs must receive stop and trigger owner switch").isNotNull();
        ObjectId untouchedSecond = midTask1.equals(stoppedFirst) ? midTask2 : midTask1;

        assertThat(seed.findTaskDoc(stoppedFirst).getString("agentId")).isEqualTo(midSrcAgent);
        assertThat(findJobDoc(midRebId.toHexString(), untouchedSecond.toHexString()).getString("status"))
                .isEqualTo(TaskRebalanceJobStatus.PENDING);
        assertThat(seed.findTaskDoc(untouchedSecond).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(seed.findTaskDoc(untouchedSecond).getString("agentId")).isEqualTo(midSrcAgent);

        Document midRebAfter = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", midRebId)).first();
        assertThat(midRebAfter).isNotNull();
        assertThat(midRebAfter.getString(TaskRebalanceDto.FIELD_STATUS)).isEqualTo(TaskRebalanceStatus.RUNNING);
        assertThat(midRebAfter.getBoolean(TaskRebalanceDto.FIELD_IS_ACTIVED)).isTrue();
        assertThat(midRebAfter.getString(TaskRebalanceDto.FIELD_EXECUTE_OWNER)).isEqualTo(newOwner);
        assertThat(midRebAfter.get(TaskRebalanceDto.FIELD_FINISH_AT)).isNull();
        assertThat(midRebAfter.getInteger("okCount")).isNull();

        cleanTrackedRebalanceDocs();
        ObjectId oldestRebId = new ObjectId();
        trackRebalanceId(oldestRebId);
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", oldestRebId)
                .append("name", "oldest-empty-running")
                .append("status", TaskRebalanceStatus.RUNNING)
                .append("isActived", true)
                .append("executeOwner", dbLockConfiguration.getOwner())
                .append("createTime", new Date(System.currentTimeMillis() - 60_000L))
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));
        ObjectId newerRebId = new ObjectId();
        trackRebalanceId(newerRebId);
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", newerRebId)
                .append("name", "newer-running")
                .append("status", TaskRebalanceStatus.RUNNING)
                .append("executeOwner", dbLockConfiguration.getOwner())
                .append("createTime", new Date())
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));

        rebalanceService.scheduleOnce();
        Document oldestAfter = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", oldestRebId)).first();
        Document newerAfter = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", newerRebId)).first();
        assertThat(oldestAfter.getString("status")).isEqualTo(TaskRebalanceStatus.OK);
        assertThat(oldestAfter.containsKey("isActived")).isFalse();
        assertThat(newerAfter.getString("status")).isEqualTo(TaskRebalanceStatus.RUNNING);

        cleanTrackedRebalanceDocs();
        ObjectId badCreatorRebId = new ObjectId();
        trackRebalanceId(badCreatorRebId);
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", badCreatorRebId)
                .append("name", "oldest-bad-creator")
                .append("status", TaskRebalanceStatus.RUNNING)
                .append("isActived", true)
                .append("executeOwner", dbLockConfiguration.getOwner())
                .append("createTime", new Date(System.currentTimeMillis() - 120_000L))
                .append("user_id", "not-a-valid-user-oid")
                .append("customId", admin.getCustomerId()));

        rebalanceService.scheduleOnce();
        Document badRebDoc = mongoTemplate.getCollection(COLL_REBALANCE)
                .find(new Document("_id", badCreatorRebId)).first();
        assertThat(badRebDoc).isNotNull();
        assertThat(badRebDoc.getString("status")).isEqualTo(TaskRebalanceStatus.FAILED);
        assertThat(badRebDoc.containsKey("isActived")).isFalse();

        // 已取消或已易主的 rebalance 不会被旧线程 failScheduledRebalance 覆盖
        cleanTrackedRebalanceDocs();
        ObjectId cancelledRebId = new ObjectId();
        trackRebalanceId(cancelledRebId);
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", cancelledRebId)
                .append("name", "already-cancelled")
                .append("status", TaskRebalanceStatus.CANCELLED)
                .append("executeOwner", "stale-owner")
                .append("createTime", new Date())
                .append("user_id", "bad-user")
                .append("customId", admin.getCustomerId()));

        ObjectId takenOverRebId = new ObjectId();
        trackRebalanceId(takenOverRebId);
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", takenOverRebId)
                .append("name", "taken-over-running")
                .append("status", TaskRebalanceStatus.RUNNING)
                .append("isActived", true)
                .append("executeOwner", "new-owner")
                .append("createTime", new Date())
                .append("user_id", "bad-user")
                .append("customId", admin.getCustomerId()));

        Object targetRebalanceService = AopTestUtils.getUltimateTargetObject(rebalanceService);
        TaskRebalanceDto staleCancelledDto = new TaskRebalanceDto();
        staleCancelledDto.setId(cancelledRebId);
        staleCancelledDto.setExecuteOwner("stale-owner");
        ReflectionTestUtils.invokeMethod(targetRebalanceService, "failScheduledRebalance", staleCancelledDto, "stale-thread", "stale-owner");

        TaskRebalanceDto staleOwnerDto = new TaskRebalanceDto();
        staleOwnerDto.setId(takenOverRebId);
        staleOwnerDto.setExecuteOwner("stale-owner");
        ReflectionTestUtils.invokeMethod(targetRebalanceService, "failScheduledRebalance", staleOwnerDto, "stale-thread", "stale-owner");

        Document cancelledAfter = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", cancelledRebId)).first();
        assertThat(cancelledAfter.getString(TaskRebalanceDto.FIELD_STATUS)).isEqualTo(TaskRebalanceStatus.CANCELLED);
        assertThat(cancelledAfter.getString(TaskRebalanceDto.FIELD_ERROR_MESG)).isNull();

        Document takenOverAfter = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", takenOverRebId)).first();
        assertThat(takenOverAfter.getString(TaskRebalanceDto.FIELD_STATUS)).isEqualTo(TaskRebalanceStatus.RUNNING);
        assertThat(takenOverAfter.getBoolean(TaskRebalanceDto.FIELD_IS_ACTIVED)).isTrue();
        assertThat(takenOverAfter.getString(TaskRebalanceDto.FIELD_EXECUTE_OWNER)).isEqualTo("new-owner");
        assertThat(takenOverAfter.getString(TaskRebalanceDto.FIELD_ERROR_MESG)).isNull();

        // scheduleOnce 查询层必须限定当前 TM owner：库中属于另一 TM owner（即便 user_id 非法）的 RUNNING 记录绝不被捞起或错置 FAILED
        rebalanceService.scheduleOnce();
        Document foreignAfterSchedule = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", takenOverRebId)).first();
        assertThat(foreignAfterSchedule).isNotNull();
        assertThat(foreignAfterSchedule.getString(TaskRebalanceDto.FIELD_STATUS)).isEqualTo(TaskRebalanceStatus.RUNNING);
        assertThat(foreignAfterSchedule.getBoolean(TaskRebalanceDto.FIELD_IS_ACTIVED)).isTrue();
        assertThat(foreignAfterSchedule.getString(TaskRebalanceDto.FIELD_EXECUTE_OWNER)).isEqualTo("new-owner");
        assertThat(foreignAfterSchedule.getString(TaskRebalanceDto.FIELD_ERROR_MESG)).isNull();
    }

    @Test
    @DisplayName("TM-03.6-11: 源任务停止后起动前目标掉线：留源 stop 不改 agentId 不发 start，置 INVALID_AGENT 且中止同批 PENDING")
    void tm036_11_shouldLeaveTaskStoppedOnSourceAndAbortBatchPendingWhenTargetOfflineBeforeStart() throws Exception {
        seed.upsertSetting("Job", "jobHeartTimeout", "6000");
        String srcAgent = "it-03611-src-" + suffix;
        String tgtAgent = "it-03611-tgt-" + suffix;
        seed.seedOnlineWorker(srcAgent, admin);
        ObjectId tgtWorkerId = seed.seedOnlineWorker(tgtAgent, admin);

        ObjectId t1 = seedCdcRunningTask("03611-t1", srcAgent, admin, null);
        ObjectId t2 = seedCdcRunningTask("03611-t2", srcAgent, admin, null);
        ObjectId rebId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        seedJob(rebId.toHexString(), t1.toHexString(), TaskRebalanceJobStatus.PENDING, srcAgent, tgtAgent, admin);
        seedJob(rebId.toHexString(), t2.toHexString(), TaskRebalanceJobStatus.PENDING, srcAgent, tgtAgent, admin);

        try (MinimalEngineClient srcClient = MinimalEngineClient.connect(localPort, srcAgent, admin.getExternalUserId())) {
            srcClient.registerAutoResponder(
                    msg -> msg.contains(t1.toHexString()) && msg.contains("stop"),
                    raw -> {
                        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                                new Document("_id", tgtWorkerId),
                                new Document("$set", new Document("ping_time", System.currentTimeMillis() - 120_000L)));
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", t1),
                                new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                        return null;
                    });

            rebalanceService.execute(rebId.toHexString(), admin);

            Document t1Doc = seed.findTaskDoc(t1);
            assertThat(t1Doc.getString("status")).isEqualTo(TaskDto.STATUS_STOP);
            assertThat(t1Doc.getString("agentId")).isEqualTo(srcAgent);
            assertThat(srcClient.receivedMessages().stream()
                    .noneMatch(m -> m.contains(t1.toHexString()) && m.contains("\"opType\":\"start\""))).isTrue();

            Document job1 = findJobDoc(rebId.toHexString(), t1.toHexString());
            assertThat(job1.getString("status")).isEqualTo(TaskRebalanceJobStatus.INVALID_AGENT);
            assertThat(job1.getString("errorMesg")).contains("left stopped on source agent");

            Document job2 = findJobDoc(rebId.toHexString(), t2.toHexString());
            assertThat(job2.getString("status")).isEqualTo(TaskRebalanceJobStatus.CANCELLED);

            Document rebDoc = mongoTemplate.getCollection(COLL_REBALANCE).find(new Document("_id", rebId)).first();
            assertThat(rebDoc.containsKey("isActived")).isFalse();
        }
    }

    @Test
    @DisplayName("TM-03.6-12: rollbackToSourceAgent 目标停机等待超时仍强行回绑源 agentId，但绝不向源推 start 恢复 running")
    void tm036_12_shouldForceRollbackAgentIdToSourceWithoutRestartingWhenTargetStopWaitFails() throws Exception {
        seed.upsertSetting("Job", "jobHeartTimeout", "1500");
        String srcAgent = "it-03612-src-" + suffix;
        String tgtAgent = "it-03612-tgt-" + suffix;
        seed.seedOnlineWorker(srcAgent, admin);
        seed.seedOnlineWorker(tgtAgent, admin);

        ObjectId taskId = seedCdcRunningTask("03612-rb", tgtAgent, admin, d -> d.append("status", TaskDto.STATUS_WAIT_RUN));
        ObjectId rebId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        seedJob(rebId.toHexString(), taskId.toHexString(), TaskRebalanceJobStatus.STARTING, srcAgent, tgtAgent, admin);

        try (MinimalEngineClient srcClient = MinimalEngineClient.connect(localPort, srcAgent, admin.getExternalUserId());
             MinimalEngineClient tgtClient = MinimalEngineClient.connect(localPort, tgtAgent, admin.getExternalUserId())) {
            rebalanceService.execute(rebId.toHexString(), admin);

            Document taskDoc = seed.findTaskDoc(taskId);
            assertThat(taskDoc.getString("agentId")).isEqualTo(srcAgent);
            assertThat(taskDoc.getString("status")).isNotEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(srcClient.receivedMessages().stream()
                    .noneMatch(m -> m.contains(taskId.toHexString()) && m.contains("start"))).isTrue();

            Document jobDoc = findJobDoc(rebId.toHexString(), taskId.toHexString());
            assertThat(jobDoc.getString("status")).isEqualTo(TaskRebalanceJobStatus.START_TIMEOUT);
            assertThat(jobDoc.getString("errorMesg")).contains("rolled back from target agent");
        }
    }

    @Test
    @DisplayName("TM-03.6-13: 多目标并发上限受控(<=8)且同目标串行；recoverStoppedSource 完整 DAG 恢复源 running 或源移出组不发 start")
    void tm036_13_shouldBoundMultiTargetConcurrencyAndRecoverStoppedSourceWithFullDagOrSkipIfExcluded() throws Exception {
        seed.upsertSetting("Job", "jobHeartTimeout", "6000");
        String srcAgent = "it-03613-src-" + suffix;
        String tgtAgent = "it-03613-tgt-" + suffix;
        seed.seedOnlineWorker(srcAgent, admin);
        seed.seedOnlineWorker(tgtAgent, admin);

        String groupRecoverable = seedAgentGroup("grp-03613-rec-" + suffix, List.of(srcAgent, tgtAgent), admin);
        ObjectId recoverTaskId = seedCdcRunningTask("03613-rec", srcAgent, admin, d -> d
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", groupRecoverable));
        ObjectId rebRecId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        seedJob(rebRecId.toHexString(), recoverTaskId.toHexString(), TaskRebalanceJobStatus.PENDING, srcAgent, tgtAgent, admin);

        try (MinimalEngineClient srcClient = MinimalEngineClient.connect(localPort, srcAgent, admin.getExternalUserId())) {
            srcClient.registerAutoResponder(
                    msg -> msg.contains(recoverTaskId.toHexString()) && msg.contains("stop"),
                    raw -> {
                        mongoTemplate.getCollection(COLL_AGENT_GROUP).updateOne(
                                new Document("groupId", groupRecoverable),
                                new Document("$set", new Document("agentIds", List.of(srcAgent))));
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", recoverTaskId),
                                new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                        return null;
                    });
            srcClient.registerAutoResponder(
                    msg -> msg.contains(recoverTaskId.toHexString()) && msg.contains("start"),
                    raw -> {
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", recoverTaskId),
                                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
                        return null;
                    });

            rebalanceService.execute(rebRecId.toHexString(), admin);

            Document recDoc = seed.findTaskDoc(recoverTaskId);
            assertThat(recDoc.getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(recDoc.getString("agentId")).isEqualTo(srcAgent);
            Document recJob = findJobDoc(rebRecId.toHexString(), recoverTaskId.toHexString());
            assertThat(recJob.getString("status")).isEqualTo(TaskRebalanceJobStatus.INVALID_AGENT);
            assertThat(recJob.getString("errorMesg")).contains("task restored on source agent");
        }

        cleanTrackedRebalanceDocs();
        String groupEmptyAfterStop = seedAgentGroup("grp-03613-excl-" + suffix, List.of(srcAgent, tgtAgent), admin);
        ObjectId excludedTaskId = seedCdcRunningTask("03613-excl", srcAgent, admin, d -> d
                .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", groupEmptyAfterStop));
        ObjectId rebExclId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        seedJob(rebExclId.toHexString(), excludedTaskId.toHexString(), TaskRebalanceJobStatus.PENDING, srcAgent, tgtAgent, admin);

        try (MinimalEngineClient srcClient = MinimalEngineClient.connect(localPort, srcAgent, admin.getExternalUserId())) {
            srcClient.registerAutoResponder(
                    msg -> msg.contains(excludedTaskId.toHexString()) && msg.contains("stop"),
                    raw -> {
                        mongoTemplate.getCollection(COLL_AGENT_GROUP).updateOne(
                                new Document("groupId", groupEmptyAfterStop),
                                new Document("$set", new Document("agentIds", List.of())));
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", excludedTaskId),
                                new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                        return null;
                    });

            rebalanceService.execute(rebExclId.toHexString(), admin);

            assertThat(seed.findTaskDoc(excludedTaskId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
            assertThat(srcClient.receivedMessages().stream()
                    .noneMatch(m -> m.contains(excludedTaskId.toHexString()) && m.contains("\"opType\":\"start\""))).isTrue();
            assertThat(findJobDoc(rebExclId.toHexString(), excludedTaskId.toHexString()).getString("errorMesg"))
                    .contains("source is offline or no longer allowed");
        }

        cleanTrackedRebalanceDocs();
        ObjectId rebConcId = seedActiveRebalance(TaskRebalanceStatus.RUNNING, dbLockConfiguration.getOwner(), admin);
        Set<String> observedTargetThreads = ConcurrentHashMap.newKeySet();
        Map<ObjectId, String> jobIdToTarget = new ConcurrentHashMap<>();
        String sharedTarget = "it-03613-mt-0-" + suffix;
        for (int i = 0; i < 10; i++) {
            String ta = "it-03613-mt-" + i + "-" + suffix;
            seed.seedOnlineWorker(ta, admin);
            ObjectId tid = seedCdcRunningTask("03613-mt-" + i, srcAgent, admin, null);
            ObjectId jid = seedJob(rebConcId.toHexString(), tid.toHexString(), TaskRebalanceJobStatus.PENDING, srcAgent, ta, admin);
            jobIdToTarget.put(jid, ta);
        }
        ObjectId secondSharedTid = seedCdcRunningTask("03613-mt-0b", srcAgent, admin, null);
        ObjectId secondSharedJid = seedJob(rebConcId.toHexString(), secondSharedTid.toHexString(),
                TaskRebalanceJobStatus.PENDING, srcAgent, sharedTarget, admin);
        jobIdToTarget.put(secondSharedJid, sharedTarget);

        AtomicInteger activeGlobal = new AtomicInteger(0);
        AtomicInteger maxGlobal = new AtomicInteger(0);
        Map<String, AtomicInteger> activePerTarget = new ConcurrentHashMap<>();
        AtomicInteger maxSameTarget = new AtomicInteger(0);
        CountDownLatch twoTargetsInCriticalSection = new CountDownLatch(2);
        Set<String> barrierTargets = ConcurrentHashMap.newKeySet();
        AtomicInteger barrierSlots = new AtomicInteger(0);
        Object targetRebSvc = AopTestUtils.getUltimateTargetObject(rebalanceService);
        TaskRebalanceJobService origJobSvc = (TaskRebalanceJobService) ReflectionTestUtils.getField(targetRebSvc, "jobService");
        TaskRebalanceJobService trackingJobSvc = mock(TaskRebalanceJobService.class, delegatesTo(origJobSvc));
        doAnswer(inv -> {
            Query q = inv.getArgument(0);
            Update u = inv.getArgument(1);
            Object res = origJobSvc.update(q, u, inv.getArgument(2));
            Document setDoc = u.getUpdateObject().get("$set", Document.class);
            if (setDoc != null && TaskRebalanceJobStatus.STOPPING.equals(setDoc.getString(TaskRebalanceJobDto.FIELD_STATUS))) {
                Object jidObj = q.getQueryObject().get("_id");
                String ta = jidObj instanceof ObjectId oid ? jobIdToTarget.get(oid) : null;
                if (ta != null) {
                    int g = activeGlobal.incrementAndGet();
                    maxGlobal.accumulateAndGet(g, Math::max);
                    int perT = activePerTarget.computeIfAbsent(ta, k -> new AtomicInteger(0)).incrementAndGet();
                    maxSameTarget.accumulateAndGet(perT, Math::max);
                    if (barrierTargets.add(ta) && barrierSlots.incrementAndGet() <= 2) {
                        twoTargetsInCriticalSection.countDown();
                        twoTargetsInCriticalSection.await(5, TimeUnit.SECONDS);
                    }
                }
            }
            return res;
        }).when(trackingJobSvc).update(any(Query.class), any(Update.class), any(UserDetail.class));
        doAnswer(inv -> {
            ObjectId jid = inv.getArgument(0);
            Update u = inv.getArgument(1);
            Object res = origJobSvc.updateById(jid, u, inv.getArgument(2));
            Document setDoc = u.getUpdateObject().get("$set", Document.class);
            if (setDoc != null && TaskRebalanceJobStatus.OK.equals(setDoc.getString(TaskRebalanceJobDto.FIELD_STATUS))) {
                String ta = jobIdToTarget.get(jid);
                if (ta != null) {
                    activeGlobal.decrementAndGet();
                    activePerTarget.computeIfAbsent(ta, k -> new AtomicInteger(0)).decrementAndGet();
                }
            }
            return res;
        }).when(trackingJobSvc).updateById(any(ObjectId.class), any(Update.class), any(UserDetail.class));

        AtomicBoolean stopResponded = new AtomicBoolean(false);
        ReflectionTestUtils.setField(targetRebSvc, "jobService", trackingJobSvc);
        CompletableFuture<Void> concExec = CompletableFuture.runAsync(
                () -> rebalanceService.execute(rebConcId.toHexString(), admin));
        try {
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(50), () -> {
                for (Thread t : Thread.getAllStackTraces().keySet()) {
                    if (t.getName().startsWith("TaskRebalance-" + rebConcId.toHexString() + "-")) {
                        observedTargetThreads.add(t.getName());
                    }
                }
                for (Document jobDoc : mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                        .find(new Document("rebalanceId", rebConcId.toHexString()))) {
                    ObjectId tid = new ObjectId(jobDoc.getString("taskId"));
                    Document tDoc = seed.findTaskDoc(tid);
                    if (tDoc != null && TaskDto.STATUS_STOPPING.equals(tDoc.getString("status"))) {
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", tid), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                        stopResponded.set(true);
                    } else if (tDoc != null && TaskDto.STATUS_WAIT_RUN.equals(tDoc.getString("status"))) {
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", tid), new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
                    }
                }
                return concExec.isDone();
            }, "10 目标 11 子任务并发重平衡应在 20s 内全部收敛");
            concExec.get(5, TimeUnit.SECONDS);
        } finally {
            concExec.cancel(true);
            ReflectionTestUtils.setField(targetRebSvc, "jobService", origJobSvc);
        }

        assertThat(stopResponded.get()).isTrue();
        assertThat(twoTargetsInCriticalSection.getCount()).isZero();
        assertThat(observedTargetThreads.size()).isLessThanOrEqualTo(8);
        assertThat(maxSameTarget.get()).isEqualTo(1);
        assertThat(maxGlobal.get()).isBetween(2, 8);
        assertThat(mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                .countDocuments(new Document("rebalanceId", rebConcId.toHexString())
                        .append("status", TaskRebalanceJobStatus.OK))).isEqualTo(11L);
    }

    private void attachAutoStopAndStartHandlers(
            MinimalEngineClient srcClient, MinimalEngineClient tgtClient, ObjectId taskId, boolean succeedTargetStart) {
        String hex = taskId.toHexString();
        srcClient.registerAutoResponder(
                msg -> msg.contains(hex) && msg.contains("stop"),
                raw -> {
                    mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                            new Document("_id", taskId), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
                    return null;
                });
        if (succeedTargetStart) {
            tgtClient.registerAutoResponder(
                    msg -> msg.contains(hex) && msg.contains("start"),
                    raw -> {
                        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                                new Document("_id", taskId), new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
                        return null;
                    });
        }
    }

    private void assertInvalidPreview(TaskRebalancePreviewVo preview) {
        BizException ex = assertThrows(BizException.class, () -> rebalanceService.createAndExecute(preview, admin));
        assertThat(ex.getErrorCode()).isEqualTo("task.rebalance.invalidPreview");
    }

    private static void assertCloudDisabled(String responseBody) {
        assertThat(responseBody).contains("task.rebalance.disabled");
    }

    private static void assertInsufficientPerm(String responseBody) {
        assertThat(responseBody).contains("insufficient.permissions");
    }

    private static TaskRebalancePreviewVo buildSingleItemPreview(String taskId, String src, String tgt) {
        TaskRebalancePreviewVo preview = new TaskRebalancePreviewVo();
        TaskRebalancePreviewVo.TaskPreview item = new TaskRebalancePreviewVo.TaskPreview();
        item.setTaskId(taskId);
        item.setTaskName("t-" + taskId);
        item.setType(ParentTaskDto.TYPE_CDC);
        item.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        item.setSourceAgentId(src);
        item.setTargetAgentId(tgt);
        item.setMovable(true);
        item.setChanged(true);
        preview.setTasks(new ArrayList<>(List.of(item)));
        preview.setMoveCount(1);
        return preview;
    }

    private static Map<String, TaskRebalancePreviewVo.TaskPreview> indexByTaskId(TaskRebalancePreviewVo preview) {
        Map<String, TaskRebalancePreviewVo.TaskPreview> map = new HashMap<>();
        for (TaskRebalancePreviewVo.TaskPreview item : preview.getTasks()) {
            map.put(item.getTaskId(), item);
        }
        return map;
    }

    private ObjectId seedCdcRunningTask(
            String prefix, String agentId, UserDetail owner, java.util.function.Consumer<Document> customizer) {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, owner);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, owner);
        ObjectId id = seed.seedMigrateTask(seed.uniqueName(prefix), TaskDto.STATUS_RUNNING, srcConn, tgtConn, List.of("orders"), owner);
        Document set = new Document("type", ParentTaskDto.TYPE_CDC)
                .append("agentId", agentId)
                .append("startTime", new Date(System.currentTimeMillis() - 60_000L));
        if (customizer != null) {
            customizer.accept(set);
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(new Document("_id", id), new Document("$set", set));
        return id;
    }

    private String seedAgentGroup(String name, List<String> agentIds, UserDetail owner) {
        GroupDto req = new GroupDto();
        req.setName(name);
        String groupId = agentGroupService.createGroup(req, owner).getGroupId();
        mongoTemplate.getCollection(COLL_AGENT_GROUP).updateOne(
                new Document("groupId", groupId),
                new Document("$set", new Document("agentIds", agentIds)));
        trackedGroupIds.add(groupId);
        return groupId;
    }

    private ObjectId seedActiveRebalance(String status, String executeOwner, UserDetail owner) {
        ObjectId id = new ObjectId();
        trackRebalanceId(id);
        trackedRebalanceUserIds.add(owner.getUserId());
        mongoTemplate.getCollection(COLL_REBALANCE).insertOne(new Document("_id", id)
                .append("name", "it-reb-" + id.toHexString())
                .append(TaskRebalanceDto.FIELD_STATUS, status)
                .append(TaskRebalanceDto.FIELD_IS_ACTIVED, true)
                .append(TaskRebalanceDto.FIELD_EXECUTE_OWNER, executeOwner)
                .append(TaskRebalanceDto.FIELD_CREATE_TIME, new Date())
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId()));
        return id;
    }

    private ObjectId seedJob(
            String rebalanceId, String taskId, String status, String srcAgent, String tgtAgent, UserDetail owner) {
        ObjectId id = new ObjectId();
        trackedRebalanceJobIds.add(id);
        trackedRebalanceIdHexes.add(rebalanceId);
        trackedRebalanceUserIds.add(owner.getUserId());
        mongoTemplate.getCollection(COLL_REBALANCE_JOB).insertOne(new Document("_id", id)
                .append(TaskRebalanceJobDto.FIELD_REBALANCE_ID, rebalanceId)
                .append(TaskRebalanceJobDto.FIELD_TASK_ID, taskId)
                .append("taskName", "task-" + taskId)
                .append("type", ParentTaskDto.TYPE_CDC)
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append(TaskRebalanceJobDto.FIELD_STATUS, status)
                .append("sourceAgentId", srcAgent)
                .append("targetAgentId", tgtAgent)
                .append("beginAt", new Date())
                .append("createTime", new Date())
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId()));
        return id;
    }

    private void trackRebalanceId(ObjectId id) {
        trackedRebalanceIds.add(id);
        trackedRebalanceIdHexes.add(id.toHexString());
    }

    private Document findJobDoc(String rebalanceId, String taskId) {
        return mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                .find(new Document("rebalanceId", rebalanceId).append("taskId", taskId))
                .first();
    }

    private void cleanTrackedRebalanceDocs() {
        Set<String> allRebHexes = new HashSet<>(trackedRebalanceIdHexes);
        if (!trackedRebalanceUserIds.isEmpty()) {
            for (Document doc : mongoTemplate.getCollection(COLL_REBALANCE)
                    .find(new Document("user_id", new Document("$in", new ArrayList<>(trackedRebalanceUserIds))))) {
                ObjectId oid = doc.getObjectId("_id");
                if (oid != null) {
                    trackedRebalanceIds.add(oid);
                    allRebHexes.add(oid.toHexString());
                }
            }
        }
        if (!trackedRebalanceIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_REBALANCE)
                    .deleteMany(new Document("_id", new Document("$in", new ArrayList<>(trackedRebalanceIds))));
        }
        if (!trackedRebalanceUserIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_REBALANCE)
                    .deleteMany(new Document("user_id", new Document("$in", new ArrayList<>(trackedRebalanceUserIds))));
        }
        if (!trackedRebalanceJobIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                    .deleteMany(new Document("_id", new Document("$in", new ArrayList<>(trackedRebalanceJobIds))));
        }
        if (!allRebHexes.isEmpty()) {
            mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                    .deleteMany(new Document(TaskRebalanceJobDto.FIELD_REBALANCE_ID,
                            new Document("$in", new ArrayList<>(allRebHexes))));
        }
        if (!trackedRebalanceUserIds.isEmpty()) {
            mongoTemplate.getCollection(COLL_REBALANCE_JOB)
                    .deleteMany(new Document("user_id", new Document("$in", new ArrayList<>(trackedRebalanceUserIds))));
        }
        trackedRebalanceIds.clear();
        trackedRebalanceIdHexes.clear();
        trackedRebalanceJobIds.clear();
    }
}
