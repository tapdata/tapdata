package com.tapdata.tm.throttle;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.schedule.TaskRestartSchedule;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.entity.AgentThrottleCapabilityEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleLiveStatusEntity;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.security.KeyPair;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
class TaskThrottleExecutionGuardMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_CAP = "AgentThrottleCapability";
    private static final String COLL_POLICY = "TaskThrottlePolicy";
    private static final String COLL_EVIDENCE = "TaskThrottleStopEvidence";
    private static final String COLL_LOG = "TaskThrottleChangeLog";
    private static final String COLL_LIVE = "TaskThrottleLiveStatus";

    private static final ObjectMapper JSON = new ObjectMapper();

    @Autowired
    private TaskThrottleExecutionGuardService guardService;

    @Autowired
    private TaskThrottlePolicyService policyService;

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private StateMachineService stateMachineService;

    @Autowired
    private UserService userService;

    @Autowired
    private SettingsService settingsService;

    @Autowired
    private MonitoringLogsService monitoringLogsService;

    @Autowired
    private MetadataDefinitionService metadataDefinitionService;

    @Autowired
    private TransformSchemaService transformSchemaService;

    private UserDetail admin;
    private final List<String> trackedTaskIds = new ArrayList<>();
    private final List<String> trackedAgentIds = new ArrayList<>();
    private final List<ObjectId> trackedTaskOids = new ArrayList<>();

    @BeforeEach
    void setUpUser() {
        admin = seed.seedAdminUser("it-tm154-" + UUID.randomUUID().toString().substring(0, 8));
        admin.setAuthType(AuthType.ACCESS_CODE.getValue());
        trackedTaskIds.clear();
        trackedAgentIds.clear();
        trackedTaskOids.clear();
    }

    @AfterEach
    void cleanThrottleCollections() {
        for (String taskId : trackedTaskIds) {
            mongoTemplate.getCollection(COLL_POLICY).deleteMany(new Document("taskId", taskId));
            mongoTemplate.getCollection(COLL_EVIDENCE).deleteMany(new Document("taskId", taskId));
            mongoTemplate.getCollection(COLL_LOG).deleteMany(new Document("taskId", taskId));
            mongoTemplate.getCollection(COLL_LIVE).deleteMany(new Document("_id", taskId));
        }
        for (String agentId : trackedAgentIds) {
            mongoTemplate.getCollection(COLL_CAP).deleteOne(new Document("_id", agentId));
        }
        for (ObjectId oid : trackedTaskOids) {
            mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR).deleteMany(new Document("attrs.id", oid));
        }
    }

    @Test
    @DisplayName("TM-15-04: Ed25519 签名 stop-evidence 验签与 resume-authorize 颁新 runEpoch")
    void tm15_04_shouldVerifyEd25519StopEvidenceAndResumeAuthorizeEpochIssuance() throws Exception {
        String agentA = uniqueAgent("a");
        String agentB = uniqueAgent("b");
        KeyPair kpA = registerAgent(agentA, "sess-a1", "lock-a1", 1001L);
        registerAgent(agentB, "sess-b1", "lock-b1", 1002L);

        ObjectId taskOid = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentA, null);
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");

        TaskDto taskDto = taskService.findById(taskOid, admin);
        TaskThrottleExecutionGuardService.AuthorizationDecision run1 =
                guardService.authorizeStartOrTakeover(taskDto, agentA);
        assertThat(run1.allowed()).isTrue();
        assertThat(run1.runEpoch()).isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid),
                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
        taskDto.setStatus(TaskDto.STATUS_RUNNING);

        // Missing stop evidence blocks takeover with STOP_EVIDENCE_REQUIRED
        TaskThrottleExecutionGuardService.AuthorizationDecision blocked =
                guardService.authorizeStartOrTakeover(taskDto, agentB);
        assertThat(blocked.allowed()).isFalse();
        assertThat(blocked.errorCode()).isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED);

        // Tampered signature rejected
        TaskThrottleStopEvidenceDto tampered = buildSignedStopEvidence(taskId, agentA, 1L, "ev-tamper", kpA);
        tampered.setEvidenceRef("ev-tamper-modified");
        mockMvc.perform(asUser(post("/api/agent-throttle/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(tampered)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED));

        // Valid Ed25519 stop-evidence enables takeover to epoch=2 on agentB
        TaskThrottleStopEvidenceDto validEv = buildSignedStopEvidence(taskId, agentA, 1L, "ev-valid-1", kpA);
        mockMvc.perform(asUser(post("/api/agent-throttle/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(validEv)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.source").value(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP));

        TaskThrottleExecutionGuardService.AuthorizationDecision run2 =
                guardService.authorizeStartOrTakeover(taskDto, agentB);
        assertThat(run2.allowed()).isTrue();
        assertThat(run2.runEpoch()).isEqualTo(2L);

        // Update Task to running on agentB with epoch=2, then resume-authorize advances to epoch=3
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid),
                new Document("$set", new Document("agentId", agentB).append("attrs.throttleRunEpoch", 2L)));
        KeyPair kpB = registerAgentWithNewSession(agentB, "sess-b2", "lock-b2", 2002L);

        long now = System.currentTimeMillis();
        AgentThrottleResumeAuthorizeRequest resumeReq = buildSignedResumeRequest(
                agentB, taskId, 2L, "lock-b2", "sess-b2", now, kpB);
        mockMvc.perform(asUser(post("/api/agent-throttle/resume-authorize")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(resumeReq)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.allowed").value(true))
                .andExpect(jsonPath("$.data.protectedRun").value(true))
                .andExpect(jsonPath("$.data.runEpoch").value(3));
        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class).getLong("throttleRunEpoch")).isEqualTo(3L);
    }

    @Test
    @DisplayName("TM-15-05: 限速防双写保护态故障转移拦截与强停清理未启动 runEpoch")
    void tm15_05_shouldBlockProtectedFailoverWithoutEvidenceAndReleaseUnstartedEpochOnForceStop() {
        String agentA = uniqueAgent("failover-a");
        String agentB = uniqueAgent("failover-b");
        registerAgent(agentA, "sess-fa", "lock-fa", 1001L);
        registerAgent(agentB, "sess-fb", "lock-fb", 1002L);
        seed.seedOnlineWorker(agentB, admin);
        seed.forceBuildProfile("DAAS");

        long stalePing = System.currentTimeMillis() - 600_000L;
        ObjectId protectedRunningId = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentA, doc -> doc.append("pingTime", stalePing));
        createEnabledPolicy(protectedRunningId.toHexString(), "migrate");
        assertThat(guardService.authorizeStartOrTakeover(taskService.findById(protectedRunningId, admin), agentA).runEpoch())
                .isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", protectedRunningId),
                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));

        TaskScheduleService spySchedule = mock(TaskScheduleService.class);
        TaskRestartSchedule restartSchedule = buildIsolatedRestartSchedule(spySchedule, mock(WorkerService.class));
        restartSchedule.engineRestartNeedStartTask();

        assertThat(seed.findTaskDoc(protectedRunningId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        TaskThrottlePolicyEntity gated = guardService.findPolicyByTaskId(protectedRunningId.toHexString());
        assertThat(gated.getStopGateStatus()).isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_WAITING_EVIDENCE);
        verify(spySchedule, never()).scheduling(any(), any(), anyBoolean());

        // Force stop while in WAIT_RUN releases unstarted runEpoch so next start can proceed without stop evidence
        ObjectId waitRunId = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentA, null);
        createEnabledPolicy(waitRunId.toHexString(), "migrate");
        assertThat(guardService.authorizeStartOrTakeover(taskService.findById(waitRunId, admin), agentA).runEpoch())
                .isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", waitRunId),
                new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN)));

        taskService.pause(waitRunId, admin, true);
        assertThat(seed.findTaskDoc(waitRunId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
        TaskThrottlePolicyEntity afterForce = guardService.findPolicyByTaskId(waitRunId.toHexString());
        assertThat(afterForce.isProtectedRunActive()).isFalse();
        assertThat(guardService.authorizeStartOrTakeover(taskService.findById(waitRunId, admin), agentB).allowed()).isTrue();
    }

    @Test
    @DisplayName("TM-15.4-01: v3.3 边界：syncProgress 双源断点逐键更新在切代瞬间产生半份断点（Strict XFAIL）")
    void tm154_01_shouldExposeNonAtomicMultiKeySyncProgressTearOnEpochSwitch() {
        String agentId = uniqueAgent("tear");
        registerAgent(agentId, "sess-tear", "lock-tear", 1001L);

        ObjectId taskOid = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentId, doc -> doc.append("attrs", new Document()
                .append("throttleRunEpoch", 1L)
                .append("throttleProtected", true)
                .append("syncProgress", new Document()
                        .append("src1_tgt", "v1_old")
                        .append("src2_tgt", "v2_old"))));
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        assertThat(guardService.authorizeStartOrTakeover(taskService.findById(taskOid, admin), agentId).runEpoch())
                .isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid),
                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));

        // Wrap real TaskRepository to switch Mongo Task.attrs.throttleRunEpoch 1 -> 2 right after the 1st key update commits
        AtomicInteger updateCount = new AtomicInteger(0);
        TaskRepository interceptedRepo = mock(TaskRepository.class);
        when(interceptedRepo.update(any(Query.class), any(Update.class))).thenAnswer(inv -> {
            Query q = inv.getArgument(0);
            Update u = inv.getArgument(1);
            UpdateResult res = taskRepository.update(q, u);
            if (updateCount.incrementAndGet() == 1) {
                mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                        new Document("_id", taskOid),
                        new Document("$set", new Document("attrs.throttleRunEpoch", 2L)));
            }
            return res;
        });

        TaskServiceImpl realSvcOnInterceptedRepo = new TaskServiceImpl(interceptedRepo);
        TaskController realController = new TaskController();
        ReflectionTestUtils.setField(realController, "taskService", realSvcOnInterceptedRepo);
        ReflectionTestUtils.setField(realController, "taskThrottleExecutionGuardService", guardService);

        // Execute through the real TaskController entry with a 2-key syncProgress payload
        var resp = realController.updateSyncProgress(
                taskId, 1L, agentId, "{\"src1_tgt\":\"v1_new\",\"src2_tgt\":\"v2_new\"}");
        assertThat(resp.getCode()).isEqualTo("ok");

        Document persistedProgress = seed.findTaskDoc(taskOid)
                .get("attrs", Document.class)
                .get("syncProgress", Document.class);
        String k1 = persistedProgress.getString("src1_tgt");
        String k2 = persistedProgress.getString("src2_tgt");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#81/TM-15.4-DEF-01",
                "TaskServiceImpl#updateSyncProgress(L6048-6052) 逐键循环执行多次 updateFirst，切代瞬间产生半份撕裂断点",
                "atomic multi-key syncProgress",
                () -> assertThat(k1.equals("v1_new") == k2.equals("v2_new"))
                        .as("atomic multi-key syncProgress must either commit all keys or none, but got k1=%s, k2=%s", k1, k2)
                        .isTrue()
        );
    }

    @Test
    @DisplayName("TM-15.4-02: v3.3 边界：syncProgress 受保护写零匹配静默返回 ok 假成功（Strict XFAIL + 入口拦截对照）")
    void tm154_02_shouldExposeZeroMatchedProtectedSyncProgressSilentSuccess() throws Exception {
        String agentId = uniqueAgent("zero");
        registerAgent(agentId, "sess-zero", "lock-zero", 1001L);

        ObjectId taskOid = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentId, doc -> doc.append("attrs", new Document()
                .append("throttleRunEpoch", 2L)
                .append("throttleProtected", true)
                .append("syncProgress", new Document("edge1", "v_original"))));
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        assertThat(guardService.authorizeStartOrTakeover(taskService.findById(taskOid, admin), agentId).runEpoch())
                .isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid),
                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));

        // Direct TaskServiceImpl checks: stale epoch, missing attrs.throttleRunEpoch, and non-existent taskId never overwrite
        taskService.updateSyncProgress(taskOid, new Document("edge1", "v_stale"), 1L);
        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_original");

        ObjectId missingEpochTask = seedRunningTask(agentId, doc -> doc.append("attrs", new Document()
                .append("syncProgress", new Document("edge1", "v_keep"))));
        taskService.updateSyncProgress(missingEpochTask, new Document("edge1", "v_overwrite"), 1L);
        assertThat(seed.findTaskDoc(missingEpochTask).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_keep");
        taskService.updateSyncProgress(new ObjectId(), new Document("edge1", "v_ghost"), 1L);

        // Control: when policy has already moved past epoch 1 (policy.currentRunEpoch=2), TaskController rejects epoch=1
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().set("currentRunEpoch", 2L),
                TaskThrottlePolicyEntity.class);
        mockMvc.perform(asUser(post("/api/Task/syncProgress/{taskId}", taskId)
                        .param("runEpoch", "1")
                        .param("agentId", agentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"edge1\":\"v_rejected\"}"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STALE_RUN_EPOCH));

        // TOCTOU window via real POST /api/Task/syncProgress/{taskId}:
        // policy passes validateCheckpointWrite(epoch=1), but Task.attrs.throttleRunEpoch is already 2 -> matchedCount==0
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().set("currentRunEpoch", 1L),
                TaskThrottlePolicyEntity.class);

        String responseBody = mockMvc.perform(asUser(post("/api/Task/syncProgress/{taskId}", taskId)
                        .param("runEpoch", "1")
                        .param("agentId", agentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"edge1\":\"v_toctou\"}"), admin))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        String responseCode = JSON.readTree(responseBody).path("code").asText();

        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_original");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#81/TM-15.4-DEF-02",
                "TaskServiceImpl#updateSyncProgress(L6048-6052) 丢弃 UpdateResult.getMatchedCount()==0 导致受保护断点零匹配仍返 code=ok",
                "zero-matched protected syncProgress must reject with STALE_RUN_EPOCH",
                () -> assertThat(responseCode)
                        .as("zero-matched protected syncProgress must reject with STALE_RUN_EPOCH, not silent ok")
                        .isEqualTo(ThrottleConstants.ERR_STALE_RUN_EPOCH)
        );
    }

    @Test
    @DisplayName("TM-15.4-03: syncProgress runEpoch=null 门控、懒激活 15s 宽限期边界与底层 2 参退化契约")
    void tm154_03_shouldEnforceNullRunEpochGateAndLazyActivation15sGrace() throws Exception {
        String agentId = uniqueAgent("lazy-grace");
        registerAgent(agentId, "sess-lg", "lock-lg", 1001L);

        ObjectId taskOid = seedRunningTask(agentId, doc -> doc.append("attrs", new Document()
                .append("throttleRunEpoch", 1L)
                .append("throttleProtected", true)
                .append("syncProgress", new Document("edge1", "v0"))));
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");

        // Running task policy creation lazy-activates with lazyActivatedAt=now, targetVersion=1, appliedVersion=0
        TaskThrottlePolicyEntity lazyPolicy = guardService.findPolicyByTaskId(taskId);
        assertThat(lazyPolicy.isProtectedRunActive()).isTrue();
        assertThat(lazyPolicy.getLazyActivatedAt()).isGreaterThan(0L);
        assertThat(lazyPolicy.getLazyActivatedTargetVersion()).isEqualTo(1L);
        assertThat(lazyPolicy.getAppliedVersion()).isZero();

        // 1. Within 15s grace window and unmaterialized -> runEpoch=null returns false in guard and writes checkpoint
        assertThat(guardService.validateCheckpointWrite(taskId, null, agentId)).isFalse();
        mockMvc.perform(asUser(post("/api/Task/syncProgress/{taskId}", taskId)
                        .param("agentId", agentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"edge1\":\"v_grace\"}"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"));
        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_grace");

        // 2. Beyond 15,000ms grace window -> rejected with STALE_RUN_EPOCH and zero write
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().set("lazyActivatedAt", System.currentTimeMillis() - TaskThrottleExecutionGuardService.LAZY_ACTIVATE_CHECKPOINT_GRACE_MILLIS - 2_000L),
                TaskThrottlePolicyEntity.class);
        mockMvc.perform(asUser(post("/api/Task/syncProgress/{taskId}", taskId)
                        .param("agentId", agentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"edge1\":\"v_expired\"}"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STALE_RUN_EPOCH));
        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_grace");

        // 3. Within 15s grace window but materialized (appliedVersion >= lazyActivatedTargetVersion) -> rejected immediately
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().set("lazyActivatedAt", System.currentTimeMillis()).set("appliedVersion", 1L),
                TaskThrottlePolicyEntity.class);
        mockMvc.perform(asUser(post("/api/Task/syncProgress/{taskId}", taskId)
                        .param("agentId", agentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"edge1\":\"v_materialized\"}"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STALE_RUN_EPOCH));
        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_grace");

        // 4. Direct TaskServiceImpl#updateSyncProgress(oid, doc, null) delegates to legacy 2-arg method (guard lives in TaskController)
        taskService.updateSyncProgress(taskOid, new Document("edge1", "v_direct_null"), null);
        assertThat(seed.findTaskDoc(taskOid).get("attrs", Document.class)
                .get("syncProgress", Document.class).getString("edge1")).isEqualTo("v_direct_null");
    }

    @Test
    @DisplayName("TM-15.4-04: Agent 能力注册 Web 会话拒收、Ed25519 验签与同会话密钥轮换联动刷新活跃策略公钥")
    void tm154_04_shouldVerifyCapabilityRegistrationAuthEd25519AndKeyRotation() throws Exception {
        String agentId = uniqueAgent("cap");
        KeyPair kp1 = AgentThrottleSignature.generateKeyPair();
        String pub1 = AgentThrottleSignature.encodePublicKey(kp1.getPublic());
        long now = System.currentTimeMillis();

        // 1. Web login sessions (USERNAME_LOGIN / SAML_LOGIN) rejected with NotAuthorized
        for (AuthType webAuth : List.of(AuthType.USERNAME_LOGIN, AuthType.SAML_LOGIN)) {
            UserDetail webUser = seed.seedAdminUser("it-web-" + UUID.randomUUID().toString().substring(0, 6));
            webUser.setAuthType(webAuth.getValue());
            AgentThrottleCapabilities cap = AgentThrottleCapabilities.builder()
                    .agentId(agentId).throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                    .reportedAt(now).publicKey(pub1)
                    .registrationSignature(AgentThrottleSignature.sign(
                            kp1.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, now, pub1)))
                    .build();
            mockMvc.perform(asUser(post("/api/agent-throttle/capabilities")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(JSON.writeValueAsString(cap)), webUser))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.code").value("NotAuthorized"));
        }

        // 2. Blank agentId rejected with UNSUPPORTED_PATH
        mockMvc.perform(asUser(post("/api/agent-throttle/capabilities")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(AgentThrottleCapabilities.builder().agentId("  ").build())), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_UNSUPPORTED_PATH));

        // 3. throttleSupported=true missing publicKey or tampered signature -> STOP_EVIDENCE_UNAUTHORIZED
        mockMvc.perform(asUser(post("/api/agent-throttle/capabilities")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(AgentThrottleCapabilities.builder()
                                .agentId(agentId).throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION).build())), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED));

        mockMvc.perform(asUser(post("/api/agent-throttle/capabilities")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(AgentThrottleCapabilities.builder()
                                .agentId(agentId).throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                                .reportedAt(now).publicKey(pub1).registrationSignature("tampered-sig").build())), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED));

        // 4. Seed active Worker with singletonLock + register kp1 + bind active protected policy to pub1
        seedWorkerWithSession(agentId, "lock-rot-1", 5000L);
        registerAgentWithKey(agentId, kp1, "sess-rot-1", now);
        ObjectId taskOid = seedRunningTask(agentId, null);
        createEnabledPolicy(taskOid.toHexString(), "migrate");
        assertThat(guardService.findPolicyByTaskId(taskOid.toHexString()).getCurrentAgentPublicKey()).isEqualTo(pub1);

        // 5. Same workerSessionLock replacing publicKey without previousKeyRotationSignature -> STOP_EVIDENCE_UNAUTHORIZED
        KeyPair kp2 = AgentThrottleSignature.generateKeyPair();
        String pub2 = AgentThrottleSignature.encodePublicKey(kp2.getPublic());
        AgentThrottleCapabilities hijack = AgentThrottleCapabilities.builder()
                .agentId(agentId).throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(now + 1000L).publicKey(pub2).processSessionId("sess-rot-1")
                .registrationSignature(AgentThrottleSignature.sign(
                        kp2.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, now + 1000L, pub2, "sess-rot-1")))
                .build();
        mockMvc.perform(asUser(post("/api/agent-throttle/capabilities")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(hijack)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED));

        // 6. With valid previousKeyRotationSignature -> updates capability AND refreshes bound active policy publicKey
        hijack.setPreviousKeyRotationSignature(AgentThrottleSignature.sign(
                kp1.getPrivate(), AgentThrottleSignature.keyRotationPayload(agentId, pub1, pub2)));
        mockMvc.perform(asUser(post("/api/agent-throttle/capabilities")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(hijack)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.publicKey").value(pub2));

        assertThat(guardService.findPolicyByTaskId(taskOid.toHexString()).getCurrentAgentPublicKey()).isEqualTo(pub2);
    }

    @Test
    @DisplayName("TM-15.4-05: stop-evidence 字段校验矩阵、STALE 拒收与控制器吞异常兼容契约及缺绑定公钥拒收")
    void tm154_05_shouldVerifyStopEvidenceFieldValidationStaleSwallowAndMissingBoundKey() throws Exception {
        String agentId = uniqueAgent("ev-val");
        KeyPair kp = registerAgent(agentId, "sess-ev", "lock-ev", 1001L);
        ObjectId taskOid = seedRunningTask(agentId, null);
        String taskId = taskOid.toHexString();

        // Field validation matrix -> STOP_EVIDENCE_REQUIRED
        List<TaskThrottleStopEvidenceDto> invalidPayloads = List.of(
                TaskThrottleStopEvidenceDto.builder().oldAgentId(agentId).oldRunEpoch(1L).evidenceRef("r").writeSettled(true).build(),
                TaskThrottleStopEvidenceDto.builder().taskId(taskId).oldRunEpoch(1L).evidenceRef("r").writeSettled(true).build(),
                TaskThrottleStopEvidenceDto.builder().taskId(taskId).oldAgentId(agentId).oldRunEpoch(1L).writeSettled(true).build(),
                TaskThrottleStopEvidenceDto.builder().taskId(taskId).oldAgentId(agentId).oldRunEpoch(0L).evidenceRef("r").writeSettled(true).build(),
                TaskThrottleStopEvidenceDto.builder().taskId(taskId).oldAgentId(agentId).oldRunEpoch(1L).evidenceRef("r").writeSettled(false).build()
        );
        for (TaskThrottleStopEvidenceDto bad : invalidPayloads) {
            BizException ex = assertThrows(BizException.class, () -> guardService.submitStopEvidence(bad, false, admin));
            assertThat(ex.getErrorCode()).isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED);
        }
        BizException manualNoExit = assertThrows(BizException.class, () -> guardService.submitStopEvidence(
                TaskThrottleStopEvidenceDto.builder()
                        .taskId(taskId).oldAgentId(agentId).oldRunEpoch(1L).evidenceRef("m1")
                        .writeSettled(true).processExited(false).build(),
                true, admin));
        assertThat(manualNoExit.getErrorCode()).isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED);

        // No protected policy -> service throws STALE_RUN_EPOCH, while POST /api/agent-throttle/stop-evidence swallows and returns success(null)
        TaskThrottleStopEvidenceDto noPolicyEv = buildSignedStopEvidence(taskId, agentId, 1L, "no-pol", kp);
        BizException noPolEx = assertThrows(BizException.class, () -> guardService.submitStopEvidence(noPolicyEv, false, admin));
        assertThat(noPolEx.getErrorCode()).isEqualTo(ThrottleConstants.ERR_STALE_RUN_EPOCH);

        mockMvc.perform(asUser(post("/api/agent-throttle/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(noPolicyEv)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data").doesNotExist());

        // Existing policy with mismatched epoch or agentId -> service throws STALE_RUN_EPOCH, controller returns success(null)
        createEnabledPolicy(taskId, "migrate");
        TaskThrottleStopEvidenceDto staleEpochEv = buildSignedStopEvidence(taskId, agentId, 99L, "stale-ep", kp);
        assertThat(assertThrows(BizException.class, () -> guardService.submitStopEvidence(staleEpochEv, false, admin)).getErrorCode())
                .isEqualTo(ThrottleConstants.ERR_STALE_RUN_EPOCH);
        mockMvc.perform(asUser(post("/api/agent-throttle/stop-evidence")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(staleEpochEv)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data").doesNotExist());

        TaskThrottleStopEvidenceDto wrongAgentEv = buildSignedStopEvidence(taskId, "other-agent", 1L, "wrong-ag", kp);
        assertThat(assertThrows(BizException.class, () -> guardService.submitStopEvidence(wrongAgentEv, false, admin)).getErrorCode())
                .isEqualTo(ThrottleConstants.ERR_STALE_RUN_EPOCH);

        // Policy missing bound publicKey -> agent path throws STOP_EVIDENCE_UNAUTHORIZED
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().unset("currentAgentPublicKey"),
                TaskThrottlePolicyEntity.class);
        TaskThrottleStopEvidenceDto validOnUnbound = buildSignedStopEvidence(taskId, agentId, 1L, "unbound", kp);
        assertThat(assertThrows(BizException.class, () -> guardService.submitStopEvidence(validOnUnbound, false, admin)).getErrorCode())
                .isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED);
    }

    @Test
    @DisplayName("TM-15.4-06: stop-evidence 异钥/篡改拒签、幂等落库单审计与人工补证权检并清实时状态")
    void tm154_06_shouldVerifyStopEvidenceTamperIdempotencyAndManualOperatorClearLiveStatus() throws Exception {
        String agentId = uniqueAgent("ev-idem");
        KeyPair realKp = registerAgent(agentId, "sess-idem", "lock-idem", 1001L);
        KeyPair wrongKp = AgentThrottleSignature.generateKeyPair();

        ObjectId taskOid = seedRunningTask(agentId, null);
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");

        // Wrong key rejected
        TaskThrottleStopEvidenceDto wrongKeyEv = buildSignedStopEvidence(taskId, agentId, 1L, "ev-wrong-key", wrongKp);
        assertThat(assertThrows(BizException.class, () -> guardService.submitStopEvidence(wrongKeyEv, false, admin)).getErrorCode())
                .isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED);

        // Tampered payload rejected
        TaskThrottleStopEvidenceDto tamperedEv = buildSignedStopEvidence(taskId, agentId, 1L, "ev-tampered", realKp);
        tamperedEv.setProcessExited(!tamperedEv.isProcessExited());
        assertThat(assertThrows(BizException.class, () -> guardService.submitStopEvidence(tamperedEv, false, admin)).getErrorCode())
                .isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED);

        // Duplicate submission of same 4-tuple is idempotent and writes only ONE audit log entry
        TaskThrottleStopEvidenceDto goodEv = buildSignedStopEvidence(taskId, agentId, 1L, "ev-dup-1", realKp);
        TaskThrottleStopEvidenceEntity first = guardService.submitStopEvidence(goodEv, false, admin);
        TaskThrottleStopEvidenceEntity second = guardService.submitStopEvidence(goodEv, false, admin);
        assertThat(second.getId()).isEqualTo(first.getId());
        long logCount = mongoTemplate.count(
                Query.query(Criteria.where("dedupKey").is("STOP:" + taskId + ":1:ev-dup-1")),
                TaskThrottleChangeLogEntity.class);
        assertThat(logCount).isEqualTo(1L);

        // Seed live status doc and verify manual operator endpoint checks task access, enforces processExited=true,
        // forces source=operator_manual, and clears TaskThrottleLiveStatus
        mongoTemplate.save(TaskThrottleLiveStatusEntity.builder()
                .id(taskId)
                .taskId(taskId)
                .throttlingActive(true)
                .lastReceivedAtUtc(System.currentTimeMillis())
                .expireAt(new Date(System.currentTimeMillis() + 60_000L))
                .build());
        assertThat(mongoTemplate.findById(taskId, TaskThrottleLiveStatusEntity.class)).isNotNull();

        MultiTenantAuthFixture.Identity outsider = auth.regularUser("other-tenant-" + UUID.randomUUID().toString().substring(0, 6));
        TaskThrottleStopEvidenceDto manualReq = TaskThrottleStopEvidenceDto.builder()
                .oldAgentId(agentId)
                .oldRunEpoch(1L)
                .evidenceRef("manual-ref-1")
                .source(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP)
                .writeSettled(true)
                .processExited(true)
                .note("operator confirmed stopped")
                .build();

        mockMvc.perform(asUser(post("/api/task-throttle/migrate/{taskId}/stop-evidence", taskId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(manualReq)), outsider.user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.NotFound"));

        TaskThrottleStopEvidenceDto manualMissingExit = TaskThrottleStopEvidenceDto.builder()
                .oldAgentId(agentId).oldRunEpoch(1L).evidenceRef("manual-no-exit")
                .writeSettled(true).processExited(false).build();
        mockMvc.perform(asUser(post("/api/task-throttle/migrate/{taskId}/stop-evidence", taskId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(manualMissingExit)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED));

        mockMvc.perform(asUser(post("/api/task-throttle/migrate/{taskId}/stop-evidence", taskId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(manualReq)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.source").value(TaskThrottleStopEvidenceDto.SOURCE_OPERATOR_MANUAL));

        assertThat(mongoTemplate.findById(taskId, TaskThrottleLiveStatusEntity.class)).isNull();
    }

    @Test
    @DisplayName("TM-15.4-07: authorizeStartOrTakeover 四类兼容性门控与停机证据 CAS 消费审计回填")
    void tm154_07_shouldVerifyAuthorizeStartOrTakeoverCompatibilityGateAndEvidenceConsumption() {
        String agentMissing = uniqueAgent("missing");
        String agentBadMeter = uniqueAgent("bad-meter");
        String agentBadKey = uniqueAgent("bad-key");
        String agentBadKind = uniqueAgent("bad-kind");
        String agentGoodA = uniqueAgent("good-a");
        String agentGoodB = uniqueAgent("good-b");

        KeyPair kpA = registerAgent(agentGoodA, "sess-ga", "lock-ga", 1001L);
        KeyPair kpB = registerAgent(agentGoodB, "sess-gb", "lock-gb", 1002L);
        String pubB = AgentThrottleSignature.encodePublicKey(kpB.getPublic());

        mongoTemplate.save(AgentThrottleCapabilityEntity.builder()
                .agentId(agentBadMeter).throttleSupported(true).meterVersion("legacy-v0")
                .publicKey(pubB).supportedTaskKinds(Set.of("migrate")).build());
        mongoTemplate.save(AgentThrottleCapabilityEntity.builder()
                .agentId(agentBadKey).throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                .publicKey("not-valid-ed25519").supportedTaskKinds(Set.of("migrate")).build());
        mongoTemplate.save(AgentThrottleCapabilityEntity.builder()
                .agentId(agentBadKind).throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                .publicKey(pubB).supportedTaskKinds(Set.of("sync")).build());
        trackedAgentIds.addAll(List.of(agentBadMeter, agentBadKey, agentBadKind));

        ObjectId taskOid = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentGoodA, null);
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        TaskDto taskDto = taskService.findById(taskOid, admin);

        for (String badAgent : List.of(agentMissing, agentBadMeter, agentBadKey, agentBadKind)) {
            TaskThrottleExecutionGuardService.AuthorizationDecision blocked =
                    guardService.authorizeStartOrTakeover(taskDto, badAgent);
            assertThat(blocked.allowed()).as("agent=%s", badAgent).isFalse();
            assertThat(blocked.errorCode()).isEqualTo(ThrottleConstants.ERR_UNSUPPORTED_PATH);
            assertThat(guardService.findPolicyByTaskId(taskId).getStopGateStatus())
                    .isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_WAITING_COMPATIBLE_AGENT);
        }

        TaskThrottleExecutionGuardService.AuthorizationDecision run1 =
                guardService.authorizeStartOrTakeover(taskDto, agentGoodA);
        assertThat(run1.allowed()).isTrue();
        assertThat(run1.runEpoch()).isEqualTo(1L);

        TaskThrottleStopEvidenceEntity ev = guardService.submitStopEvidence(
                buildSignedStopEvidence(taskId, agentGoodA, 1L, "ev-consume-1", kpA), false, admin);
        assertThat(ev.isConsumed()).isFalse();

        TaskThrottleExecutionGuardService.AuthorizationDecision run2 =
                guardService.authorizeStartOrTakeover(taskDto, agentGoodB);
        assertThat(run2.allowed()).isTrue();
        assertThat(run2.runEpoch()).isEqualTo(2L);

        TaskThrottlePolicyEntity afterTakeover = guardService.findPolicyByTaskId(taskId);
        assertThat(afterTakeover.getCurrentRunEpoch()).isEqualTo(2L);
        assertThat(afterTakeover.getCurrentAgentId()).isEqualTo(agentGoodB);
        assertThat(afterTakeover.getCurrentAgentPublicKey()).isEqualTo(pubB);

        TaskThrottleStopEvidenceEntity consumed = mongoTemplate.findById(ev.getId(), TaskThrottleStopEvidenceEntity.class);
        assertThat(consumed).isNotNull();
        assertThat(consumed.isConsumed()).isTrue();
        assertThat(consumed.getConsumedAt()).isGreaterThan(0L);
        assertThat(consumed.getConsumedByRunEpoch()).isEqualTo(2L);
    }

    @Test
    @DisplayName("TM-15.4-08: resume-authorize 时间窗、会话指纹拒绝矩阵与历史未消费停机证据批量清理")
    void tm154_08_shouldVerifyResumeAuthorizeWindowSessionFingerprintsAndHistoricalEvidenceSweep() throws Exception {
        String agentId = uniqueAgent("resume");
        KeyPair kp = registerAgent(agentId, "sess-cur", "lock-cur", 3001L);

        ObjectId taskOid = seedRunningTask(agentId, doc -> doc.append("attrs", new Document("throttleRunEpoch", 2L)));
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().set("currentRunEpoch", 2L).set("protectedRunActive", true).set("currentAgentId", agentId),
                TaskThrottlePolicyEntity.class);

        long now = System.currentTimeMillis();

        // 1. Skew > 300,000ms -> allowed=false, retryable=true
        AgentThrottleResumeAuthorizeRequest skewed = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-cur", "sess-cur", now - 310_000L, kp);
        assertResumeResult(skewed, false, true);

        // 2. Wrong signature -> allowed=false, retryable=false
        AgentThrottleResumeAuthorizeRequest badSig = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-cur", "sess-cur", now, kp);
        badSig.setSignature("invalid-signature");
        assertResumeResult(badSig, false, false);

        // 3. Stale processSessionId -> allowed=false, retryable=false
        AgentThrottleResumeAuthorizeRequest staleSess = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-cur", "sess-old", now, kp);
        assertResumeResult(staleSess, false, false);

        // 4. Mismatched singletonLock -> allowed=false, retryable=false
        AgentThrottleResumeAuthorizeRequest badLock = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-wrong", "sess-cur", now, kp);
        assertResumeResult(badLock, false, false);

        // 5. Stale expectedRunEpoch -> allowed=false, retryable=false
        AgentThrottleResumeAuthorizeRequest staleEpoch = buildSignedResumeRequest(
                agentId, taskId, 1L, "lock-cur", "sess-cur", now, kp);
        assertResumeResult(staleEpoch, false, false);

        // 6. workerSessionLock superseded by newer Worker -> allowed=false, retryable=false
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("process_id", agentId),
                new Document("$set", new Document("singletonLock", "lock-newer")));
        AgentThrottleResumeAuthorizeRequest supersededWorker = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-newer", "sess-cur", now, kp);
        assertResumeResult(supersededWorker, false, false);

        // Restore worker lock, test non-RUNNING task -> allowed=false, retryable=false
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("process_id", agentId),
                new Document("$set", new Document("singletonLock", "lock-cur")));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid),
                new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
        AgentThrottleResumeAuthorizeRequest nonRunning = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-cur", "sess-cur", now, kp);
        assertResumeResult(nonRunning, false, false);

        // Restore task to RUNNING and seed two unconsumed historical stop evidences (epoch 1 & epoch 2)
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid),
                new Document("$set", new Document("status", TaskDto.STATUS_RUNNING)));
        String ev1Id = TaskThrottleStopEvidenceEntity.buildEvidenceId(taskId, agentId, 1L, "hist-1");
        String ev2Id = TaskThrottleStopEvidenceEntity.buildEvidenceId(taskId, agentId, 2L, "hist-2");
        mongoTemplate.insert(TaskThrottleStopEvidenceEntity.builder()
                .id(ev1Id).tenantId(admin.getCustomerId()).taskKind("migrate").taskId(taskId)
                .oldAgentId(agentId).oldRunEpoch(1L).evidenceRef("hist-1")
                .writeSettled(true).processExited(true).consumed(false).build());
        mongoTemplate.insert(TaskThrottleStopEvidenceEntity.builder()
                .id(ev2Id).tenantId(admin.getCustomerId()).taskKind("migrate").taskId(taskId)
                .oldAgentId(agentId).oldRunEpoch(2L).evidenceRef("hist-2")
                .writeSettled(true).processExited(true).consumed(false).build());

        AgentThrottleResumeAuthorizeRequest validResume = buildSignedResumeRequest(
                agentId, taskId, 2L, "lock-cur", "sess-cur", now, kp);
        mockMvc.perform(asUser(post("/api/agent-throttle/resume-authorize")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(validResume)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.allowed").value(true))
                .andExpect(jsonPath("$.data.runEpoch").value(3));

        for (String evId : List.of(ev1Id, ev2Id)) {
            TaskThrottleStopEvidenceEntity ev = mongoTemplate.findById(evId, TaskThrottleStopEvidenceEntity.class);
            assertThat(ev).isNotNull();
            assertThat(ev.isConsumed()).isTrue();
            assertThat(ev.getConsumedByRunEpoch()).isEqualTo(3L);
        }
    }

    @Test
    @DisplayName("TM-15.4-09: 未物化懒激活受保护 epoch 安全释放防永久锁死，物化后严格拦停 WAITING_STOP_EVIDENCE")
    void tm154_09_shouldReleaseUnmaterializedLazyEpochAndBlockOnceMaterialized() {
        String agentId = uniqueAgent("lazy-rel");
        registerAgent(agentId, "sess-lr", "lock-lr", 1001L);

        // Case A: lazyActivatedAt > 0 && appliedVersion < targetVersion (0 < 1)
        ObjectId taskA = seedTaskWithStatus(TaskDto.STATUS_STOP, agentId, null);
        String taskAId = taskA.toHexString();
        createEnabledPolicy(taskAId, "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskAId)),
                new Update()
                        .set("protectedRunActive", true)
                        .set("currentRunEpoch", 1L)
                        .set("currentAgentId", agentId)
                        .set("lazyActivatedAt", System.currentTimeMillis())
                        .set("lazyActivatedTargetVersion", 1L)
                        .set("appliedVersion", 0L),
                TaskThrottlePolicyEntity.class);

        TaskDto dtoA = taskService.findById(taskA, admin);
        TaskThrottleExecutionGuardService.AuthorizationDecision restartA =
                guardService.authorizeStartOrTakeover(dtoA, agentId);
        assertThat(restartA.allowed()).isTrue();
        assertThat(restartA.runEpoch()).isEqualTo(2L);

        // Case B: targetVersion == 0 && appliedVersion <= 0 -> shouldBlockTimeoutReschedule releases protectedRunActive=false
        ObjectId taskB = seedRunningTask(agentId, null);
        String taskBId = taskB.toHexString();
        createEnabledPolicy(taskBId, "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskBId)),
                new Update()
                        .set("protectedRunActive", true)
                        .set("currentRunEpoch", 1L)
                        .set("currentAgentId", agentId)
                        .set("lazyActivatedAt", System.currentTimeMillis())
                        .set("lazyActivatedTargetVersion", 0L)
                        .set("appliedVersion", 0L),
                TaskThrottlePolicyEntity.class);

        TaskDto dtoB = taskService.findById(taskB, admin);
        assertThat(guardService.shouldBlockTimeoutReschedule(dtoB)).isFalse();
        assertThat(guardService.findPolicyByTaskId(taskBId).isProtectedRunActive()).isFalse();

        // Case C: Once appliedVersion >= lazyActivatedTargetVersion (materialized) -> both gates strictly block
        ObjectId taskC = seedTaskWithStatus(TaskDto.STATUS_STOP, agentId, null);
        String taskCId = taskC.toHexString();
        createEnabledPolicy(taskCId, "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskCId)),
                new Update()
                        .set("protectedRunActive", true)
                        .set("currentRunEpoch", 1L)
                        .set("currentAgentId", agentId)
                        .set("lazyActivatedAt", System.currentTimeMillis())
                        .set("lazyActivatedTargetVersion", 1L)
                        .set("appliedVersion", 1L),
                TaskThrottlePolicyEntity.class);

        TaskDto dtoC = taskService.findById(taskC, admin);
        TaskThrottleExecutionGuardService.AuthorizationDecision blockedC =
                guardService.authorizeStartOrTakeover(dtoC, agentId);
        assertThat(blockedC.allowed()).isFalse();
        assertThat(blockedC.errorCode()).isEqualTo(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED);
        assertThat(guardService.shouldBlockTimeoutReschedule(dtoC)).isTrue();
        assertThat(guardService.findPolicyByTaskId(taskCId).getStopGateStatus())
                .isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_WAITING_EVIDENCE);
    }

    @Test
    @DisplayName("TM-15.4-10: buildGuardedRunningTaskThrottleAttrsQuery 防回滚与 validateCheckpointWrite agentId 校验")
    void tm154_10_shouldEnforceGuardedRunningTaskAttrsQueryAndCheckpointAgentIdCheck() {
        String agentId = uniqueAgent("guard-q");
        registerAgent(agentId, "sess-gq", "lock-gq", 1001L);

        ObjectId taskOid = seedRunningTask(agentId, doc -> doc.append("attrs", new Document("throttleRunEpoch", 5L)));

        // Higher existing epoch (5 > maxEpoch 4) -> 0 match
        Query lowerMaxQ = TaskThrottleExecutionGuardService.buildGuardedRunningTaskThrottleAttrsQuery(taskOid, agentId, 4L);
        assertThat(mongoTemplate.count(lowerMaxQ, TmTestData.COLL_TASK)).isZero();

        // Switched agentId -> 0 match
        Query wrongAgentQ = TaskThrottleExecutionGuardService.buildGuardedRunningTaskThrottleAttrsQuery(taskOid, "other-agent", 5L);
        assertThat(mongoTemplate.count(wrongAgentQ, TmTestData.COLL_TASK)).isZero();

        // Exact match on RUNNING + agentId + epoch<=5 -> 1 match
        Query validQ = TaskThrottleExecutionGuardService.buildGuardedRunningTaskThrottleAttrsQuery(taskOid, agentId, 5L);
        assertThat(mongoTemplate.count(validQ, TmTestData.COLL_TASK)).isEqualTo(1L);

        // Status left RUNNING/WAIT_RUN (e.g. stop) -> 0 match
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskOid), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
        assertThat(mongoTemplate.count(validQ, TmTestData.COLL_TASK)).isZero();

        // validateCheckpointWrite rejects mismatched agentId even with matching runEpoch
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new Update().set("protectedRunActive", true).set("currentRunEpoch", 5L).set("currentAgentId", agentId),
                TaskThrottlePolicyEntity.class);

        BizException mismatchAgentEx = assertThrows(BizException.class,
                () -> guardService.validateCheckpointWrite(taskId, 5L, "agent-impostor"));
        assertThat(mismatchAgentEx.getErrorCode()).isEqualTo(ThrottleConstants.ERR_STALE_RUN_EPOCH);
        assertThat(guardService.validateCheckpointWrite(taskId, 5L, agentId)).isTrue();
    }

    @Test
    @DisplayName("TM-15.4-11: 双并发线程真 Mongo CAS 抢占同一 oldRunEpoch 互斥与 restampDeltaSeqIfOvertaken 重戳")
    void tm154_11_shouldAllowOnlyOneWinnerOnConcurrentMongoCasTakeoverAndRestampDeltaSeq() throws Exception {
        String agentA = uniqueAgent("cas-a");
        String agentB = uniqueAgent("cas-b");
        String agentC = uniqueAgent("cas-c");
        KeyPair kpA = registerAgent(agentA, "sess-ca", "lock-ca", 1001L);
        registerAgent(agentB, "sess-cb", "lock-cb", 1002L);
        registerAgent(agentC, "sess-cc", "lock-cc", 1003L);

        ObjectId taskOid = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentA, null);
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        TaskDto taskDto = taskService.findById(taskOid, admin);
        assertThat(guardService.authorizeStartOrTakeover(taskDto, agentA).runEpoch()).isEqualTo(1L);

        guardService.submitStopEvidence(buildSignedStopEvidence(taskId, agentA, 1L, "ev-cas-1", kpA), false, admin);

        CyclicBarrier barrier = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<TaskThrottleExecutionGuardService.AuthorizationDecision> f1 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return guardService.authorizeStartOrTakeover(taskDto, agentB);
            });
            Future<TaskThrottleExecutionGuardService.AuthorizationDecision> f2 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return guardService.authorizeStartOrTakeover(taskDto, agentC);
            });

            List<TaskThrottleExecutionGuardService.AuthorizationDecision> decisions =
                    List.of(f1.get(10, TimeUnit.SECONDS), f2.get(10, TimeUnit.SECONDS));
            long allowedCount = decisions.stream().filter(TaskThrottleExecutionGuardService.AuthorizationDecision::allowed).count();
            long staleCount = decisions.stream()
                    .filter(d -> !d.allowed() && ThrottleConstants.ERR_STALE_RUN_EPOCH.equals(d.errorCode()))
                    .count();
            assertThat(allowedCount).isEqualTo(1L);
            assertThat(staleCount).isEqualTo(1L);
            assertThat(guardService.findPolicyByTaskId(taskId).getCurrentRunEpoch()).isEqualTo(2L);
        } finally {
            pool.shutdownNow();
        }

        // Verify restampDeltaSeqIfOvertaken on real MongoDB when global sequence overtakes allocatedSeq
        TaskThrottlePolicyEntity policy = guardService.findPolicyByTaskId(taskId);
        long allocatedSeq = policy.getDeltaSeq();
        long overtakenSeq = TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(mongoTemplate);
        assertThat(overtakenSeq).isGreaterThan(allocatedSeq);

        TaskThrottleExecutionGuardService.restampDeltaSeqIfOvertaken(mongoTemplate, policy.getId(), allocatedSeq);
        TaskThrottlePolicyEntity restamped = guardService.findPolicyByTaskId(taskId);
        assertThat(restamped.getDeltaSeq()).isGreaterThan(overtakenSeq);
        TaskThrottleSequenceEntity seqDoc = mongoTemplate.findById(
                TaskThrottleSequenceEntity.KEY_DELTA_SEQ, TaskThrottleSequenceEntity.class);
        assertThat(seqDoc).isNotNull();
        assertThat(restamped.getDeltaSeq()).isEqualTo(seqDoc.getSeq());
    }

    @Test
    @DisplayName("TM-15.4-12: TaskRestartSchedule WAIT_RUN 超时释放 epoch 与云版 restartInCloud 失败/零匹配回滚释放")
    void tm154_12_shouldReleaseEpochOnWaitRunTimeoutAndCloudRestartFailureOrGuardUnsetMismatch() throws Exception {
        String agentId = uniqueAgent("sched-rel");
        registerAgent(agentId, "sess-sr", "lock-sr", 1001L);
        seed.forceBuildProfile("DAAS");

        // 1. waitRunTask timeout -> OVERTIME succeeds -> releaseUnstartedEpochIfPresent sets protectedRunActive=false
        ObjectId waitRunId = seedTaskWithStatus(TaskDto.STATUS_WAIT_START, agentId, doc -> doc
                .append("scheduledTime", new Date(System.currentTimeMillis() - 600_000L)));
        createEnabledPolicy(waitRunId.toHexString(), "migrate");
        assertThat(guardService.authorizeStartOrTakeover(taskService.findById(waitRunId, admin), agentId).runEpoch())
                .isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", waitRunId),
                new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN)));

        TaskScheduleService spySchedule = mock(TaskScheduleService.class);
        TaskRestartSchedule restartSchedule = buildIsolatedRestartSchedule(spySchedule, mock(WorkerService.class));
        restartSchedule.waitRunTask();

        assertThat(seed.findTaskDoc(waitRunId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        assertThat(guardService.findPolicyByTaskId(waitRunId.toHexString()).isProtectedRunActive()).isFalse();

        // 2. Cloud restartInCloud: guarded update matchedCount==0 -> releases newly authorized epoch and skips sendStartMsg
        WorkerService onlineWorkerSvc = mock(WorkerService.class);
        when(onlineWorkerSvc.checkUsedAgent(anyString(), any(UserDetail.class))).thenReturn("online");
        TaskScheduleService cloudSchedule = mock(TaskScheduleService.class);
        when(cloudSchedule.rejectUnknownNodes(any(), any())).thenReturn(false);
        TaskRestartSchedule cloudRestart = buildIsolatedRestartSchedule(cloudSchedule, onlineWorkerSvc);
        Method restartInCloud = TaskRestartSchedule.class.getDeclaredMethod(
                "restartInCloud", boolean.class, TaskDto.class, UserDetail.class);
        restartInCloud.setAccessible(true);

        ObjectId zeroMatchId = seedTaskWithStatus(TaskDto.STATUS_STOP, agentId, null);
        createEnabledPolicy(zeroMatchId.toHexString(), "migrate");
        TaskDto zeroMatchDto = taskService.findById(zeroMatchId, admin);
        zeroMatchDto.setStatus(TaskDto.STATUS_RUNNING); // in-memory thinks RUNNING while DB is STOP -> guarded update matchedCount==0
        boolean handledZero = (boolean) restartInCloud.invoke(cloudRestart, true, zeroMatchDto, admin);
        assertThat(handledZero).isTrue();
        assertThat(guardService.findPolicyByTaskId(zeroMatchId.toHexString()).isProtectedRunActive()).isFalse();
        verify(cloudSchedule, never()).sendStartMsg(zeroMatchId.toHexString(), agentId, admin);

        // 3. Cloud restartInCloud: sendStartMsg throws RuntimeException -> releases newly authorized epoch
        ObjectId sendFailId = seedRunningTask(agentId, null);
        createEnabledPolicy(sendFailId.toHexString(), "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(sendFailId.toHexString())),
                new Update().set("protectedRunActive", false).set("currentRunEpoch", 0L),
                TaskThrottlePolicyEntity.class);
        doThrow(new RuntimeException("ws pipe broken"))
                .when(cloudSchedule).sendStartMsg(sendFailId.toHexString(), agentId, admin);
        TaskDto sendFailDto = taskService.findById(sendFailId, admin);
        assertThrows(Exception.class, () -> restartInCloud.invoke(cloudRestart, true, sendFailDto, admin));
        assertThat(guardService.findPolicyByTaskId(sendFailId.toHexString()).isProtectedRunActive()).isFalse();

        // 4. Unprotected run with leftover attrs.throttle* where guarded unset matchedCount==0 -> skips sendStartMsg
        ObjectId unsetMismatchId = seedRunningTask(agentId, doc -> doc.append("attrs", new Document()
                .append("throttleRunEpoch", 9L)
                .append("throttleProtected", true)));
        TaskDto staleSnapshot = taskService.findById(unsetMismatchId, admin);
        staleSnapshot.setAttrs(new HashMap<>(Map.of("throttleRunEpoch", 2L, "throttleProtected", true)));
        TaskScheduleService unsetCheckSchedule = mock(TaskScheduleService.class);
        when(unsetCheckSchedule.rejectUnknownNodes(any(), any())).thenReturn(false);
        TaskRestartSchedule unsetRestart = buildIsolatedRestartSchedule(unsetCheckSchedule, onlineWorkerSvc);
        boolean handledUnset = (boolean) restartInCloud.invoke(unsetRestart, true, staleSnapshot, admin);
        assertThat(handledUnset).isTrue();
        verify(unsetCheckSchedule, never()).sendStartMsg(unsetMismatchId.toHexString(), agentId, admin);
        assertThat(seed.findTaskDoc(unsetMismatchId).get("attrs", Document.class).getLong("throttleRunEpoch")).isEqualTo(9L);
    }

    @Test
    @DisplayName("TM-15.4-13: resume-authorize 写 attrs 零匹配回滚释放 epoch 防死锁与引擎失联跳过改派联动")
    void tm154_13_shouldRollbackResumeEpochOnZeroMatchedAttrsAndBlockEngineRestartWithoutEvidence() {
        String agentId = uniqueAgent("resume-rb");
        KeyPair kp = registerAgent(agentId, "sess-rb", "lock-rb", 4001L);

        ObjectId taskOid = seedRunningTask(agentId, doc -> doc
                .append("pingTime", System.currentTimeMillis() - 600_000L)
                .append("attrs", new Document("throttleRunEpoch", 1L)));
        String taskId = taskOid.toHexString();
        createEnabledPolicy(taskId, "migrate");
        assertThat(guardService.findPolicyByTaskId(taskId).getCurrentRunEpoch()).isEqualTo(1L);

        // 1. Intercept TaskService#update during resume-authorize so Mongo Task becomes STOP right before attrs update runs
        TaskServiceImpl interceptingTaskSvc = mock(TaskServiceImpl.class);
        when(interceptingTaskSvc.checkExistById(taskOid, admin)).thenAnswer(inv -> taskService.checkExistById(taskOid, admin));
        when(interceptingTaskSvc.update(any(Query.class), any(Update.class))).thenAnswer(inv -> {
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", taskOid), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
            return taskService.update((Query) inv.getArgument(0), (Update) inv.getArgument(1));
        });

        TaskThrottleExecutionGuardService isolatedGuard =
                new TaskThrottleExecutionGuardService(mongoTemplate, Clock.systemUTC());
        isolatedGuard.setTaskService(interceptingTaskSvc);

        long now = System.currentTimeMillis();
        AgentThrottleResumeAuthorizeRequest req = buildSignedResumeRequest(
                agentId, taskId, 1L, "lock-rb", "sess-rb", now, kp);
        AgentThrottleResumeAuthorizeResponse resp = isolatedGuard.authorizeEngineStartupResume(req, admin);

        assertThat(resp.isAllowed()).isFalse();
        assertThat(resp.isRetryable()).isFalse();
        TaskThrottlePolicyEntity afterRollback = guardService.findPolicyByTaskId(taskId);
        assertThat(afterRollback.getCurrentRunEpoch()).isEqualTo(2L);
        assertThat(afterRollback.isProtectedRunActive()).isFalse();
        assertThat(afterRollback.getStopGateStatus()).isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_NONE);

        // 2. Re-activate protected run on stale-ping RUNNING task without stop evidence -> engineRestartNeedStartTask skips OVERTIME
        ObjectId staleTaskOid = seedRunningTask(agentId, doc -> doc.append("pingTime", System.currentTimeMillis() - 600_000L));
        createEnabledPolicy(staleTaskOid.toHexString(), "migrate");
        mongoTemplate.updateFirst(
                Query.query(Criteria.where("taskId").is(staleTaskOid.toHexString())),
                new Update().set("appliedVersion", 1L),
                TaskThrottlePolicyEntity.class);
        seed.forceBuildProfile("DAAS");
        seed.seedOnlineWorker(agentId, admin);

        TaskScheduleService spySchedule = mock(TaskScheduleService.class);
        TaskRestartSchedule restartSchedule = buildIsolatedRestartSchedule(spySchedule, mock(WorkerService.class));
        restartSchedule.engineRestartNeedStartTask();

        assertThat(seed.findTaskDoc(staleTaskOid).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(guardService.findPolicyByTaskId(staleTaskOid.toHexString()).getStopGateStatus())
                .isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_WAITING_EVIDENCE);
        verify(spySchedule, never()).scheduling(any(), any(), anyBoolean());
    }

    private void assertResumeResult(AgentThrottleResumeAuthorizeRequest req, boolean expectedAllowed, boolean expectedRetryable) throws Exception {
        mockMvc.perform(asUser(post("/api/agent-throttle/resume-authorize")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsString(req)), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.allowed").value(expectedAllowed))
                .andExpect(jsonPath("$.data.retryable").value(expectedRetryable));
    }

    private TaskRestartSchedule buildIsolatedRestartSchedule(TaskScheduleService scheduleSvc, WorkerService workerSvc) {
        TaskRestartSchedule schedule = new TaskRestartSchedule();
        schedule.setTaskService(taskService);
        schedule.setTaskScheduleService(scheduleSvc);
        schedule.setUserService(userService);
        schedule.setSettingsService(settingsService);
        schedule.setWorkerService(workerSvc);
        schedule.setMonitoringLogsService(monitoringLogsService);
        schedule.setStateMachineService(stateMachineService);
        schedule.setTransformSchema(transformSchemaService);
        schedule.setMetadataDefinitionService(metadataDefinitionService);
        schedule.setTaskThrottleExecutionGuardService(guardService);
        return schedule;
    }

    private void createEnabledPolicy(String taskId, String kind) {
        trackedTaskIds.add(taskId);
        policyService.updatePolicy(kind, taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), admin);
    }

    private ObjectId seedRunningTask(String agentId, java.util.function.Consumer<Document> customizer) {
        return seedTaskWithStatus(TaskDto.STATUS_RUNNING, agentId, customizer);
    }

    private ObjectId seedTaskWithStatus(String status, String agentId, java.util.function.Consumer<Document> customizer) {
        Document doc = new Document()
                .append("name", seed.uniqueName("tm154-" + status))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", "initial_sync+cdc")
                .append("status", status)
                .append("agentId", agentId)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername());
        if (customizer != null) {
            customizer.accept(doc);
        }
        ObjectId oid = seed.seedTask(doc);
        trackedTaskOids.add(oid);
        trackedTaskIds.add(oid.toHexString());
        return oid;
    }

    private String uniqueAgent(String tag) {
        String id = "it-tm154-" + tag + "-" + UUID.randomUUID().toString().substring(0, 8);
        trackedAgentIds.add(id);
        return id;
    }

    private KeyPair registerAgent(String agentId, String processSessionId, String singletonLock, long startTime) {
        seedWorkerWithSession(agentId, singletonLock, startTime);
        KeyPair kp = AgentThrottleSignature.generateKeyPair();
        registerAgentWithKey(agentId, kp, processSessionId, System.currentTimeMillis());
        return kp;
    }

    private KeyPair registerAgentWithNewSession(String agentId, String processSessionId, String singletonLock, long startTime) {
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("process_id", agentId),
                new Document("$set", new Document("singletonLock", singletonLock).append("startTime", startTime)));
        KeyPair kp = AgentThrottleSignature.generateKeyPair();
        registerAgentWithKey(agentId, kp, processSessionId, System.currentTimeMillis());
        return kp;
    }

    private void registerAgentWithKey(String agentId, KeyPair kp, String processSessionId, long now) {
        String pub = AgentThrottleSignature.encodePublicKey(kp.getPublic());
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(now)
                .publicKey(pub)
                .processSessionId(processSessionId)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, now, pub, processSessionId)))
                .build(), admin);
    }

    private void seedWorkerWithSession(String agentId, String singletonLock, long startTime) {
        ObjectId id = seed.seedOnlineWorker(agentId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("singletonLock", singletonLock).append("startTime", startTime)));
    }

    private static TaskThrottleStopEvidenceDto buildSignedStopEvidence(
            String taskId, String oldAgentId, long oldRunEpoch, String ref, KeyPair kp) {
        TaskThrottleStopEvidenceDto dto = TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId(oldAgentId)
                .oldRunEpoch(oldRunEpoch)
                .evidenceRef(ref)
                .observedAt(System.currentTimeMillis())
                .writeSettled(true)
                .processExited(false)
                .build();
        dto.setAgentSignature(AgentThrottleSignature.sign(
                kp.getPrivate(), AgentThrottleSignature.stopEvidencePayload(dto)));
        return dto;
    }

    private static AgentThrottleResumeAuthorizeRequest buildSignedResumeRequest(
            String agentId,
            String taskId,
            long expectedRunEpoch,
            String singletonLock,
            String processSessionId,
            long requestedAt,
            KeyPair kp) {
        String sig = AgentThrottleSignature.sign(
                kp.getPrivate(),
                AgentThrottleSignature.resumeAuthorizePayload(
                        agentId, taskId, expectedRunEpoch, singletonLock, processSessionId, requestedAt));
        return AgentThrottleResumeAuthorizeRequest.builder()
                .agentId(agentId)
                .taskId(taskId)
                .expectedRunEpoch(expectedRunEpoch)
                .singletonLock(singletonLock)
                .processSessionId(processSessionId)
                .requestedAt(requestedAt)
                .signature(sig)
                .build();
    }
}
