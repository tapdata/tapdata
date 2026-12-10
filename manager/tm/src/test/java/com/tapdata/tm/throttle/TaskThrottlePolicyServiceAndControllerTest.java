package com.tapdata.tm.throttle;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.service.ModuleAccess;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.controller.TaskThrottleController;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyView;
import com.tapdata.tm.throttle.dto.TaskThrottleVersionConflictException;
import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.throttle.service.TaskThrottleSampleConfigService;
import com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService;
import com.tapdata.tm.utils.MongoUtils;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskThrottlePolicyServiceAndControllerTest {

    private InMemoryMongoOperations mongo;
    private TaskThrottlePolicyService policyService;
    private TaskThrottleExecutionGuardService guardService;
    private TaskThrottleSampleConfigService sampleConfigService;
    private TaskThrottleTelemetryAndRankingService telemetryService;
    private TaskThrottleController controller;
    private TaskServiceImpl taskService;
    private UserDetail user;
    private ObjectId taskOid;

    @BeforeEach
    void setUp() {
        mongo = new InMemoryMongoOperations();
        Clock clock = Clock.fixed(Instant.ofEpochMilli(1_700_000_000_000L), ZoneOffset.UTC);
        policyService = new TaskThrottlePolicyService(mongo.ops(), clock);
        guardService = new TaskThrottleExecutionGuardService(mongo.ops(), clock);
        sampleConfigService = new TaskThrottleSampleConfigService(mongo.ops(), clock);
        telemetryService = new TaskThrottleTelemetryAndRankingService(mongo.ops(), sampleConfigService, clock);
        taskService = mock(TaskServiceImpl.class);

        policyService.setTaskService(taskService);
        policyService.setExecutionGuardService(guardService);
        policyService.setTelemetryAndRankingService(telemetryService);
        policyService.setSampleConfigService(sampleConfigService);

        user = mock(UserDetail.class);
        when(user.getCustomerId()).thenReturn("tenant-1");
        when(user.getUserId()).thenReturn("user-1");
        when(user.getUsername()).thenReturn("alice");

        taskOid = MongoUtils.toObjectId("65f000000000000000000001");
        TaskDto syncTask = buildTask(taskOid, "sync", "initial_sync+cdc", null);
        when(taskService.checkExistById(eq(taskOid), eq(user))).thenReturn(syncTask);

        controller = new TaskThrottleController(policyService, guardService, telemetryService, sampleConfigService) {
            @Override
            protected UserDetail currentUser() {
                return user;
            }
        };
    }

    @Test
    void supportsSyncMigrateLogCollectorAndRejectsUnsupportedKindsAndPaths() {
        assertEquals("sync", policyService.normalizeAndValidateKind("sync"));
        assertEquals("migrate", policyService.normalizeAndValidateKind("migrate"));
        assertEquals("logCollector", policyService.normalizeAndValidateKind("log_collector"));
        assertEquals("logCollector", policyService.normalizeAndValidateKind("logCollector"));

        for (String badKind : List.of("testRun", "mem_cache", "shareCache")) {
            BizException ex = assertThrows(BizException.class, () -> policyService.normalizeAndValidateKind(badKind));
            assertEquals(ThrottleConstants.ERR_UNSUPPORTED_TASK_KIND, ex.getErrorCode());
        }

        ObjectId crossJvmOid = MongoUtils.toObjectId("65f000000000000000000002");
        TaskDto crossJvmTask = buildTask(crossJvmOid, "sync", "initial_sync+cdc", Map.of("crossJvm", true));
        when(taskService.checkExistById(eq(crossJvmOid), eq(user))).thenReturn(crossJvmTask);

        BizException pathEx = assertThrows(BizException.class,
                () -> policyService.getPolicyView("sync", crossJvmOid.toHexString(), user));
        assertEquals(ThrottleConstants.ERR_UNSUPPORTED_PATH, pathEx.getErrorCode());
    }

    @Test
    void enforcesTaskModeAndRateBoundariesAndNeverFabricatesAppliedPhases() {
        String taskId = taskOid.toHexString();
        TaskThrottlePolicyView emptyView = controller.getPolicy("sync", taskId).getData();
        assertEquals(0L, emptyView.getDesiredVersion());
        assertEquals(0L, emptyView.getAppliedVersion());
        assertNull(emptyView.getAppliedPhases());

        // initial_sync cannot enable CDC phase
        TaskDto initialOnly = buildTask(taskOid, "sync", "initial_sync", null);
        when(taskService.checkExistById(eq(taskOid), eq(user))).thenReturn(initialOnly);
        BizException cdcOnInitial = assertThrows(BizException.class,
                () -> controller.updatePolicy("sync", taskId, updateReq(0L, Map.of(
                        ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))));
        assertEquals(ThrottleConstants.ERR_INVALID_RATE, cdcOnInitial.getErrorCode());

        // cdc-only cannot enable FULL phase
        TaskDto cdcOnly = buildTask(taskOid, "sync", "cdc", null);
        when(taskService.checkExistById(eq(taskOid), eq(user))).thenReturn(cdcOnly);
        BizException fullOnCdc = assertThrows(BizException.class,
                () -> controller.updatePolicy("sync", taskId, updateReq(0L, Map.of(
                        ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(10_000L).build()))));
        assertEquals(ThrottleConstants.ERR_INVALID_RATE, fullOnCdc.getErrorCode());

        // restore dual mode and check out-of-range / empty limits
        when(taskService.checkExistById(eq(taskOid), eq(user))).thenReturn(buildTask(taskOid, "sync", "initial_sync+cdc", null));
        assertEquals(ThrottleConstants.ERR_INVALID_RATE, assertThrows(BizException.class,
                () -> controller.updatePolicy("sync", taskId, updateReq(0L, Map.of(
                        ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(999L).build()))))
                .getErrorCode());
        assertEquals(ThrottleConstants.ERR_INVALID_RATE, assertThrows(BizException.class,
                () -> controller.updatePolicy("sync", taskId, updateReq(0L, Map.of(
                        ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).build()))))
                .getErrorCode());
    }

    @Test
    void casUpdateReturns409OnVersionConflictAndFlushesAuditOutboxIdempotently() {
        String taskId = taskOid.toHexString();
        Map<ThrottlePhase, ThrottlePhaseLimit> v1Phases = Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(5_000_000L).eventsPerSec(2_000L).build());

        ResponseEntity<ResponseMessage<Object>> createdResp = controller.updatePolicy("sync", taskId, updateReq(0L, v1Phases));
        assertEquals(HttpStatus.OK, createdResp.getStatusCode());
        TaskThrottlePolicyView createdView = (TaskThrottlePolicyView) createdResp.getBody().getData();
        assertEquals(1L, createdView.getDesiredVersion());
        assertNull(createdView.getAppliedPhases());

        // Audit outbox should have flushed into ChangeLog and drained from policy document
        List<TaskThrottleChangeLogEntity> changes = controller.listChanges("sync", taskId, 0, 50).getData();
        assertEquals(1, changes.size());
        assertEquals(TaskThrottleChangeLogEntity.EVENT_POLICY_CHANGE, changes.get(0).getEventType());
        assertEquals(1L, changes.get(0).getPolicyVersion());
        TaskThrottlePolicyEntity storedAfterFlush = mongo.ops().findOne(new Query(), TaskThrottlePolicyEntity.class);
        assertNotNull(storedAfterFlush);
        assertTrue(storedAfterFlush.getPendingAuditOutbox() == null || storedAfterFlush.getPendingAuditOutbox().isEmpty());

        // Stale expectedVersion=0L must trigger HTTP 409 Conflict with latestView
        ResponseEntity<ResponseMessage<Object>> conflictResp = controller.updatePolicy("sync", taskId, updateReq(0L, v1Phases));
        assertEquals(HttpStatus.CONFLICT, conflictResp.getStatusCode());
        assertEquals(ThrottleConstants.ERR_VERSION_CONFLICT, conflictResp.getBody().getCode());
        @SuppressWarnings("unchecked")
        Map<String, Object> conflictData = (Map<String, Object>) conflictResp.getBody().getData();
        assertEquals(1L, conflictData.get("latestVersion"));
        TaskThrottlePolicyView latestView = (TaskThrottlePolicyView) conflictData.get("latestView");
        assertEquals(1L, latestView.getDesiredVersion());

        // Direct service CAS conflict check
        assertThrows(TaskThrottleVersionConflictException.class,
                () -> policyService.updatePolicy("sync", taskId, updateReq(99L, v1Phases), user));
    }

    @Test
    void rejectsPolicyWriteWhenAuditOutboxReachesSafetyCap() {
        String taskId = taskOid.toHexString();
        mongo.setFailChangeLogInserts(true);

        // Pre-seed a policy whose pendingAuditOutbox already reached MAX_OUTBOX_CAPACITY
        List<TaskThrottlePolicyEntity.AuditOutboxEntry> fullOutbox = new ArrayList<>();
        for (int i = 0; i < TaskThrottlePolicyEntity.MAX_OUTBOX_CAPACITY; i++) {
            fullOutbox.add(TaskThrottlePolicyEntity.AuditOutboxEntry.builder()
                    .entryId("e-" + i)
                    .dedupKey("CHANGE:tenant-1:sync:" + taskId + ":" + (i + 1))
                    .eventType(TaskThrottleChangeLogEntity.EVENT_POLICY_CHANGE)
                    .afterDesiredVersion(i + 1L)
                    .occurredAt(1_700_000_000_000L + i)
                    .build());
        }
        String taskKey = TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", taskId);
        mongo.seedRawDocument(TaskThrottlePolicyEntity.class, TaskThrottlePolicyEntity.builder()
                .id(taskKey)
                .tenantId("tenant-1")
                .taskKind("sync")
                .taskId(taskId)
                .desiredVersion(1L)
                .pendingAuditOutbox(fullOutbox)
                .build());

        BizException ex = assertThrows(BizException.class, () -> policyService.updatePolicy(
                "sync", taskId,
                updateReq(1L, Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10L).build())),
                user));
        assertEquals(TaskThrottlePolicyService.ERR_AUDIT_OUTBOX_FULL, ex.getErrorCode());

        // Recovery: allow ChangeLog inserts again, next update drains outbox and succeeds
        mongo.setFailChangeLogInserts(false);
        TaskThrottlePolicyView recovered = policyService.updatePolicy(
                "sync", taskId,
                updateReq(1L, Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(10L).build())),
                user);
        assertEquals(2L, recovered.getDesiredVersion());
    }

    @Test
    void copyAndDeleteLifecycleHooksPreserveImmutableAuditAndCoverControllerRoutes() {
        String srcId = taskOid.toHexString();
        controller.updatePolicy("sync", srcId, updateReq(0L, Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(2_000_000L).build())));

        ObjectId copyOid = MongoUtils.toObjectId("65f000000000000000000099");
        TaskDto copied = buildTask(copyOid, "sync", "initial_sync+cdc", null);
        when(taskService.checkExistById(eq(copyOid), eq(user))).thenReturn(copied);

        policyService.copyPolicy(srcId, copied, user);
        TaskThrottlePolicyView copiedView = controller.getPolicy("sync", copyOid.toHexString()).getData();
        assertEquals(1L, copiedView.getDesiredVersion());
        assertEquals(2_000_000L, copiedView.getDesiredPhases().get(ThrottlePhase.FULL).getBytesPerSec());

        // Seed stop evidence and test onTaskDeleted keeps immutable audit rows
        mongo.ops().insert(TaskThrottleStopEvidenceEntity.builder()
                .id(srcId + ":agent-1:1:ref-1")
                .taskId(srcId)
                .oldAgentId("agent-1")
                .oldRunEpoch(1L)
                .evidenceRef("ref-1")
                .processExited(true)
                .writeSettled(true)
                .build());
        policyService.onTaskDeleted(srcId);
        assertEquals(0, mongo.ops().find(new Query(), TaskThrottleStopEvidenceEntity.class).size());
        assertTrue(mongo.ops().findAll(TaskThrottleChangeLogEntity.class).stream()
                .anyMatch(row -> srcId.equals(row.getTaskId())));

        // Verify sample config & live status & ranking routes via controller
        assertEquals(30, controller.getSampleConfig().getData().getIntervalSeconds());
        assertEquals(60, controller.updateSampleConfig(Map.of("intervalSeconds", 60)).getData().getIntervalSeconds());
        assertTrue(controller.getLiveStatuses(List.of(copyOid.toHexString())).getData().containsKey(copyOid.toHexString()));
        assertEquals(ThrottleConstants.METER_VERSION,
                controller.getRanking(ThrottleDirection.OUTPUT, 300L, 5).getData().getMeterVersion());
    }

    @Test
    void enforcesSettingsPermissionWhenModuleAccessIsConfigured() {
        PermissionService permissionService = mock(PermissionService.class);
        SettingsService settingsService = mock(SettingsService.class);
        when(settingsService.isCloud()).thenReturn(false);
        when(permissionService.checkCurrentUserHasPermission(
                TaskThrottleController.SETTINGS_PERMISSION, "user-1")).thenReturn(false);

        controller.setModuleAccess(new ModuleAccess(permissionService, settingsService));

        BizException getDenied = assertThrows(BizException.class, () -> controller.getSampleConfig());
        assertEquals("NotAuthorized", getDenied.getErrorCode());

        BizException denied = assertThrows(BizException.class,
                () -> controller.updateSampleConfig(Map.of("intervalSeconds", 90)));
        assertEquals("NotAuthorized", denied.getErrorCode());
        assertEquals(1L, sampleConfigService.getCurrentConfig().configVersion());

        when(permissionService.checkCurrentUserHasPermission(
                TaskThrottleController.SETTINGS_PERMISSION, "user-1")).thenReturn(true);
        assertEquals(30, controller.getSampleConfig().getData().getIntervalSeconds());
        assertEquals(90, controller.updateSampleConfig(Map.of("intervalSeconds", 90)).getData().getIntervalSeconds());
        assertEquals(2L, sampleConfigService.getCurrentConfig().configVersion());

        // /live-status filters out tasks the caller cannot access
        String allowedId = taskOid.toHexString();
        String forbiddenId = MongoUtils.toObjectId("65f000000000000000000199").toHexString();
        Map<String, ?> liveStatuses = controller.getLiveStatuses(List.of(allowedId, forbiddenId, "invalid-oid")).getData();
        assertTrue(liveStatuses.containsKey(allowedId));
        assertFalse(liveStatuses.containsKey(forbiddenId));
        assertEquals(1, liveStatuses.size());
    }

    @Test
    void singlePolicyViewIncludesConfiguredLiveStatusAndRunningTaskActivationSyncsEpochAttrs() {
        java.security.KeyPair runAgentKp = com.tapdata.tm.commons.throttle.AgentThrottleSignature.generateKeyPair();
        String runAgentPub = com.tapdata.tm.commons.throttle.AgentThrottleSignature.encodePublicKey(runAgentKp.getPublic());
        long runReportedAt = 1_700_000_000_000L;
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-run-1")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(runReportedAt)
                .publicKey(runAgentPub)
                .registrationSignature(com.tapdata.tm.commons.throttle.AgentThrottleSignature.sign(
                        runAgentKp.getPrivate(),
                        com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload("agent-run-1", runReportedAt, runAgentPub)))
                .build());

        ObjectId runningOid = MongoUtils.toObjectId("65f000000000000000000108");
        String runningTaskId = runningOid.toHexString();
        TaskDto runningTask = buildTask(runningOid, "migrate", "initial_sync+cdc", null);
        runningTask.setStatus(TaskDto.STATUS_RUNNING);
        runningTask.setAgentId("agent-run-1");
        when(taskService.checkExistById(eq(runningOid), eq(user))).thenReturn(runningTask);

        ResponseEntity<ResponseMessage<Object>> v1Resp = controller.updatePolicy("migrate", runningTaskId, updateReq(0L, Map.of(
                ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(60L).build())));
        assertEquals(HttpStatus.OK, v1Resp.getStatusCode());
        TaskThrottlePolicyView v1 = (TaskThrottlePolicyView) v1Resp.getBody().getData();
        assertEquals(1L, v1.getCurrentRunEpoch());
        assertTrue(v1.isProtectedRunActive());
        assertEquals("agent-run-1", v1.getCurrentAgentId());
        assertNotNull(v1.getLiveStatus());
        assertTrue(v1.getLiveStatus().isPolicyConfigured());
        assertEquals(Set.of(ThrottlePhase.CDC), v1.getLiveStatus().getConfiguredPhases());
        verify(taskService, times(1)).update(any(Query.class), any(Update.class));

        // Subsequent update on same running agent preserves currentRunEpoch=1L without redundant Task.attrs write
        ResponseEntity<ResponseMessage<Object>> v2Resp = controller.updatePolicy("migrate", runningTaskId, updateReq(1L, Map.of(
                ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(120L).build())));
        assertEquals(HttpStatus.OK, v2Resp.getStatusCode());
        TaskThrottlePolicyView v2 = (TaskThrottlePolicyView) v2Resp.getBody().getData();
        assertEquals(1L, v2.getCurrentRunEpoch());
        assertTrue(v2.isProtectedRunActive());
        verify(taskService, times(1)).update(any(Query.class), any(Update.class));

        TaskThrottlePolicyView singleView = controller.getPolicy("migrate", runningTaskId).getData();
        assertNotNull(singleView.getLiveStatus());
        assertTrue(singleView.getLiveStatus().isPolicyConfigured());
        assertEquals(Set.of(ThrottlePhase.CDC), singleView.getLiveStatus().getConfiguredPhases());

        // Existing policy initially saved while stopped, then re-enabled while running -> activates protection & freezes agent public key
        ObjectId stoppedThenRunOid = MongoUtils.toObjectId("65f000000000000000000109");
        String stoppedThenRunId = stoppedThenRunOid.toHexString();
        TaskDto stoppedTask = buildTask(stoppedThenRunOid, "sync", "initial_sync+cdc", null);
        stoppedTask.setStatus(TaskDto.STATUS_STOP);
        stoppedTask.setAgentId("agent-run-1");
        when(taskService.checkExistById(eq(stoppedThenRunOid), eq(user))).thenReturn(stoppedTask);
        controller.updatePolicy("sync", stoppedThenRunId, updateReq(0L, Map.of(
                ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).build())));
        stoppedTask.setStatus(TaskDto.STATUS_RUNNING);
        TaskThrottlePolicyView activated = (TaskThrottlePolicyView) controller.updatePolicy("sync", stoppedThenRunId, updateReq(1L, Map.of(
                ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(80L).build()))).getBody().getData();
        assertTrue(activated.isProtectedRunActive());
        assertEquals(runAgentPub, guardService.findPolicyByTaskId(stoppedThenRunId).getCurrentAgentPublicKey());
    }

    @Test
    void incompatibleGateResetsWhenAgentCompatibleOrDisabledAndViewIncludesSampleConfigAndFilteredChanges() {
        // Legacy / incompatible agent sets WAITING_COMPATIBLE_AGENT gate
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-old-1")
                .throttleSupported(false)
                .meterVersion("v0")
                .build());
        java.security.KeyPair newAgentKp = com.tapdata.tm.commons.throttle.AgentThrottleSignature.generateKeyPair();
        String newAgentPub = com.tapdata.tm.commons.throttle.AgentThrottleSignature.encodePublicKey(newAgentKp.getPublic());
        long capReportedAt = 1_700_000_000_000L;
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-new-1")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(capReportedAt)
                .publicKey(newAgentPub)
                .registrationSignature(com.tapdata.tm.commons.throttle.AgentThrottleSignature.sign(
                        newAgentKp.getPrivate(),
                        com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload("agent-new-1", capReportedAt, newAgentPub)))
                .build());

        ObjectId oid = MongoUtils.toObjectId("65f000000000000000000208");
        String tid = oid.toHexString();
        TaskDto task = buildTask(oid, "sync", "initial_sync+cdc", null);
        task.setStatus(TaskDto.STATUS_STOP);
        task.setAgentId("agent-old-1");
        when(taskService.checkExistById(eq(oid), eq(user))).thenReturn(task);

        TaskThrottlePolicyView blocked = (TaskThrottlePolicyView) controller.updatePolicy("sync", tid, updateReq(0L, Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(500_000L).build())))
                .getBody().getData();
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_WAITING_COMPATIBLE_AGENT, blocked.getStopGateStatus());
        assertNotNull(blocked.getStopGateReason());
        assertEquals(30, blocked.getCdcSampleRefreshIntervalSeconds());
        assertEquals(1L, blocked.getSampleConfigVersion());

        // Switching to compatible agent resets STOP_GATE_WAITING_COMPATIBLE_AGENT cleanly
        task.setAgentId("agent-new-1");
        TaskThrottlePolicyView unblocked = (TaskThrottlePolicyView) controller.updatePolicy("sync", tid, updateReq(1L, Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(800_000L).build())))
                .getBody().getData();
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_NONE, unblocked.getStopGateStatus());
        assertNull(unblocked.getStopGateReason());
        assertEquals(TaskThrottlePolicyEntity.APPLY_PENDING, unblocked.getApplyStatus());

        // Back to incompatible agent, then disabling all phases also clears STOP_GATE_WAITING_COMPATIBLE_AGENT
        task.setAgentId("agent-old-1");
        TaskThrottlePolicyView blockedAgain = (TaskThrottlePolicyView) controller.updatePolicy("sync", tid, updateReq(2L, Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(900_000L).build())))
                .getBody().getData();
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_WAITING_COMPATIBLE_AGENT, blockedAgain.getStopGateStatus());
        TaskThrottlePolicyView disabledView = (TaskThrottlePolicyView) controller.updatePolicy("sync", tid, updateReq(3L, Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(false).build())))
                .getBody().getData();
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_NONE, disabledView.getStopGateStatus());
        assertNull(disabledView.getStopGateReason());

        // Sample config updates reflect on getPolicyView
        sampleConfigService.updateInterval(90);
        TaskThrottlePolicyView fetched = controller.getPolicy("sync", tid).getData();
        assertEquals(90, fetched.getCdcSampleRefreshIntervalSeconds());
        assertEquals(2L, fetched.getSampleConfigVersion());

        // listChanges supports startAt/endAt/eventType filters
        List<TaskThrottleChangeLogEntity> allPolicyChanges = controller.listChanges(
                "sync", tid, 0, 50, null, null, TaskThrottleChangeLogEntity.EVENT_POLICY_CHANGE).getData();
        assertEquals(4, allPolicyChanges.size());
        assertTrue(controller.listChanges(
                "sync", tid, 0, 50, null, null, TaskThrottleChangeLogEntity.EVENT_STOP_EVIDENCE).getData().isEmpty());
        assertTrue(controller.listChanges(
                "sync", tid, 0, 50, 2_000_000_000_000L, null, null).getData().isEmpty());
        assertEquals(4, controller.listChanges(
                "sync", tid, 0, 50, 1_600_000_000_000L, 1_800_000_000_000L, TaskThrottleChangeLogEntity.EVENT_POLICY_CHANGE).getData().size());
    }

    @Test
    void logCollectorControllerPushesDownConnectionNameAndThrottleFilterWithout10kCap() {
        ObjectId dsOid = new ObjectId("65f000000000000000000701");
        ObjectId lc1 = new ObjectId("65f000000000000000000702");
        mongo.ops().insert(TaskThrottlePolicyEntity.builder()
                .id(TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "logCollector", lc1.toHexString()))
                .taskId(lc1.toHexString())
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(50L).build()))
                .build());

        com.tapdata.tm.task.controller.LogCollectorController lcController = new com.tapdata.tm.task.controller.LogCollectorController() {
            @Override
            public UserDetail getLoginUser() {
                return user;
            }
        };
        com.tapdata.tm.task.service.LogCollectorService lcService = mock(com.tapdata.tm.task.service.LogCollectorService.class);
        com.tapdata.tm.ds.service.impl.DataSourceService dsService = mock(com.tapdata.tm.ds.service.impl.DataSourceService.class);
        lcController.setLogCollectorService(lcService);
        lcController.setTaskThrottleTelemetryAndRankingService(telemetryService);
        lcController.setDataSourceService(dsService);

        com.tapdata.tm.permissions.IDataPermissionHelper prevHelper = (com.tapdata.tm.permissions.IDataPermissionHelper)
                org.springframework.test.util.ReflectionTestUtils.getField(
                        com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper");
        com.tapdata.tm.permissions.IDataPermissionHelper passthroughHelper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(passthroughHelper.check(any(), any(), any(), any(), any(), any(), any()))
                .thenAnswer(inv -> {
                    java.util.function.Supplier<?> supplier = inv.getArgument(5);
                    return supplier.get();
                });
        org.springframework.test.util.ReflectionTestUtils.setField(
                com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper", passthroughHelper);
        try {
            com.tapdata.tm.commons.schema.DataSourceConnectionDto connDto = new com.tapdata.tm.commons.schema.DataSourceConnectionDto();
            connDto.setId(dsOid);
            when(dsService.findAll(any(Query.class))).thenReturn(List.of(connDto));
            when(lcService.find(any(com.tapdata.tm.base.dto.Filter.class), eq(user)))
                    .thenReturn(new com.tapdata.tm.base.dto.Page<>(1L, List.of(new com.tapdata.tm.task.bean.LogCollectorVo())));

            String filterJson = "{\"skip\":0,\"limit\":20,\"where\":{\"connectionName\":\"mysql-src\",\"throttleStatus\":\"configured_idle\"}}";
            com.tapdata.tm.base.dto.Page<com.tapdata.tm.task.bean.LogCollectorVo> pushedPage = lcController.find(filterJson).getData();
            assertEquals(1L, pushedPage.getTotal());

            org.mockito.ArgumentCaptor<com.tapdata.tm.base.dto.Filter> filterCap =
                    org.mockito.ArgumentCaptor.forClass(com.tapdata.tm.base.dto.Filter.class);
            verify(lcService).find(filterCap.capture(), eq(user));
            com.tapdata.tm.base.dto.Where capturedWhere = filterCap.getValue().getWhere();
            assertFalse(capturedWhere.containsKey("connectionName"));
            assertTrue(capturedWhere.containsKey("dag.nodes"));
            assertEquals(Map.of("$in", List.of(lc1)), capturedWhere.get("_id"));

            // Fallback path (no DataSourceService): fetches beyond 10,000 rows in batches without silent truncation
            lcController.setDataSourceService(null);
            when(lcService.findByConnectionName(any(), eq("mysql-src"), eq(user), org.mockito.ArgumentMatchers.anyInt(), org.mockito.ArgumentMatchers.anyInt(), any()))
                    .thenAnswer(inv -> {
                        int skipArg = inv.getArgument(3);
                        int limitArg = inv.getArgument(4);
                        if (skipArg == 0) {
                            List<com.tapdata.tm.task.bean.LogCollectorVo> batch0 = new ArrayList<>();
                            for (int i = 0; i < Math.min(limitArg, 1000); i++) {
                                com.tapdata.tm.task.bean.LogCollectorVo v = new com.tapdata.tm.task.bean.LogCollectorVo();
                                v.setId(new ObjectId().toHexString());
                                batch0.add(v);
                            }
                            return new com.tapdata.tm.base.dto.Page<>(1001L, batch0);
                        }
                        com.tapdata.tm.task.bean.LogCollectorVo match = new com.tapdata.tm.task.bean.LogCollectorVo();
                        match.setId(lc1.toHexString());
                        return new com.tapdata.tm.base.dto.Page<>(1001L, List.of(match));
                    });
            com.tapdata.tm.base.dto.Page<com.tapdata.tm.task.bean.LogCollectorVo> fallbackPage = lcController.find(filterJson).getData();
            assertEquals(1L, fallbackPage.getTotal());
            assertEquals(1, fallbackPage.getItems().size());
            assertEquals(lc1.toHexString(), fallbackPage.getItems().get(0).getId());

            // Overflow regression: skip > 0 with limit=Integer.MAX_VALUE must NOT overflow (from + limit) into negative index
            String hugeLimitFilterJson = "{\"skip\":1,\"limit\":2147483647,\"where\":{\"connectionName\":\"mysql-src\",\"throttleStatus\":\"configured_idle\"}}";
            com.tapdata.tm.base.dto.Page<com.tapdata.tm.task.bean.LogCollectorVo> overflowSafePage = lcController.find(hugeLimitFilterJson).getData();
            assertEquals(1L, overflowSafePage.getTotal());
            assertTrue(overflowSafePage.getItems().isEmpty());
        } finally {
            org.springframework.test.util.ReflectionTestUtils.setField(
                    com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper", prevHelper);
        }
    }

    @Test
    void findDataCopyListPreservesExplicitAndOperatorsAlongsideOrSearch() {
        com.tapdata.tm.task.repository.TaskRepository mockRepo = mock(com.tapdata.tm.task.repository.TaskRepository.class);
        org.springframework.data.mongodb.core.MongoTemplate ops = mock(org.springframework.data.mongodb.core.MongoTemplate.class);
        when(mockRepo.getMongoOperations()).thenReturn(ops);
        when(ops.count(any(Query.class), eq(com.tapdata.tm.task.entity.TaskEntity.class))).thenReturn(1L);
        when(ops.find(any(Query.class), eq(com.tapdata.tm.task.entity.TaskEntity.class))).thenReturn(List.of());

        com.tapdata.tm.task.service.TaskServiceImpl svc = new com.tapdata.tm.task.service.TaskServiceImpl(mockRepo);

        com.tapdata.tm.base.dto.Filter filter = new com.tapdata.tm.base.dto.Filter();
        com.tapdata.tm.base.dto.Where where = new com.tapdata.tm.base.dto.Where();
        ObjectId idA = new ObjectId("65f000000000000000000801");
        ObjectId idB = new ObjectId("65f000000000000000000802");
        where.put("_id", Map.of("$in", List.of(idA)));
        where.put("$and", List.of(Map.of("tag", "alpha")));
        where.put("or", List.of(Map.of("name", Map.of("$regex", "copy"))));
        filter.setWhere(where);
        filter.setLimit(20);
        filter.setSkip(0);

        UserDetail rootUser = mock(UserDetail.class);
        when(rootUser.isRoot()).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(svc, "findDataCopyList", filter, rootUser);

        org.mockito.ArgumentCaptor<Query> countQueryCap = org.mockito.ArgumentCaptor.forClass(Query.class);
        org.mockito.ArgumentCaptor<Query> findQueryCap = org.mockito.ArgumentCaptor.forClass(Query.class);
        verify(ops).count(countQueryCap.capture(), eq(com.tapdata.tm.task.entity.TaskEntity.class));
        verify(ops).find(findQueryCap.capture(), eq(com.tapdata.tm.task.entity.TaskEntity.class));
        org.bson.Document queryDoc = countQueryCap.getValue().getQueryObject();
        assertEquals(queryDoc, findQueryCap.getValue().getQueryObject());
        assertTrue(queryDoc.containsKey("$and"));
        String json = queryDoc.toJson();
        assertTrue(json.contains("\"tag\""));
        assertTrue(json.contains("\"copy\""));
        assertTrue(json.contains(idA.toHexString()));
        assertFalse(json.contains(idB.toHexString()));
    }

    @Test
    void findDataCopyListUnconditionallyOverridesClientSuppliedUserIdWhenPermissionFilterReturnsFalse() {
        com.tapdata.tm.permissions.IDataPermissionHelper prevHelper =
                (com.tapdata.tm.permissions.IDataPermissionHelper) org.springframework.test.util.ReflectionTestUtils.getField(
                        com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper");
        com.tapdata.tm.permissions.IDataPermissionHelper mockPerm = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(mockPerm.setFilterConditions(org.mockito.ArgumentMatchers.anyBoolean(), any(Query.class), any(UserDetail.class))).thenReturn(false);
        new com.tapdata.tm.permissions.DataPermissionHelper(mockPerm);
        try {
            com.tapdata.tm.task.repository.TaskRepository mockRepo = mock(com.tapdata.tm.task.repository.TaskRepository.class);
            org.springframework.data.mongodb.core.MongoTemplate ops = mock(org.springframework.data.mongodb.core.MongoTemplate.class);
            when(mockRepo.getMongoOperations()).thenReturn(ops);
            when(ops.count(any(Query.class), eq(com.tapdata.tm.task.entity.TaskEntity.class))).thenReturn(0L);
            when(ops.find(any(Query.class), eq(com.tapdata.tm.task.entity.TaskEntity.class))).thenReturn(List.of());

            com.tapdata.tm.task.service.TaskServiceImpl svc = new com.tapdata.tm.task.service.TaskServiceImpl(mockRepo);
            com.tapdata.tm.base.dto.Filter filter = new com.tapdata.tm.base.dto.Filter();
            com.tapdata.tm.base.dto.Where where = new com.tapdata.tm.base.dto.Where();
            where.put("syncType", "migrate");
            where.put("user_id", "other-victim-user");
            filter.setWhere(where);
            filter.setLimit(20);
            filter.setSkip(0);

            UserDetail nonRootCaller = mock(UserDetail.class);
            when(nonRootCaller.isRoot()).thenReturn(false);
            when(nonRootCaller.getUserId()).thenReturn("caller-own-user");

            org.springframework.test.util.ReflectionTestUtils.invokeMethod(svc, "findDataCopyList", filter, nonRootCaller);

            org.mockito.ArgumentCaptor<Query> queryCap = org.mockito.ArgumentCaptor.forClass(Query.class);
            verify(ops).find(queryCap.capture(), eq(com.tapdata.tm.task.entity.TaskEntity.class));
            org.bson.Document queryDoc = queryCap.getValue().getQueryObject();
            assertEquals("caller-own-user", queryDoc.getString("user_id"));
        } finally {
            org.springframework.test.util.ReflectionTestUtils.setField(
                    com.tapdata.tm.permissions.DataPermissionHelper.class, "iDataPermissionHelper", prevHelper);
        }
    }

    @Test
    void liveStatusSkipsNotFoundTasksAndPolicyMutationRequiresEditPermission() {
        ObjectId visibleId = new ObjectId("65f000000000000000000811");
        ObjectId hiddenId = new ObjectId("65f000000000000000000812");
        TaskDto visibleTask = buildTask(visibleId, "sync", "initial_sync+cdc", null);

        UserDetail viewer = mock(UserDetail.class);
        when(viewer.isRoot()).thenReturn(false);
        when(viewer.getUserId()).thenReturn("viewer-1");
        when(viewer.getCustomerId()).thenReturn("tenant-1");

        when(taskService.checkExistById(eq(visibleId), eq(viewer))).thenReturn(visibleTask);
        when(taskService.checkExistById(eq(hiddenId), eq(viewer)))
                .thenThrow(new BizException("Task.NotFound", "Task not found"));

        // 1. /live-status skips Task.NotFound entries instead of failing the batch
        List<String> filtered = policyService.filterAccessibleTaskIds(
                List.of(visibleId.toHexString(), hiddenId.toHexString(), "invalid-oid"), viewer);
        assertEquals(List.of(visibleId.toHexString()), filtered);

        // 2. Read-only permissionActions (View only) blocks updatePolicy and submitManualStopEvidence
        visibleTask.setPermissionActions(Set.of("View"));
        TaskThrottlePolicyUpdateRequest req = updateReq(0L, Map.of(
                ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(1_000_000L).build()));
        BizException editDenied1 = assertThrows(BizException.class,
                () -> policyService.updatePolicy("sync", visibleId.toHexString(), req, viewer));
        assertEquals("insufficient.permissions", editDenied1.getErrorCode());

        // Read-only getPolicyView remains allowed
        assertNotNull(policyService.getPolicyView("sync", visibleId.toHexString(), viewer));

        // 3. IDataPermissionHelper rejecting Edit also blocks updatePolicy and manual stop evidence
        visibleTask.setPermissionActions(null);
        com.tapdata.tm.permissions.IDataPermissionHelper denyEditHelper = mock(com.tapdata.tm.permissions.IDataPermissionHelper.class);
        when(denyEditHelper.checkOfQuery(any(), any(), eq(com.tapdata.tm.permissions.constants.DataPermissionActionEnums.Edit),
                any(), any(), any(), any())).thenAnswer(inv -> {
            java.util.function.Supplier<?> unAuth = inv.getArgument(6);
            return unAuth.get();
        });
        policyService.setDataPermissionHelper(denyEditHelper);
        try {
            BizException editDenied2 = assertThrows(BizException.class,
                    () -> policyService.updatePolicy("sync", visibleId.toHexString(), req, viewer));
            assertEquals("insufficient.permissions", editDenied2.getErrorCode());

            TaskThrottleController ctrl = new TaskThrottleController(policyService, guardService, telemetryService, sampleConfigService) {
                @Override
                protected UserDetail currentUser() {
                    return viewer;
                }
            };
            BizException manualStopDenied = assertThrows(BizException.class,
                    () -> ctrl.submitManualStopEvidence("sync", visibleId.toHexString(),
                            com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto.builder()
                                    .oldAgentId("agent-1").oldRunEpoch(1L).evidenceRef("ev-1")
                                    .processExited(true).writeSettled(true).build()));
            assertEquals("insufficient.permissions", manualStopDenied.getErrorCode());
        } finally {
            policyService.setDataPermissionHelper(null);
        }
    }

    @Test
    void updatePolicyRunningProtectionCasDoesNotOverwriteConcurrentAuthorizedEpochOrAgent() {
        ObjectId taskOid = new ObjectId("65f000000000000000000899");
        TaskDto runningTask = buildTask(taskOid, "migrate", "initial_sync+cdc", null);
        runningTask.setStatus(TaskDto.STATUS_WAIT_RUN);
        runningTask.setAgentId("agent-old");
        when(taskService.checkExistById(eq(taskOid), eq(user))).thenReturn(runningTask);

        // Register compatible agent-old and agent-new capabilities
        java.security.KeyPair kpOld = com.tapdata.tm.commons.throttle.AgentThrottleSignature.generateKeyPair();
        String pubOld = com.tapdata.tm.commons.throttle.AgentThrottleSignature.encodePublicKey(kpOld.getPublic());
        java.security.KeyPair kpNew = com.tapdata.tm.commons.throttle.AgentThrottleSignature.generateKeyPair();
        String pubNew = com.tapdata.tm.commons.throttle.AgentThrottleSignature.encodePublicKey(kpNew.getPublic());
        Clock testClock = Clock.fixed(Instant.ofEpochMilli(1_700_000_000_000L), ZoneOffset.UTC);
        long ts = testClock.millis();
        guardService.registerCapabilities(com.tapdata.tm.commons.throttle.AgentThrottleCapabilities.builder()
                .agentId("agent-old").throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                .reportedAt(ts).publicKey(pubOld)
                .registrationSignature(com.tapdata.tm.commons.throttle.AgentThrottleSignature.sign(
                        kpOld.getPrivate(), com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload("agent-old", ts, pubOld)))
                .build());
        guardService.registerCapabilities(com.tapdata.tm.commons.throttle.AgentThrottleCapabilities.builder()
                .agentId("agent-new").throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                .reportedAt(ts).publicKey(pubNew)
                .registrationSignature(com.tapdata.tm.commons.throttle.AgentThrottleSignature.sign(
                        kpNew.getPrivate(), com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload("agent-new", ts, pubNew)))
                .build());

        // Initial policy v1 saved while all phases disabled -> currentRunEpoch=0, protectedRunActive=false
        TaskThrottlePolicyView v1 = policyService.updatePolicy("migrate", taskOid.toHexString(),
                updateReq(0L, Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).eventsPerSec(50L).build())),
                user);
        assertEquals(1L, v1.getDesiredVersion());
        assertEquals(0L, v1.getCurrentRunEpoch());

        // Wrap MongoOperations to simulate authorizeStartOrTakeover advancing epoch 0 -> 2 & agent-new
        // right between updatePolicy's initial findOne and its first findAndModify CAS!
        org.springframework.data.mongodb.core.MongoOperations realOps = mongo.ops();
        org.springframework.data.mongodb.core.MongoOperations racingOps = mock(org.springframework.data.mongodb.core.MongoOperations.class);
        java.util.concurrent.atomic.AtomicBoolean raceInjected = new java.util.concurrent.atomic.AtomicBoolean(false);
        when(racingOps.findOne(any(Query.class), eq(TaskThrottlePolicyEntity.class)))
                .thenAnswer(inv -> realOps.findOne(inv.getArgument(0), TaskThrottlePolicyEntity.class));
        when(racingOps.findAndModify(any(Query.class), any(org.springframework.data.mongodb.core.query.Update.class),
                any(org.springframework.data.mongodb.core.FindAndModifyOptions.class), eq(TaskThrottlePolicyEntity.class)))
                .thenAnswer(inv -> {
                    if (raceInjected.compareAndSet(false, true)) {
                        // Concurrent start authorization advances epoch to 2 and binds agent-new WITHOUT changing desiredVersion
                        realOps.updateFirst(
                                Query.query(org.springframework.data.mongodb.core.query.Criteria.where("taskId").is(taskOid.toHexString())),
                                new org.springframework.data.mongodb.core.query.Update()
                                        .set("currentRunEpoch", 2L)
                                        .set("currentAgentId", "agent-new")
                                        .set("currentAgentPublicKey", pubNew)
                                        .set("protectedRunActive", true),
                                TaskThrottlePolicyEntity.class);
                    }
                    return realOps.findAndModify(
                            inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), TaskThrottlePolicyEntity.class);
                });
        when(racingOps.findAndModify(any(Query.class), any(org.springframework.data.mongodb.core.query.Update.class),
                any(org.springframework.data.mongodb.core.FindAndModifyOptions.class),
                eq(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class)))
                .thenAnswer(inv -> realOps.findAndModify(
                        inv.getArgument(0), inv.getArgument(1), inv.getArgument(2),
                        com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class));
        when(racingOps.insert(any(TaskThrottleChangeLogEntity.class)))
                .thenAnswer(inv -> realOps.insert(inv.getArgument(0)));
        when(racingOps.updateFirst(any(Query.class), any(org.springframework.data.mongodb.core.query.Update.class), eq(TaskThrottlePolicyEntity.class)))
                .thenAnswer(inv -> realOps.updateFirst(inv.getArgument(0), inv.getArgument(1), TaskThrottlePolicyEntity.class));
        when(racingOps.find(any(Query.class), eq(TaskThrottleChangeLogEntity.class)))
                .thenAnswer(inv -> realOps.find(inv.getArgument(0), TaskThrottleChangeLogEntity.class));

        TaskThrottlePolicyService racingService = new TaskThrottlePolicyService(racingOps, testClock);
        racingService.setTaskService(taskService);
        racingService.setExecutionGuardService(guardService);
        racingService.setTelemetryAndRankingService(telemetryService);

        // User enables CDC on v1 while TaskDto still reflects stale agent-old -> first CAS sees stale epoch=0 and fails cleanly.
        // Retry MUST keep concurrently authorized epoch=2, agent-new, and pubNew rather than overwriting back to agent-old!
        TaskThrottlePolicyView v2 = racingService.updatePolicy("migrate", taskOid.toHexString(),
                updateReq(1L, Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(80L).build())),
                user);
        assertTrue(raceInjected.get());
        assertEquals(2L, v2.getDesiredVersion());
        assertEquals(2L, v2.getCurrentRunEpoch(), "Concurrent authorized epoch=2 must not be rolled back to 1");
        assertEquals("agent-new", v2.getCurrentAgentId(), "Concurrent bound agent-new must not be overwritten by agent-old");
        TaskThrottlePolicyEntity stored = realOps.findOne(
                Query.query(org.springframework.data.mongodb.core.query.Criteria.where("taskId").is(taskOid.toHexString())),
                TaskThrottlePolicyEntity.class);
        assertNotNull(stored);
        assertEquals(2L, stored.getCurrentRunEpoch());
        assertEquals("agent-new", stored.getCurrentAgentId());
        assertEquals(pubNew, stored.getCurrentAgentPublicKey());

        // S5-4: When TaskDto.customId is blank, different operators with distinct customerIds MUST resolve & update the SAME single policy document
        ObjectId noCustomOid = new ObjectId("65f00000000000000000089a");
        TaskDto noCustomTask = new TaskDto();
        noCustomTask.setId(noCustomOid);
        noCustomTask.setSyncType("sync");
        noCustomTask.setType("initial_sync+cdc");
        noCustomTask.setCustomId("");
        noCustomTask.setUserId("owner-user-1");
        UserDetail opA = new UserDetail("op-a", "cust-alpha", "alice", "pwd", List.of());
        UserDetail opB = new UserDetail("op-b", "cust-beta", "bob", "pwd", List.of());
        when(taskService.checkExistById(eq(noCustomOid), eq(opA))).thenReturn(noCustomTask);
        when(taskService.checkExistById(eq(noCustomOid), eq(opB))).thenReturn(noCustomTask);

        TaskThrottlePolicyView firstSave = policyService.updatePolicy("sync", noCustomOid.toHexString(),
                updateReq(0L, Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build())),
                opA);
        TaskThrottlePolicyView secondSave = policyService.updatePolicy("sync", noCustomOid.toHexString(),
                updateReq(1L, Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(200L).build())),
                opB);
        assertEquals(firstSave.getTaskKey(), secondSave.getTaskKey(), "Same task must never fork into two policy documents across operators");
        assertEquals(2L, secondSave.getDesiredVersion());
        assertEquals(1, realOps.find(Query.query(org.springframework.data.mongodb.core.query.Criteria.where("taskId").is(noCustomOid.toHexString())),
                TaskThrottlePolicyEntity.class).size());
    }

    @Test
    void syncRunningTaskThrottleAttrsGuardsEpochAgentAndStatusAgainstConcurrentAdvance() {
        ObjectId guardedOid = new ObjectId("65f00000000000000000089b");
        String taskId = guardedOid.toHexString();
        String agentId = "agent-guard-1";
        java.security.KeyPair kp = com.tapdata.tm.commons.throttle.AgentThrottleSignature.generateKeyPair();
        String pub = com.tapdata.tm.commons.throttle.AgentThrottleSignature.encodePublicKey(kp.getPublic());
        long now = 1_700_000_000_000L;
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("migrate", "sync"))
                .supportedDimensions(Set.of(
                        com.tapdata.tm.commons.throttle.ThrottleDimension.BYTES,
                        com.tapdata.tm.commons.throttle.ThrottleDimension.QPS))
                .reportedAt(now)
                .publicKey(pub)
                .registrationSignature(com.tapdata.tm.commons.throttle.AgentThrottleSignature.sign(
                        kp.getPrivate(),
                        com.tapdata.tm.commons.throttle.AgentThrottleSignature.capabilityPayload(agentId, now, pub)))
                .build());

        TaskDto runningTask = buildTask(guardedOid, "migrate", "initial_sync+cdc", null);
        runningTask.setStatus(TaskDto.STATUS_RUNNING);
        runningTask.setAgentId(agentId);
        when(taskService.checkExistById(eq(guardedOid), eq(user))).thenReturn(runningTask);

        // 1. Initial creation while task is RUNNING -> syncRunningTaskThrottleAttrs writes guarded Query for epoch=1
        policyService.updatePolicy("migrate", taskId,
                updateReq(0L, Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(1_000_000L).build())),
                user);

        // 2. Disable policy, simulate prior epoch=3 with protectedRunActive=false, then re-enable while RUNNING -> guarded Query for epoch=3
        TaskThrottlePolicyEntity policyDoc = mongo.ops().findOne(
                Query.query(org.springframework.data.mongodb.core.query.Criteria.where("taskId").is(taskId)),
                TaskThrottlePolicyEntity.class);
        assertNotNull(policyDoc);
        mongo.ops().updateFirst(
                Query.query(org.springframework.data.mongodb.core.query.Criteria.where("_id").is(policyDoc.getId())),
                new Update().set("currentRunEpoch", 3L).set("protectedRunActive", false).set("currentAgentId", agentId),
                TaskThrottlePolicyEntity.class);
        policyService.updatePolicy("migrate", taskId,
                updateReq(1L, Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(500L).build())),
                user);

        org.mockito.ArgumentCaptor<Query> queryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
        org.mockito.ArgumentCaptor<Update> updateCaptor = org.mockito.ArgumentCaptor.forClass(Update.class);
        verify(taskService, times(2)).update(queryCaptor.capture(), updateCaptor.capture());

        List<Query> queries = queryCaptor.getAllValues();
        List<Update> updates = updateCaptor.getAllValues();
        long[] expectedEpochs = {1L, 3L};
        for (int i = 0; i < 2; i++) {
            org.bson.Document qDoc = queries.get(i).getQueryObject();
            Object andObj = qDoc.get("$and");
            assertInstanceOf(List.class, andObj, "syncRunningTaskThrottleAttrs must build explicit $and guarded query");
            @SuppressWarnings("unchecked")
            List<org.bson.Document> clauses = (List<org.bson.Document>) andObj;

            assertTrue(clauses.stream().anyMatch(c -> guardedOid.equals(c.get("_id"))),
                    "Query must filter by task _id");
            assertTrue(clauses.stream().anyMatch(c -> {
                Object st = c.get("status");
                if (st instanceof org.bson.Document stDoc && stDoc.get("$in") instanceof List<?> inList) {
                    return inList.contains(TaskDto.STATUS_RUNNING) && inList.contains(TaskDto.STATUS_WAIT_RUN);
                }
                return false;
            }), "Query must restrict status to RUNNING / WAIT_RUN");
            assertTrue(clauses.stream().anyMatch(c -> agentId.equals(c.get("agentId"))),
                    "Query must bind expected running agentId");
            long expectedEpoch = expectedEpochs[i];
            assertTrue(clauses.stream().anyMatch(c -> {
                Object orObj = c.get("$or");
                if (!(orObj instanceof List<?> orList)) {
                    return false;
                }
                boolean hasNotExists = orList.stream().anyMatch(item -> item instanceof org.bson.Document d
                        && d.get("attrs.throttleRunEpoch") instanceof org.bson.Document inner
                        && Boolean.FALSE.equals(inner.get("$exists")));
                boolean hasNull = orList.stream().anyMatch(item -> item instanceof org.bson.Document d
                        && d.containsKey("attrs.throttleRunEpoch") && d.get("attrs.throttleRunEpoch") == null);
                boolean hasLte = orList.stream().anyMatch(item -> item instanceof org.bson.Document d
                        && d.get("attrs.throttleRunEpoch") instanceof org.bson.Document inner
                        && Long.valueOf(expectedEpoch).equals(inner.get("$lte")));
                return hasNotExists && hasNull && hasLte;
            }), "Query must guard attrs.throttleRunEpoch with {$exists:false} / null / {$lte:" + expectedEpoch
                    + "} so a concurrent authorizeStartOrTakeover advancing to N+1 can never be rolled back");

            org.bson.Document setDoc = (org.bson.Document) updates.get(i).getUpdateObject().get("$set");
            assertEquals(expectedEpoch, setDoc.get("attrs.throttleRunEpoch"));
            assertEquals(Boolean.TRUE, setDoc.get("attrs.throttleProtected"));
        }
    }

    private static TaskDto buildTask(ObjectId id, String syncType, String type, Map<String, Object> attrs) {
        TaskDto dto = new TaskDto();
        dto.setId(id);
        dto.setSyncType(syncType);
        dto.setType(type);
        dto.setCustomId("tenant-1");
        dto.setUserId("user-1");
        dto.setAttrs(attrs);
        return dto;
    }

    private static TaskThrottlePolicyUpdateRequest updateReq(long expectedVer, Map<ThrottlePhase, ThrottlePhaseLimit> phases) {
        EnumMap<ThrottlePhase, ThrottlePhaseLimit> map = new EnumMap<>(ThrottlePhase.class);
        map.putAll(phases);
        return TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(expectedVer)
                .phases(map)
                .build();
    }
}
