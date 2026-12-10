package com.tapdata.tm.throttle;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.controller.AgentThrottleController;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.throttle.service.TaskThrottleSampleConfigService;
import com.tapdata.tm.throttle.service.TaskThrottleTelemetryAndRankingService;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.worker.entity.Worker;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.security.KeyPair;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskThrottleExecutionGuardServiceTest {

    private static final long FIXED_NOW = 1_700_000_000_000L;

    private InMemoryMongoOperations mongo;
    private TaskThrottleExecutionGuardService guardService;
    private TaskThrottlePolicyService policyService;
    private TaskThrottleTelemetryAndRankingService telemetryService;
    private AgentThrottleController agentController;
    private Map<String, KeyPair> agentKeys;
    private ObjectId taskOid;
    private String taskId;

    @BeforeEach
    void setUp() {
        mongo = new InMemoryMongoOperations();
        agentKeys = new HashMap<>();
        Clock clock = Clock.fixed(Instant.ofEpochMilli(FIXED_NOW), ZoneOffset.UTC);
        guardService = new TaskThrottleExecutionGuardService(mongo.ops(), clock);
        policyService = new TaskThrottlePolicyService(mongo.ops(), clock);
        policyService.setExecutionGuardService(guardService);
        TaskThrottleSampleConfigService sampleConfigService = new TaskThrottleSampleConfigService(mongo.ops(), clock);
        telemetryService = new TaskThrottleTelemetryAndRankingService(mongo.ops(), sampleConfigService, clock);
        agentController = new AgentThrottleController(guardService, telemetryService);
        taskOid = MongoUtils.toObjectId("65f000000000000000000101");
        taskId = taskOid.toHexString();
    }

    @Test
    void registersCapabilitiesFiltersCompatibleAgentsAndUpdatesWaitingGate() {
        KeyPair compatKp = agentKeys.computeIfAbsent("agent-compatible", k -> AgentThrottleSignature.generateKeyPair());
        String compatPub = AgentThrottleSignature.encodePublicKey(compatKp.getPublic());
        agentController.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-compatible")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .supportedDimensions(Set.of(ThrottleDimension.BYTES, ThrottleDimension.QPS))
                .reportedAt(FIXED_NOW)
                .publicKey(compatPub)
                .registrationSignature(AgentThrottleSignature.sign(
                        compatKp.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-compatible", FIXED_NOW, compatPub)))
                .build());
        agentController.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-legacy")
                .throttleSupported(false)
                .meterVersion("legacy-v0")
                .build());

        assertTrue(guardService.isAgentCompatible("agent-compatible", "sync"));
        assertFalse(guardService.isAgentCompatible("agent-legacy", "sync"));
        assertFalse(guardService.isAgentCompatible("agent-unknown", "sync"));
        assertEquals(List.of("agent-compatible"),
                guardService.filterCompatibleAgentIds(List.of("agent-legacy", "agent-compatible", "agent-unknown"), "migrate"));

        UserDetail user = mock(UserDetail.class);
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(500_000L).build()))
                .build(), user);

        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("sync");

        // Incompatible agent blocked with WAITING_COMPATIBLE_AGENT gate
        TaskThrottleExecutionGuardService.AuthorizationDecision blocked =
                guardService.authorizeStartOrTakeover(taskDto, "agent-legacy");
        assertFalse(blocked.allowed());
        assertEquals(ThrottleConstants.ERR_UNSUPPORTED_PATH, blocked.errorCode());
        TaskThrottlePolicyEntity gated = guardService.findPolicyByTaskId(taskId);
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_WAITING_COMPATIBLE_AGENT, gated.getStopGateStatus());

        // Compatible agent gets first runEpoch = 1
        TaskThrottleExecutionGuardService.AuthorizationDecision allowed =
                guardService.authorizeStartOrTakeover(taskDto, "agent-compatible");
        assertTrue(allowed.allowed());
        assertTrue(allowed.protectedRun());
        assertEquals(1L, allowed.runEpoch());
        assertNotNull(allowed.policy());
    }

    @Test
    void requiresVerifiableStopEvidenceBlocksTimeoutRescheduleAndConsumesEvidenceOnce() {
        registerCompatibleAgent("agent-a");
        registerCompatibleAgent("agent-b");

        UserDetail user = mock(UserDetail.class);
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(200L).build()))
                .build(), user);

        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("sync");

        TaskThrottleExecutionGuardService.AuthorizationDecision run1 =
                guardService.authorizeStartOrTakeover(taskDto, "agent-a");
        assertEquals(1L, run1.runEpoch());

        // Timeout reschedule must be blocked without verified stop evidence
        assertTrue(guardService.shouldBlockTimeoutReschedule(taskDto));
        TaskThrottleExecutionGuardService.AuthorizationDecision blockedTakeover =
                guardService.authorizeStartOrTakeover(taskDto, "agent-b");
        assertFalse(blockedTakeover.allowed());
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED, blockedTakeover.errorCode());
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_WAITING_EVIDENCE,
                guardService.findPolicyByTaskId(taskId).getStopGateStatus());

        // Manual stop evidence requires writeSettled=true && processExited=true
        BizException missingExit = assertThrows(BizException.class, () -> guardService.submitStopEvidence(
                TaskThrottleStopEvidenceDto.builder()
                        .taskId(taskId)
                        .oldAgentId("agent-a")
                        .oldRunEpoch(1L)
                        .evidenceRef("manual-1")
                        .processExited(false)
                        .writeSettled(true)
                        .build(), true));
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED, missingExit.getErrorCode());

        // Stale epoch evidence rejected
        BizException staleEpoch = assertThrows(BizException.class, () -> guardService.submitStopEvidence(
                TaskThrottleStopEvidenceDto.builder()
                        .taskId(taskId)
                        .oldAgentId("agent-a")
                        .oldRunEpoch(99L)
                        .evidenceRef("manual-stale")
                        .processExited(true)
                        .writeSettled(true)
                        .build(), true));
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, staleEpoch.getErrorCode());

        // Submit valid manual stop evidence -> timeout reschedule block lifts and takeover consumes once
        TaskThrottleStopEvidenceEntity saved = guardService.submitStopEvidence(
                TaskThrottleStopEvidenceDto.builder()
                        .taskId(taskId)
                        .oldAgentId("agent-a")
                        .oldRunEpoch(1L)
                        .evidenceRef("manual-ok")
                        .processExited(true)
                        .writeSettled(true)
                        .submittedBy("ops-admin")
                        .note("Confirmed process exited")
                        .build(), true);
        assertFalse(saved.isConsumed());
        assertFalse(guardService.shouldBlockTimeoutReschedule(taskDto));

        TaskThrottleExecutionGuardService.AuthorizationDecision run2 =
                guardService.authorizeStartOrTakeover(taskDto, "agent-b");
        assertTrue(run2.allowed());
        assertEquals(2L, run2.runEpoch());

        TaskThrottleStopEvidenceEntity consumedEv = mongo.ops().findOne(
                Query.query(Criteria.where("_id").is(saved.getId())), TaskThrottleStopEvidenceEntity.class);
        assertNotNull(consumedEv);
        assertTrue(consumedEv.isConsumed());
        assertEquals(2L, consumedEv.getConsumedByRunEpoch());

        // Subsequent restart attempt without new epoch evidence must fail
        TaskThrottleExecutionGuardService.AuthorizationDecision blockedAgain =
                guardService.authorizeStartOrTakeover(taskDto, "agent-a");
        assertFalse(blockedAgain.allowed());
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED, blockedAgain.errorCode());
    }

    @Test
    void enforcesCheckpointFencingAndIntegratesWithTaskControllerUpdateSyncProgress() {
        registerCompatibleAgent("agent-curr");

        // Unprotected task returns false from validateCheckpointWrite
        assertFalse(guardService.validateCheckpointWrite(taskId, null, null));

        UserDetail user = mock(UserDetail.class);
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(1_000_000L).build()))
                .build(), user);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("sync");
        assertEquals(1L, guardService.authorizeStartOrTakeover(taskDto, "agent-curr").runEpoch());

        TaskController controller = new TaskController();
        TaskService mockTaskService = mock(TaskService.class);
        ReflectionTestUtils.setField(controller, "taskService", mockTaskService);
        ReflectionTestUtils.setField(controller, "taskThrottleExecutionGuardService", guardService);

        // Stale epoch rejected before touching taskService
        BizException staleCp = assertThrows(BizException.class,
                () -> controller.updateSyncProgress(taskId, 0L, "agent-curr", "{\"offset\":1}"));
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, staleCp.getErrorCode());

        // Wrong agentId rejected
        BizException wrongAgentCp = assertThrows(BizException.class,
                () -> controller.updateSyncProgress(taskId, 1L, "agent-stale", "{\"offset\":1}"));
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, wrongAgentCp.getErrorCode());

        // Matching epoch & agentId succeeds and forwards runEpoch to atomic checkpoint update
        controller.updateSyncProgress(taskId, 1L, "agent-curr", "{\"offset\":42}");
        verify(mockTaskService).updateSyncProgress(
                org.mockito.ArgumentMatchers.eq(taskOid),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(1L));

        // Unprotected task passing runEpoch=0 (e.g., stale client query) falls back to 2-arg updateSyncProgress
        String lazyTaskId = new ObjectId().toHexString();
        controller.updateSyncProgress(lazyTaskId, 0L, "agent-curr", "{\"offset\":7}");
        verify(mockTaskService).updateSyncProgress(
                org.mockito.ArgumentMatchers.eq(MongoUtils.toObjectId(lazyTaskId)),
                org.mockito.ArgumentMatchers.any());
    }

    @Test
    void inactivePolicyNeverBlocksTimeoutRescheduleAndUnstartedEpochCanBeReleased() {
        registerCompatibleAgent("agent-a");
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(500_000L).build()))
                .build(), mock(UserDetail.class));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("sync");

        // protectedRunActive=false, currentRunEpoch=0 -> heartbeat timeout reschedule must NOT be blocked!
        assertFalse(guardService.shouldBlockTimeoutReschedule(taskDto));
        assertEquals(TaskThrottlePolicyEntity.STOP_GATE_NONE,
                guardService.findPolicyByTaskId(taskId).getStopGateStatus());

        // Scheduling authorizes runEpoch=1, then fails before WAIT_RUN -> releaseUnstartedEpoch restores clean scheduling
        TaskThrottleExecutionGuardService.AuthorizationDecision auth =
                guardService.authorizeStartOrTakeover(taskDto, "agent-a");
        assertTrue(auth.allowed());
        assertTrue(auth.protectedRun());
        assertTrue(guardService.releaseUnstartedEpoch(taskId, auth.runEpoch(), "agent-a", "start aborted"));
        assertFalse(guardService.shouldBlockTimeoutReschedule(taskDto));

        TaskThrottleExecutionGuardService.AuthorizationDecision retryAuth =
                guardService.authorizeStartOrTakeover(taskDto, "agent-a");
        assertTrue(retryAuth.allowed());
        assertEquals(2L, retryAuth.runEpoch());
    }

    @Test
    void agentUploadStopEvidenceIgnoresStaleOrDeletedTaskIdempotentlyWithoutFailingManualStrictness() {
        String missingTaskId = new ObjectId().toHexString();
        var missingRes = agentController.uploadStopEvidence(TaskThrottleStopEvidenceDto.builder()
                .taskId(missingTaskId)
                .oldAgentId("agent-a")
                .oldRunEpoch(1L)
                .evidenceRef("deleted-task-stop")
                .writeSettled(true)
                .build());
        assertNotNull(missingRes);
        assertNull(missingRes.getData());

        // Stale epoch against an existing policy is also acknowledged idempotently by agent endpoint
        registerCompatibleAgent("agent-a");
        policyService.updatePolicy("migrate", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), mock(UserDetail.class));
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("migrate");
        assertEquals(1L, guardService.authorizeStartOrTakeover(taskDto, "agent-a").runEpoch());

        var staleRes = agentController.uploadStopEvidence(TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId("agent-a")
                .oldRunEpoch(99L)
                .evidenceRef("stale-agent-stop")
                .writeSettled(true)
                .build());
        assertNotNull(staleRes);
        assertNull(staleRes.getData());
    }

    @Test
    void releaseUnstartedEpochIfPresentHandlesAttrsAndPolicyFallback() {
        registerCompatibleAgent("agent-a");
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).bytesPerSec(500_000L).build()))
                .build(), mock(UserDetail.class));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("sync");
        taskDto.setAgentId("agent-a");

        TaskThrottleExecutionGuardService.AuthorizationDecision auth1 = guardService.authorizeStartOrTakeover(taskDto, "agent-a");
        assertTrue(auth1.allowed());
        taskDto.setAttrs(new java.util.HashMap<>(Map.of("throttleRunEpoch", auth1.runEpoch(), "throttleProtected", true)));
        assertTrue(guardService.releaseUnstartedEpochIfPresent(taskDto, "sendStartMsg failed"));

        TaskThrottleExecutionGuardService.AuthorizationDecision auth2 = guardService.authorizeStartOrTakeover(taskDto, "agent-a");
        assertTrue(auth2.allowed());
        assertEquals(auth1.runEpoch() + 1L, auth2.runEpoch());

        // Also supports WAIT_RUN pause/timeout when caller TaskDto only carries id & agentId
        registerCompatibleAgent("agent-b");
        TaskDto minimalDto = new TaskDto();
        minimalDto.setId(taskOid);
        minimalDto.setAgentId("agent-a");
        assertTrue(guardService.releaseUnstartedEpochIfPresent(minimalDto, "WAIT_RUN paused"));
        assertTrue(guardService.authorizeStartOrTakeover(taskDto, "agent-b").allowed());
    }

    @Test
    void agentStopEvidenceRequiresValidSignatureCallerAuthorizationAndPreventsKeyHijack() {
        UserDetail tenantAgentCaller = new UserDetail("u-tenant-1", "tenant-1", "agent-user", "pwd", List.of());
        tenantAgentCaller.setAuthType(AuthType.ACCESS_CODE.getValue());
        UserDetail webSessionCaller = new UserDetail("u-tenant-1", "tenant-1", "web-user", "pwd", List.of());
        webSessionCaller.setAuthType(AuthType.USERNAME_LOGIN.getValue());
        UserDetail otherTenantCaller = new UserDetail("u-tenant-2", "tenant-2", "evil-user", "pwd", List.of());
        otherTenantCaller.setAuthType(AuthType.ACCESS_CODE.getValue());

        TaskServiceImpl mockTaskSvc = mock(TaskServiceImpl.class);
        TaskDto taskDto = new TaskDto();
        taskDto.setId(taskOid);
        taskDto.setSyncType("sync");
        taskDto.setCustomId("tenant-1");
        taskDto.setUserId("u-tenant-1");
        when(mockTaskSvc.checkExistById(eq(taskOid), eq(tenantAgentCaller))).thenReturn(taskDto);
        when(mockTaskSvc.checkExistById(eq(taskOid), eq(otherTenantCaller))).thenReturn(null);
        guardService.setTaskService(mockTaskSvc);

        // Active running Worker with singletonLock="lock-v1"
        Worker worker = new Worker();
        worker.setId(new ObjectId());
        worker.setProcessId("agent-sec-1");
        worker.setCustomId("tenant-1");
        worker.setUserId("u-tenant-1");
        worker.setSingletonLock("lock-v1");
        mongo.ops().insert(worker);

        // 1. Web user session cannot register capabilities or submit agent stop evidence
        KeyPair evilKp = AgentThrottleSignature.generateKeyPair();
        String evilPub = AgentThrottleSignature.encodePublicKey(evilKp.getPublic());
        BizException webCapEx = assertThrows(BizException.class, () -> guardService.registerCapabilities(
                AgentThrottleCapabilities.builder()
                        .agentId("agent-sec-1")
                        .throttleSupported(true)
                        .meterVersion(ThrottleConstants.METER_VERSION)
                        .reportedAt(FIXED_NOW)
                        .publicKey(evilPub)
                        .registrationSignature(AgentThrottleSignature.sign(
                                evilKp.getPrivate(),
                                AgentThrottleSignature.capabilityPayload("agent-sec-1", FIXED_NOW, evilPub)))
                        .build(),
                webSessionCaller));
        assertEquals("NotAuthorized", webCapEx.getErrorCode());

        // 2. Legitimate agent registers capability with Ed25519 public key
        KeyPair realKp = AgentThrottleSignature.generateKeyPair();
        String realPub = AgentThrottleSignature.encodePublicKey(realKp.getPublic());
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-sec-1")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync"))
                .reportedAt(FIXED_NOW)
                .publicKey(realPub)
                .registrationSignature(AgentThrottleSignature.sign(
                        realKp.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-sec-1", FIXED_NOW, realPub)))
                .build(), tenantAgentCaller);

        // 3. Same-tenant attacker with ACCESS_CODE cannot hijack active agent's public key while singletonLock is unchanged
        BizException hijackEx = assertThrows(BizException.class, () -> guardService.registerCapabilities(
                AgentThrottleCapabilities.builder()
                        .agentId("agent-sec-1")
                        .throttleSupported(true)
                        .meterVersion(ThrottleConstants.METER_VERSION)
                        .reportedAt(FIXED_NOW)
                        .publicKey(evilPub)
                        .registrationSignature(AgentThrottleSignature.sign(
                                evilKp.getPrivate(),
                                AgentThrottleSignature.capabilityPayload("agent-sec-1", FIXED_NOW, evilPub)))
                        .build(),
                tenantAgentCaller));
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, hijackEx.getErrorCode());

        // Enable policy and authorize epoch=1 (freezes realPub on policy.currentAgentPublicKey)
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.FULL, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), tenantAgentCaller);
        assertEquals(1L, guardService.authorizeStartOrTakeover(taskDto, "agent-sec-1").runEpoch());

        // 4. Unsigned forged stop evidence from same-tenant ACCESS_CODE token is rejected
        TaskThrottleStopEvidenceDto unsigned = TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId("agent-sec-1")
                .oldRunEpoch(1L)
                .evidenceRef("forged-1")
                .observedAt(FIXED_NOW)
                .writeSettled(true)
                .build();
        BizException unsignedEx = assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(unsigned, false, tenantAgentCaller));
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, unsignedEx.getErrorCode());

        // 5. Wrong-key signature is rejected
        TaskThrottleStopEvidenceDto wrongKeyEv = TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId("agent-sec-1")
                .oldRunEpoch(1L)
                .evidenceRef("forged-2")
                .observedAt(FIXED_NOW)
                .writeSettled(true)
                .build();
        wrongKeyEv.setAgentSignature(AgentThrottleSignature.sign(
                evilKp.getPrivate(), AgentThrottleSignature.stopEvidencePayload(wrongKeyEv)));
        BizException wrongKeyEx = assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(wrongKeyEv, false, tenantAgentCaller));
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, wrongKeyEx.getErrorCode());

        // 6. Cross-tenant caller and web session caller are both rejected even with a valid signature
        TaskThrottleStopEvidenceDto validSigned = TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId("agent-sec-1")
                .oldRunEpoch(1L)
                .evidenceRef("real-stop-1")
                .observedAt(FIXED_NOW)
                .source(TaskThrottleStopEvidenceDto.SOURCE_OPERATOR_MANUAL) // attacker attempts source spoofing
                .submittedBy("spoofed-admin")
                .processExited(false)
                .writeSettled(true)
                .build();
        validSigned.setAgentSignature(AgentThrottleSignature.sign(
                realKp.getPrivate(), AgentThrottleSignature.stopEvidencePayload(validSigned)));

        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(validSigned, false, otherTenantCaller)).getErrorCode());
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(validSigned, false, webSessionCaller)).getErrorCode());

        // 7. Tampering with writeSettled after signing (false -> true) fails signature check
        TaskThrottleStopEvidenceDto tampered = TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId)
                .oldAgentId("agent-sec-1")
                .oldRunEpoch(1L)
                .evidenceRef("tampered-1")
                .observedAt(FIXED_NOW)
                .writeSettled(false)
                .build();
        tampered.setAgentSignature(AgentThrottleSignature.sign(
                realKp.getPrivate(), AgentThrottleSignature.stopEvidencePayload(tampered)));
        tampered.setWriteSettled(true);
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(tampered, false, tenantAgentCaller)).getErrorCode());

        // 8. Even after a process restart updates Worker.singletonLock and registers a new key,
        // the new key CANNOT forge graceful stop evidence for the prior frozen epoch=1
        mongo.ops().updateFirst(
                Query.query(Criteria.where("_id").is(worker.getId())),
                new org.springframework.data.mongodb.core.query.Update().set("singletonLock", "lock-v2"),
                Worker.class);
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-sec-1")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync"))
                .reportedAt(FIXED_NOW + 1000L)
                .publicKey(evilPub)
                .registrationSignature(AgentThrottleSignature.sign(
                        evilKp.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-sec-1", FIXED_NOW + 1000L, evilPub)))
                .build(), tenantAgentCaller);
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(wrongKeyEv, false, tenantAgentCaller)).getErrorCode());

        // 9. Genuine executing agent holding realKp succeeds, and TM forces source=AGENT_GRACEFUL_STOP & submittedBy=agent:<id>
        TaskThrottleStopEvidenceEntity saved = guardService.submitStopEvidence(validSigned, false, tenantAgentCaller);
        assertNotNull(saved);
        assertEquals(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP, saved.getSource());
        assertEquals("agent:agent-sec-1", saved.getSubmittedBy());
        assertFalse(saved.isConsumed());

        // 10. Additional guard coverage: missing/invalid signature on registerCapabilities, cross-tenant cap registration,
        // authorized key rotation with previousKeyRotationSignature, and missing bound publicKey on policy
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, assertThrows(BizException.class,
                () -> guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                        .agentId("agent-no-key").throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                        .build(), tenantAgentCaller)).getErrorCode());
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, assertThrows(BizException.class,
                () -> guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                        .agentId("agent-bad-sig").throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                        .reportedAt(FIXED_NOW).publicKey(realPub).registrationSignature("bad-sig")
                        .build(), tenantAgentCaller)).getErrorCode());
        assertEquals("NotAuthorized", assertThrows(BizException.class,
                () -> guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                        .agentId("agent-sec-1").throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                        .reportedAt(FIXED_NOW).publicKey(evilPub)
                        .registrationSignature(AgentThrottleSignature.sign(
                                evilKp.getPrivate(),
                                AgentThrottleSignature.capabilityPayload("agent-sec-1", FIXED_NOW, evilPub)))
                        .build(), otherTenantCaller)).getErrorCode());

        // Authorized rotation while same singletonLock ("lock-v2") is active using previousKeyRotationSignature
        KeyPair rotatedKp = AgentThrottleSignature.generateKeyPair();
        String rotatedPub = AgentThrottleSignature.encodePublicKey(rotatedKp.getPublic());
        String rotSig = AgentThrottleSignature.sign(
                evilKp.getPrivate(), AgentThrottleSignature.keyRotationPayload("agent-sec-1", evilPub, rotatedPub));
        assertNotNull(guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-sec-1").throttleSupported(true).meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync")).reportedAt(FIXED_NOW + 2000L).publicKey(rotatedPub)
                .registrationSignature(AgentThrottleSignature.sign(
                        rotatedKp.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-sec-1", FIXED_NOW + 2000L, rotatedPub)))
                .previousKeyRotationSignature(rotSig)
                .build(), tenantAgentCaller));
        assertEquals(rotatedPub, guardService.getAgentPublicKey("agent-sec-1"));
        assertNull(guardService.getAgentPublicKey(" "));

        // Policy without bound public key rejects agent stop evidence
        ObjectId legacyOid = MongoUtils.toObjectId("65f000000000000000000988");
        String legacyTaskId = legacyOid.toHexString();
        mongo.ops().insert(TaskThrottlePolicyEntity.builder()
                .id(TaskThrottlePolicyEntity.buildTaskKey("tenant-1", "sync", legacyTaskId))
                .tenantId("tenant-1").taskKind("sync").taskId(legacyTaskId)
                .currentRunEpoch(1L).currentAgentId("agent-legacy-run").protectedRunActive(true)
                .build());
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, assertThrows(BizException.class,
                () -> guardService.submitStopEvidence(TaskThrottleStopEvidenceDto.builder()
                        .taskId(legacyTaskId).oldAgentId("agent-legacy-run").oldRunEpoch(1L)
                        .evidenceRef("no-key-ev").writeSettled(true).build(), false)).getErrorCode());
    }

    @Test
    void lazyActivationCheckpointGraceAllowsFirstAndReEnabledProtectionUntilReceiptOrExpiryAndDeltaSeqNeverFallsBackToClock() {
        registerCompatibleAgent("agent-lazy");

        // Global deltaSeq allocated from Mongo $inc is strictly monotonic; Mongo failures MUST fail fast instead of falling back to wall-clock
        long s1 = TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(mongo.ops());
        long s2 = TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(mongo.ops());
        assertEquals(s1 + 1L, s2, "Mongo $inc deltaSeq must strictly increment by 1");
        org.springframework.data.mongodb.core.MongoOperations brokenMongo = mock(org.springframework.data.mongodb.core.MongoOperations.class);
        when(brokenMongo.findAndModify(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                eq(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class)))
                .thenThrow(new RuntimeException("mongo down"));
        assertThrows(RuntimeException.class, () -> TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(brokenMongo));

        // MongoDB 4.0/4.1 concurrent upsert DuplicateKeyException MUST retry automatically and succeed
        org.springframework.data.mongodb.core.MongoOperations retryMongo = mock(org.springframework.data.mongodb.core.MongoOperations.class);
        when(retryMongo.findAndModify(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                eq(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class)))
                .thenThrow(new org.springframework.dao.DuplicateKeyException("E11000 duplicate key on deltaSeq"))
                .thenReturn(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.builder()
                        .id(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.KEY_DELTA_SEQ).seq(7L).build());
        assertEquals(7L, TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(retryMongo));

        // Simulate running task with no prior policy -> lazy activation sets epoch=1, lazyActivatedAt=FIXED_NOW, targetVersion=1
        TaskServiceImpl mockTaskSvc = mock(TaskServiceImpl.class);
        TaskDto runningTask = new TaskDto();
        runningTask.setId(taskOid);
        runningTask.setSyncType("migrate");
        runningTask.setType("initial_sync+cdc");
        runningTask.setStatus(TaskDto.STATUS_RUNNING);
        runningTask.setAgentId("agent-lazy");
        runningTask.setCustomId("tenant-1");
        runningTask.setUserId("u1");
        UserDetail opUser = mock(UserDetail.class);
        when(opUser.isRoot()).thenReturn(true);
        when(mockTaskSvc.checkExistById(eq(taskOid), eq(opUser))).thenReturn(runningTask);
        policyService.setTaskService(mockTaskSvc);

        policyService.updatePolicy("migrate", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), opUser);

        // 1. Within 15s grace before receipt arrives: unstamped (runEpoch=null) checkpoint from same/unspecified agent is allowed (returns false)
        assertFalse(guardService.validateCheckpointWrite(taskId, null, "agent-lazy"));
        assertFalse(guardService.validateCheckpointWrite(taskId, null, null));

        // 2. Wrong agent or explicit wrong epoch is STILL rejected even during grace window!
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, assertThrows(BizException.class,
                () -> guardService.validateCheckpointWrite(taskId, null, "agent-other")).getErrorCode());
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, assertThrows(BizException.class,
                () -> guardService.validateCheckpointWrite(taskId, 0L, "agent-lazy")).getErrorCode());

        // 3. Once grace window expires (> 15s), runEpoch=null is rejected
        TaskThrottleExecutionGuardService laterGuard = new TaskThrottleExecutionGuardService(
                mongo.ops(), Clock.fixed(Instant.ofEpochMilli(FIXED_NOW + 20_000L), ZoneOffset.UTC));
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, assertThrows(BizException.class,
                () -> laterGuard.validateCheckpointWrite(taskId, null, "agent-lazy")).getErrorCode());

        // 4. Once receipt advances appliedVersion >= 1, runEpoch=null is immediately rejected even within 15s
        mongo.ops().updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new org.springframework.data.mongodb.core.query.Update().set("appliedVersion", 1L),
                TaskThrottlePolicyEntity.class);
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, assertThrows(BizException.class,
                () -> guardService.validateCheckpointWrite(taskId, null, "agent-lazy")).getErrorCode());
        assertTrue(guardService.validateCheckpointWrite(taskId, 1L, "agent-lazy"));

        // 5. Re-enable protection on a running task that previously had epoch=2 & appliedVersion=3, disabled & restarted unprotected
        mongo.ops().updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("currentRunEpoch", 2L)
                        .set("desiredVersion", 3L)
                        .set("appliedVersion", 3L)
                        .set("protectedRunActive", false)
                        .set("lazyActivatedAt", 0L)
                        .set("lazyActivatedTargetVersion", 0L),
                TaskThrottlePolicyEntity.class);
        policyService.updatePolicy("migrate", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(3L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(80L).build()))
                .build(), opUser);
        // Within 15s grace before v4 receipt arrives, unstamped checkpoint on epoch=2 is allowed!
        assertFalse(guardService.validateCheckpointWrite(taskId, null, "agent-lazy"));
        // Expired grace rejects
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, assertThrows(BizException.class,
                () -> laterGuard.validateCheckpointWrite(taskId, null, "agent-lazy")).getErrorCode());
        // Once v4 receipt arrives, unstamped checkpoint is rejected immediately and runEpoch=2 is enforced
        mongo.ops().updateFirst(
                Query.query(Criteria.where("taskId").is(taskId)),
                new org.springframework.data.mongodb.core.query.Update().set("appliedVersion", 4L),
                TaskThrottlePolicyEntity.class);
        assertEquals(ThrottleConstants.ERR_STALE_RUN_EPOCH, assertThrows(BizException.class,
                () -> guardService.validateCheckpointWrite(taskId, null, "agent-lazy")).getErrorCode());
        assertTrue(guardService.validateCheckpointWrite(taskId, 2L, "agent-lazy"));
    }

    @Test
    void failedEpochAdvanceLeavesStopEvidenceUnconsumedAndOvertakenDeltaSeqIsRestamped() {
        // #3638-1: If casAdvanceEpoch throws (e.g. transient Mongo error), stop evidence MUST remain unconsumed for retry
        registerCompatibleAgent("agent-fail-1");
        registerCompatibleAgent("agent-fail-2");
        TaskDto task = new TaskDto();
        task.setId(taskOid);
        task.setSyncType("sync");
        task.setType("initial_sync+cdc");
        task.setCustomId("tenant-1");
        task.setUserId("u1");
        UserDetail opUser = mock(UserDetail.class);
        when(opUser.isRoot()).thenReturn(true);
        TaskServiceImpl mockTaskSvc = mock(TaskServiceImpl.class);
        when(mockTaskSvc.checkExistById(eq(taskOid), eq(opUser))).thenReturn(task);
        policyService.setTaskService(mockTaskSvc);
        policyService.updatePolicy("sync", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), opUser);
        assertTrue(guardService.authorizeStartOrTakeover(task, "agent-fail-1").allowed());
        guardService.submitStopEvidence(TaskThrottleStopEvidenceDto.builder()
                .taskId(taskId).oldAgentId("agent-fail-1").oldRunEpoch(1L)
                .evidenceRef("ev-atomic-1").processExited(true).writeSettled(true).build(), true);

        org.springframework.data.mongodb.core.MongoOperations flakyOps =
                mock(org.springframework.data.mongodb.core.MongoOperations.class);
        org.springframework.data.mongodb.core.MongoOperations realOps = mongo.ops();
        when(flakyOps.findOne(org.mockito.ArgumentMatchers.any(), eq(TaskThrottlePolicyEntity.class)))
                .thenAnswer(inv -> realOps.findOne(inv.getArgument(0), TaskThrottlePolicyEntity.class));
        when(flakyOps.findOne(org.mockito.ArgumentMatchers.any(), eq(com.tapdata.tm.throttle.entity.AgentThrottleCapabilityEntity.class)))
                .thenAnswer(inv -> realOps.findOne(inv.getArgument(0), com.tapdata.tm.throttle.entity.AgentThrottleCapabilityEntity.class));
        when(flakyOps.find(org.mockito.ArgumentMatchers.any(), eq(com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity.class)))
                .thenAnswer(inv -> realOps.find(inv.getArgument(0), com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity.class));
        when(flakyOps.findAndModify(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), eq(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class)))
                .thenAnswer(inv -> realOps.findAndModify(inv.getArgument(0), inv.getArgument(1), inv.getArgument(2),
                        com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class));
        when(flakyOps.findAndModify(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), eq(TaskThrottlePolicyEntity.class)))
                .thenThrow(new RuntimeException("transient mongo timeout on casAdvanceEpoch"));

        TaskThrottleExecutionGuardService flakyGuard = new TaskThrottleExecutionGuardService(
                flakyOps, Clock.fixed(Instant.ofEpochMilli(FIXED_NOW), ZoneOffset.UTC));
        assertThrows(RuntimeException.class, () -> flakyGuard.authorizeStartOrTakeover(task, "agent-fail-2"));

        // Retry on healthy guard MUST succeed using the still-unconsumed stop evidence!
        TaskThrottleExecutionGuardService.AuthorizationDecision retryDecision =
                guardService.authorizeStartOrTakeover(task, "agent-fail-2");
        assertTrue(retryDecision.allowed(), "Stop evidence must stay unconsumed when casAdvanceEpoch fails");
        assertEquals(2L, retryDecision.runEpoch());

        // #3638-6: When a concurrent write overtakes allocatedSeq before commit, restampDeltaSeqIfOvertaken pushes policy past it
        TaskThrottlePolicyEntity policyBefore = guardService.findPolicyByTaskId(taskId);
        long oldSeq = policyBefore.getDeltaSeq();
        long concurrentHigherSeq = TaskThrottleExecutionGuardService.nextGlobalDeltaSeq(realOps);
        assertTrue(concurrentHigherSeq > oldSeq);
        TaskThrottleExecutionGuardService.restampDeltaSeqIfOvertaken(realOps, policyBefore.getId(), oldSeq);
        TaskThrottlePolicyEntity policyAfter = guardService.findPolicyByTaskId(taskId);
        assertTrue(policyAfter.getDeltaSeq() > concurrentHigherSeq,
                "Overtaken policy write must be re-stamped above concurrentHigherSeq so polling agents never miss it");

        // Best-effort restamp failure must NOT throw after casAdvanceEpoch/policy write has already committed
        org.springframework.data.mongodb.core.MongoOperations brokenRestampOps =
                mock(org.springframework.data.mongodb.core.MongoOperations.class);
        when(brokenRestampOps.findOne(org.mockito.ArgumentMatchers.any(), eq(com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity.class)))
                .thenThrow(new RuntimeException("transient mongo error during restamp"));
        assertDoesNotThrow(() -> TaskThrottleExecutionGuardService.restampDeltaSeqIfOvertaken(
                brokenRestampOps, policyBefore.getId(), oldSeq));
    }

    @Test
    void cloudStaticSingletonLockRestartAllowsKeyReplacementViaStartTimeAndUnmaterializedLazyEpochNeverDeadlocks() {
        UserDetail tenantCaller = new UserDetail("u-cloud", "tenant-cloud", "cloud-agent", "pwd", List.of());
        tenantCaller.setAuthType(AuthType.ACCESS_CODE.getValue());

        // 1. Cloud static singletonLock from env: same startTime rejects unsigned key replacement,
        //    but a genuine JVM restart that advances Worker.startTime allows registering the new process key
        Worker cloudWorker = new Worker();
        cloudWorker.setId(new ObjectId());
        cloudWorker.setProcessId("agent-cloud-static");
        cloudWorker.setCustomId("tenant-cloud");
        cloudWorker.setUserId("u-cloud");
        cloudWorker.setSingletonLock("cloud-fixed-env-lock");
        cloudWorker.setStartTime(1_000L);
        mongo.ops().insert(cloudWorker);

        KeyPair kp1 = AgentThrottleSignature.generateKeyPair();
        String pub1 = AgentThrottleSignature.encodePublicKey(kp1.getPublic());
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-cloud-static")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate"))
                .reportedAt(FIXED_NOW)
                .publicKey(pub1)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp1.getPrivate(), AgentThrottleSignature.capabilityPayload("agent-cloud-static", FIXED_NOW, pub1)))
                .build(), tenantCaller);

        KeyPair kp2 = AgentThrottleSignature.generateKeyPair();
        String pub2 = AgentThrottleSignature.encodePublicKey(kp2.getPublic());
        // Same singletonLock AND same startTime -> rejected without rotation signature
        assertEquals(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED, assertThrows(BizException.class,
                () -> guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                        .agentId("agent-cloud-static")
                        .throttleSupported(true)
                        .meterVersion(ThrottleConstants.METER_VERSION)
                        .supportedTaskKinds(Set.of("sync", "migrate"))
                        .reportedAt(FIXED_NOW + 500L)
                        .publicKey(pub2)
                        .registrationSignature(AgentThrottleSignature.sign(
                                kp2.getPrivate(), AgentThrottleSignature.capabilityPayload("agent-cloud-static", FIXED_NOW + 500L, pub2)))
                        .build(), tenantCaller)).getErrorCode());

        // Process restarts with same env singletonLock ("cloud-fixed-env-lock"), advancing Worker.startTime via singleton-lock handshake
        mongo.ops().updateFirst(
                Query.query(Criteria.where("_id").is(cloudWorker.getId())),
                new org.springframework.data.mongodb.core.query.Update().set("startTime", 2_000L),
                Worker.class);
        assertNotNull(guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-cloud-static")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate"))
                .reportedAt(FIXED_NOW + 1_000L)
                .publicKey(pub2)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp2.getPrivate(), AgentThrottleSignature.capabilityPayload("agent-cloud-static", FIXED_NOW + 1_000L, pub2)))
                .build(), tenantCaller));
        assertEquals(pub2, guardService.getAgentPublicKey("agent-cloud-static"));

        // 2. Running task enables throttling (lazy activation), then stops or restarts BEFORE Agent pulls delta / materializes runtime
        TaskServiceImpl mockTaskSvc = mock(TaskServiceImpl.class);
        ObjectId lazyTaskOid = MongoUtils.toObjectId("65f000000000000000000991");
        String lazyTaskId = lazyTaskOid.toHexString();
        TaskDto lazyTask = new TaskDto();
        lazyTask.setId(lazyTaskOid);
        lazyTask.setSyncType("migrate");
        lazyTask.setType("initial_sync+cdc");
        lazyTask.setStatus(TaskDto.STATUS_RUNNING);
        lazyTask.setAgentId("agent-cloud-static");
        lazyTask.setCustomId("tenant-cloud");
        lazyTask.setUserId("u-cloud");
        UserDetail opUser = mock(UserDetail.class);
        when(opUser.isRoot()).thenReturn(true);
        when(mockTaskSvc.checkExistById(eq(lazyTaskOid), eq(opUser))).thenReturn(lazyTask);
        policyService.setTaskService(mockTaskSvc);

        policyService.updatePolicy("migrate", lazyTaskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), opUser);
        assertTrue(TaskThrottleExecutionGuardService.isUnmaterializedLazyActivation(guardService.findPolicyByTaskId(lazyTaskId)));

        // While task is still actively RUNNING (neither stopped nor heartbeat-timed-out), authorizeStartOrTakeover must NOT prematurely bump epoch=1!
        assertFalse(guardService.authorizeStartOrTakeover(lazyTask, "agent-cloud-static").allowed());
        assertEquals(1L, guardService.findPolicyByTaskId(lazyTaskId).getCurrentRunEpoch());

        // Case A: Task stopped before runtime materialized and re-enters SCHEDULING -> allowed to advance to epoch=2 without stop evidence!
        lazyTask.setStatus(TaskDto.STATUS_SCHEDULING);
        TaskThrottleExecutionGuardService.AuthorizationDecision afterStop =
                guardService.authorizeStartOrTakeover(lazyTask, "agent-cloud-static");
        assertTrue(afterStop.allowed());
        assertEquals(2L, afterStop.runEpoch());

        // Case B: Simulate another lazy activation while RUNNING, then engine restarts / heartbeat times out -> shouldBlockTimeoutReschedule releases cleanly
        mongo.ops().updateFirst(
                Query.query(Criteria.where("taskId").is(lazyTaskId)),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("lazyActivatedAt", FIXED_NOW)
                        .set("lazyActivatedTargetVersion", 1L),
                TaskThrottlePolicyEntity.class);
        lazyTask.setStatus(TaskDto.STATUS_RUNNING);
        assertFalse(guardService.shouldBlockTimeoutReschedule(lazyTask));
        TaskThrottleExecutionGuardService.AuthorizationDecision restarted =
                guardService.authorizeStartOrTakeover(lazyTask, "agent-cloud-static");
        assertTrue(restarted.allowed());
        assertEquals(3L, restarted.runEpoch());

        // Now simulate materialized runtime (lazyActivatedAt == 0 on authorized epoch=3) -> missing stop evidence MUST block!
        assertFalse(TaskThrottleExecutionGuardService.isUnmaterializedLazyActivation(guardService.findPolicyByTaskId(lazyTaskId)));
        assertTrue(guardService.shouldBlockTimeoutReschedule(lazyTask));
        assertFalse(guardService.authorizeStartOrTakeover(lazyTask, "agent-cloud-static").allowed());

        // 3. B1(a) & B1(b): Verified key rotation refreshes bound currentAgentPublicKey on active protected runs so subsequent
        //    stop evidence signed with the rotated key succeeds, AND another Agent can immediately start the task!
        registerCompatibleAgent("agent-handover-target");
        KeyPair kp3 = AgentThrottleSignature.generateKeyPair();
        String pub3 = AgentThrottleSignature.encodePublicKey(kp3.getPublic());
        String rotSig2To3 = AgentThrottleSignature.sign(
                kp2.getPrivate(), AgentThrottleSignature.keyRotationPayload("agent-cloud-static", pub2, pub3));
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-cloud-static")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate"))
                .reportedAt(FIXED_NOW + 2_000L)
                .publicKey(pub3)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp3.getPrivate(), AgentThrottleSignature.capabilityPayload("agent-cloud-static", FIXED_NOW + 2_000L, pub3)))
                .previousKeyRotationSignature(rotSig2To3)
                .build(), tenantCaller);
        assertEquals(pub3, guardService.findPolicyByTaskId(lazyTaskId).getCurrentAgentPublicKey(),
                "Verified key rotation must update currentAgentPublicKey on active protected policies owned by that Agent");

        when(mockTaskSvc.checkExistById(eq(lazyTaskOid), eq(tenantCaller))).thenReturn(lazyTask);
        TaskThrottleStopEvidenceDto gracefulStopEv = TaskThrottleStopEvidenceDto.builder()
                .taskId(lazyTaskId)
                .oldAgentId("agent-cloud-static")
                .oldRunEpoch(3L)
                .evidenceRef("graceful-after-rotate")
                .observedAt(FIXED_NOW + 3_000L)
                .writeSettled(true)
                .build();
        gracefulStopEv.setAgentSignature(AgentThrottleSignature.sign(
                kp3.getPrivate(), AgentThrottleSignature.stopEvidencePayload(gracefulStopEv)));
        assertNotNull(guardService.submitStopEvidence(gracefulStopEv, false, tenantCaller));
        lazyTask.setStatus(TaskDto.STATUS_SCHEDULING);
        TaskThrottleExecutionGuardService.AuthorizationDecision handover =
                guardService.authorizeStartOrTakeover(lazyTask, "agent-handover-target");
        assertTrue(handover.allowed(), "Graceful stop evidence must unlock task startup on another Agent");
        assertEquals(4L, handover.runEpoch());
    }

    @Test
    void startupResumeAdvancesEpochConsumesGracefulEvidenceSupportsCrashRestartAndBlocksSupersededProcessOrReassignedTask() {
        UserDetail callerA = new UserDetail("u-resume", "tenant-resume", "agent-a", "pwd", List.of());
        callerA.setAuthType(AuthType.ACCESS_CODE.getValue());
        registerCompatibleAgent("agent-b");

        Worker workerA = new Worker();
        workerA.setId(new ObjectId());
        workerA.setProcessId("agent-resume-a");
        workerA.setCustomId("tenant-resume");
        workerA.setUserId("u-resume");
        workerA.setSingletonLock("lock-p1");
        workerA.setStartTime(10_000L);
        mongo.ops().insert(workerA);

        // Process P1 starts with persisted keyPair kpShared and session-p1
        KeyPair kpShared = AgentThrottleSignature.generateKeyPair();
        String pubShared = AgentThrottleSignature.encodePublicKey(kpShared.getPublic());
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-resume-a")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate"))
                .reportedAt(FIXED_NOW)
                .publicKey(pubShared)
                .processSessionId("session-p1")
                .registrationSignature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-resume-a", FIXED_NOW, pubShared, "session-p1")))
                .build(), callerA);

        ObjectId resumeOid = MongoUtils.toObjectId("65f000000000000000000995");
        String resumeTaskId = resumeOid.toHexString();
        TaskDto runningTask = new TaskDto();
        runningTask.setId(resumeOid);
        runningTask.setSyncType("sync");
        runningTask.setType("initial_sync+cdc");
        runningTask.setStatus(TaskDto.STATUS_SCHEDULING);
        runningTask.setAgentId("agent-resume-a");
        runningTask.setCustomId("tenant-resume");
        runningTask.setUserId("u-resume");
        TaskServiceImpl mockTaskSvc = mock(TaskServiceImpl.class);
        when(mockTaskSvc.checkExistById(eq(resumeOid), eq(callerA))).thenReturn(runningTask);
        when(mockTaskSvc.findById(eq(resumeOid))).thenReturn(runningTask);
        when(mockTaskSvc.update(org.mockito.ArgumentMatchers.any(Query.class),
                org.mockito.ArgumentMatchers.any(org.springframework.data.mongodb.core.query.Update.class)))
                .thenReturn(com.mongodb.client.result.UpdateResult.acknowledged(1L, 1L, null));
        guardService.setTaskService(mockTaskSvc);
        policyService.setTaskService(mockTaskSvc);

        UserDetail rootOp = mock(UserDetail.class);
        when(rootOp.isRoot()).thenReturn(true);
        when(mockTaskSvc.checkExistById(eq(resumeOid), eq(rootOp))).thenReturn(runningTask);
        policyService.updatePolicy("sync", resumeTaskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                .build(), rootOp);
        assertEquals(1L, guardService.authorizeStartOrTakeover(runningTask, "agent-resume-a").runEpoch());
        runningTask.setStatus(TaskDto.STATUS_RUNNING);

        // [Case 1] Graceful restart: P1 emits stop evidence for (agent-resume-a, epoch=1), leaving task RUNNING on TM;
        //          restarted process P2 registers new session-p2, calls resume-authorize -> advances to epoch=2 & consumes epoch=1 evidence!
        TaskThrottleStopEvidenceDto p1StopEv = TaskThrottleStopEvidenceDto.builder()
                .taskId(resumeTaskId)
                .oldAgentId("agent-resume-a")
                .oldRunEpoch(1L)
                .evidenceRef("p1-graceful-stop")
                .observedAt(FIXED_NOW)
                .writeSettled(true)
                .build();
        p1StopEv.setAgentSignature(AgentThrottleSignature.sign(
                kpShared.getPrivate(), AgentThrottleSignature.stopEvidencePayload(p1StopEv)));
        TaskThrottleStopEvidenceEntity savedEv1 = guardService.submitStopEvidence(p1StopEv, false, callerA);
        assertFalse(savedEv1.isConsumed());

        // P2 restarts on same host (reusing kpShared, advancing Worker lock-p2@20_000L and registering session-p2)
        mongo.ops().updateFirst(
                Query.query(Criteria.where("_id").is(workerA.getId())),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("singletonLock", "lock-p2").set("startTime", 20_000L),
                Worker.class);
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-resume-a")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate"))
                .reportedAt(FIXED_NOW + 1_000L)
                .publicKey(pubShared)
                .processSessionId("session-p2")
                .registrationSignature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-resume-a", FIXED_NOW + 1_000L, pubShared, "session-p2")))
                .build(), callerA);

        // [Case 5] Superseded process P1 (even holding the SAME persisted private key!) calling resume-authorize with stale session-p1 / lock-p1 MUST be rejected!
        var staleP1Req = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(1L)
                .singletonLock("lock-p1")
                .processSessionId("session-p1")
                .requestedAt(FIXED_NOW + 1_500L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 1L, "lock-p1", "session-p1", FIXED_NOW + 1_500L)))
                .build();
        var staleP1Resp = agentController.resumeAuthorize(staleP1Req).getData();
        assertFalse(staleP1Resp.isAllowed(), "Superseded process P1 must be rejected even with shared persisted private key");
        assertFalse(staleP1Resp.isRetryable());
        assertEquals(1L, guardService.findPolicyByTaskId(resumeTaskId).getCurrentRunEpoch());

        // [R3] Clock skew > 5m returns retryable=true so crash-restarted Agent recovers once NTP syncs
        var skewedReq = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(1L)
                .singletonLock("lock-p2")
                .processSessionId("session-p2")
                .requestedAt(FIXED_NOW + 600_000L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 1L, "lock-p2", "session-p2", FIXED_NOW + 600_000L)))
                .build();
        var skewedResp = agentController.resumeAuthorize(skewedReq).getData();
        assertFalse(skewedResp.isAllowed());
        assertTrue(skewedResp.isRetryable(), "Clock skew outside 5m window must be retryable rather than permanent");

        // Genuine process P2 calls resume-authorize -> advances epoch 1 -> 2 AND consumes savedEv1!
        var p2Req1 = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(1L)
                .singletonLock("lock-p2")
                .processSessionId("session-p2")
                .requestedAt(FIXED_NOW + 2_000L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 1L, "lock-p2", "session-p2", FIXED_NOW + 2_000L)))
                .build();
        var p2Resp1 = agentController.resumeAuthorize(p2Req1).getData();
        assertTrue(p2Resp1.isAllowed());
        assertTrue(p2Resp1.isProtectedRun());
        assertEquals(2L, p2Resp1.getRunEpoch());
        TaskThrottleStopEvidenceEntity reloadedEv1 = mongo.ops().findOne(
                Query.query(Criteria.where("_id").is(savedEv1.getId())), TaskThrottleStopEvidenceEntity.class);
        assertTrue(reloadedEv1.isConsumed(), "Prior epoch=1 stop evidence MUST be marked consumed upon local resume");
        assertEquals(2L, reloadedEv1.getConsumedByRunEpoch());
        // Simulate subsequent heartbeat timeout while P2 is running epoch=2 -> reschedule MUST be blocked!
        assertTrue(guardService.shouldBlockTimeoutReschedule(runningTask),
                "After local resume consumes old stop evidence, heartbeat timeout MUST block takeover to agent-b");
        assertFalse(guardService.authorizeStartOrTakeover(runningTask, "agent-b").allowed());

        // [R1] While queued on engine startup with snapshot expectedRunEpoch=2, user restarts the task normally to epoch=3;
        //      the stale queued resume entry (expectedRunEpoch=2) arrives afterwards -> MUST be rejected non-retryably,
        //      epoch stays 3, and the running epoch=3 instance is NEVER fenced!
        TaskThrottleStopEvidenceDto userStopEv2 = TaskThrottleStopEvidenceDto.builder()
                .taskId(resumeTaskId)
                .oldAgentId("agent-resume-a")
                .oldRunEpoch(2L)
                .evidenceRef("user-restart-stop-ev2")
                .observedAt(FIXED_NOW + 2_200L)
                .writeSettled(true)
                .build();
        userStopEv2.setAgentSignature(AgentThrottleSignature.sign(
                kpShared.getPrivate(), AgentThrottleSignature.stopEvidencePayload(userStopEv2)));
        guardService.submitStopEvidence(userStopEv2, false, callerA);
        runningTask.setStatus(TaskDto.STATUS_SCHEDULING);
        var normalRestartDecision = guardService.authorizeStartOrTakeover(runningTask, "agent-resume-a");
        assertTrue(normalRestartDecision.allowed());
        assertEquals(3L, normalRestartDecision.runEpoch());
        runningTask.setStatus(TaskDto.STATUS_RUNNING);

        var staleQueuedReq = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(2L)
                .singletonLock("lock-p2")
                .processSessionId("session-p2")
                .requestedAt(FIXED_NOW + 2_500L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 2L, "lock-p2", "session-p2", FIXED_NOW + 2_500L)))
                .build();
        var staleQueuedResp = agentController.resumeAuthorize(staleQueuedReq).getData();
        assertFalse(staleQueuedResp.isAllowed(), "Stale queued startup resume with expectedRunEpoch=2 must be rejected when task already runs at epoch=3");
        assertFalse(staleQueuedResp.isRetryable());
        assertEquals(3L, guardService.findPolicyByTaskId(resumeTaskId).getCurrentRunEpoch(),
                "Rejected stale resume request must NOT advance currentRunEpoch underneath running epoch=3");
        var deltaForP2 = agentController.pullDelta("agent-resume-a", 0L).getData();
        var dirForTask = deltaForP2.getDirectives().stream()
                .filter(d -> resumeTaskId.equals(d.getTaskId()))
                .findFirst().orElseThrow();
        assertEquals(3L, dirForTask.getAuthorizedRunEpoch());
        assertFalse(dirForTask.isFenced(), "Running epoch=3 instance on agent-resume-a must NOT be fenced");

        // [Case 2] Crash restart (NO stop evidence exists for epoch=3): new process P3 registers & resumes -> advances epoch 3 -> 4 cleanly!
        mongo.ops().updateFirst(
                Query.query(Criteria.where("_id").is(workerA.getId())),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("singletonLock", "lock-p3").set("startTime", 30_000L),
                Worker.class);
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId("agent-resume-a")
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate"))
                .reportedAt(FIXED_NOW + 3_000L)
                .publicKey(pubShared)
                .processSessionId("session-p3")
                .registrationSignature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.capabilityPayload("agent-resume-a", FIXED_NOW + 3_000L, pubShared, "session-p3")))
                .build(), callerA);

        // [R4] Missing active Worker document when workerSessionLock is registered must NOT silently skip fingerprint check
        mongo.ops().updateFirst(
                Query.query(Criteria.where("_id").is(workerA.getId())),
                new org.springframework.data.mongodb.core.query.Update().set("deleted", true),
                Worker.class);
        var p3CrashReq = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(3L)
                .singletonLock("lock-p3")
                .processSessionId("session-p3")
                .requestedAt(FIXED_NOW + 3_500L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 3L, "lock-p3", "session-p3", FIXED_NOW + 3_500L)))
                .build();
        var missingWorkerResp = agentController.resumeAuthorize(p3CrashReq).getData();
        assertFalse(missingWorkerResp.isAllowed());
        assertTrue(missingWorkerResp.isRetryable(), "Missing Worker record must block with retryable=true instead of bypassing fingerprint check");
        mongo.ops().updateFirst(
                Query.query(Criteria.where("_id").is(workerA.getId())),
                new org.springframework.data.mongodb.core.query.Update().set("deleted", false),
                Worker.class);

        var p3CrashResp = agentController.resumeAuthorize(p3CrashReq).getData();
        assertTrue(p3CrashResp.isAllowed(), "Crash restart without prior stop evidence must advance epoch cleanly on owning Agent");
        assertEquals(4L, p3CrashResp.getRunEpoch());

        // Replaying the exact same p3CrashReq (expectedRunEpoch=3) within the 5m window is idempotently rejected!
        var replayResp = agentController.resumeAuthorize(p3CrashReq).getData();
        assertFalse(replayResp.isAllowed());
        assertFalse(replayResp.isRetryable());
        assertEquals(4L, guardService.findPolicyByTaskId(resumeTaskId).getCurrentRunEpoch());

        // Also verify matchedCount == 0 on Task.attrs update rolls back advanced epoch and rejects cleanly
        when(mockTaskSvc.update(org.mockito.ArgumentMatchers.any(Query.class),
                org.mockito.ArgumentMatchers.any(org.springframework.data.mongodb.core.query.Update.class)))
                .thenReturn(com.mongodb.client.result.UpdateResult.acknowledged(0L, 0L, null));
        var p3AttrRaceReq = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(4L)
                .singletonLock("lock-p3")
                .processSessionId("session-p3")
                .requestedAt(FIXED_NOW + 3_800L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 4L, "lock-p3", "session-p3", FIXED_NOW + 3_800L)))
                .build();
        var raceRejected = agentController.resumeAuthorize(p3AttrRaceReq).getData();
        assertFalse(raceRejected.isAllowed());
        assertFalse(raceRejected.isRetryable());
        assertFalse(guardService.findPolicyByTaskId(resumeTaskId).isProtectedRunActive(),
                "matchedCount == 0 during Task.attrs write must release the newly advanced epoch");

        // [R6] When policy is disabled & unprotected, allowing unprotected resume must unset stale Task.attrs.throttle* in DB
        when(mockTaskSvc.update(org.mockito.ArgumentMatchers.any(Query.class),
                org.mockito.ArgumentMatchers.any(org.springframework.data.mongodb.core.query.Update.class)))
                .thenReturn(com.mongodb.client.result.UpdateResult.acknowledged(1L, 1L, null));
        mongo.ops().updateFirst(
                Query.query(Criteria.where("taskId").is(resumeTaskId)),
                new org.springframework.data.mongodb.core.query.Update()
                        .set("phases", Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(false).build())),
                TaskThrottlePolicyEntity.class);
        var unprotectedResumeReq = com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest.builder()
                .agentId("agent-resume-a")
                .taskId(resumeTaskId)
                .expectedRunEpoch(5L)
                .singletonLock("lock-p3")
                .processSessionId("session-p3")
                .requestedAt(FIXED_NOW + 3_900L)
                .signature(AgentThrottleSignature.sign(
                        kpShared.getPrivate(),
                        AgentThrottleSignature.resumeAuthorizePayload(
                                "agent-resume-a", resumeTaskId, 5L, "lock-p3", "session-p3", FIXED_NOW + 3_900L)))
                .build();
        var unprotectedResp = agentController.resumeAuthorize(unprotectedResumeReq).getData();
        assertTrue(unprotectedResp.isAllowed());
        assertFalse(unprotectedResp.isProtectedRun());
        org.mockito.ArgumentCaptor<org.springframework.data.mongodb.core.query.Update> updateCaptor =
                org.mockito.ArgumentCaptor.forClass(org.springframework.data.mongodb.core.query.Update.class);
        org.mockito.Mockito.verify(mockTaskSvc, org.mockito.Mockito.atLeastOnce())
                .update(org.mockito.ArgumentMatchers.any(Query.class), updateCaptor.capture());
        org.bson.Document lastUpdateDoc = updateCaptor.getValue().getUpdateObject();
        org.bson.Document unsetDoc = (org.bson.Document) lastUpdateDoc.get("$unset");
        assertNotNull(unsetDoc, "Unprotected resume must $unset stale throttle attrs in DB");
        assertTrue(unsetDoc.containsKey("attrs.throttleProtected"));
        assertTrue(unsetDoc.containsKey("attrs.throttleRunEpoch"));

        // [Case 3] Task reassigned to agent-b -> resume-authorize definitively rejects (allowed=false, retryable=false)
        runningTask.setAgentId("agent-b");
        var reassignedResp = agentController.resumeAuthorize(unprotectedResumeReq).getData();
        assertFalse(reassignedResp.isAllowed());
        assertFalse(reassignedResp.isRetryable());

        // [R5] Task.NotFound thrown by taskService is converted into non-retryable rejection instead of 500 exception
        when(mockTaskSvc.findById(eq(resumeOid))).thenThrow(new BizException("Task.NotFound", "Task deleted"));
        var notFoundResp = agentController.resumeAuthorize(unprotectedResumeReq).getData();
        assertFalse(notFoundResp.isAllowed());
        assertFalse(notFoundResp.isRetryable());
    }

    private void registerCompatibleAgent(String agentId) {
        KeyPair kp = agentKeys.computeIfAbsent(agentId, k -> AgentThrottleSignature.generateKeyPair());
        String pubKey = AgentThrottleSignature.encodePublicKey(kp.getPublic());
        guardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(FIXED_NOW)
                .publicKey(pubKey)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp.getPrivate(),
                        AgentThrottleSignature.capabilityPayload(agentId, FIXED_NOW, pubKey)))
                .build());
    }
}
