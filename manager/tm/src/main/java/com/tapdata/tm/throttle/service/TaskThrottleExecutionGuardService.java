package com.tapdata.tm.throttle.service;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.entity.AgentThrottleCapabilityEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleSequenceEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity;
import com.tapdata.tm.worker.entity.Worker;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Enforces Agent capability compatibility, verifiable stop evidence prior to protected takeover/restart,
 * monotonic CAS runEpoch assignment, heartbeat-timeout reschedule blocking, and checkpoint write fencing.
 */
@Service
@Slf4j
public class TaskThrottleExecutionGuardService {

    private static final String ERR_NOT_AUTHORIZED = "NotAuthorized";
    public static final long LAZY_ACTIVATE_CHECKPOINT_GRACE_MILLIS = 15_000L;
    private static final AtomicLong LOCAL_FALLBACK_DELTA_SEQ = new AtomicLong(0L);
    private static final Set<MongoOperations> SEEDED_MONGO_INSTANCES =
            Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private final MongoOperations mongo;
    private final Clock clock;

    @Autowired(required = false)
    private TaskServiceImpl taskService;

    @Autowired
    public TaskThrottleExecutionGuardService(MongoOperations mongo) {
        this(mongo, Clock.systemUTC());
    }

    public TaskThrottleExecutionGuardService(MongoOperations mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    public void setTaskService(TaskServiceImpl taskService) {
        this.taskService = taskService;
    }

    public AgentThrottleCapabilityEntity registerCapabilities(AgentThrottleCapabilities cap) {
        return registerCapabilities(cap, null);
    }

    public AgentThrottleCapabilityEntity registerCapabilities(AgentThrottleCapabilities cap, UserDetail caller) {
        if (cap == null || cap.getAgentId() == null || cap.getAgentId().isBlank()) {
            throw new BizException(ThrottleConstants.ERR_UNSUPPORTED_PATH, "agentId must not be blank");
        }
        if (caller != null && isWebUserSession(caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED, "Web login sessions cannot register agent throttle capabilities");
        }
        String agentId = cap.getAgentId().trim();
        long now = clock.millis();
        long reportedAt = cap.getReportedAt() > 0L ? cap.getReportedAt() : now;
        String newPublicKey = isBlank(cap.getPublicKey()) ? null : cap.getPublicKey().trim();

        validateCapabilitySignature(cap, agentId, reportedAt, newPublicKey);

        Query q = Query.query(Criteria.where("_id").is(agentId));
        AgentThrottleCapabilityEntity existing = mongo.findOne(q, AgentThrottleCapabilityEntity.class);
        Worker activeWorker = findActiveWorker(agentId);

        boolean verifiedRotation = verifyCapabilityOwnershipAndRotation(
                agentId, cap, caller, existing, activeWorker, newPublicKey);

        String ownerUserId = firstNonBlank(
                caller == null ? null : caller.getUserId(),
                existing == null ? null : existing.getOwnerUserId(),
                activeWorker == null ? null : activeWorker.getUserId());
        String ownerTenantId = firstNonBlank(
                caller == null ? null : caller.getCustomerId(),
                existing == null ? null : existing.getOwnerTenantId(),
                activeWorker == null ? null : activeWorker.getCustomId());
        String sessionLock = firstNonBlank(
                resolveWorkerSessionFingerprint(activeWorker),
                existing == null ? null : existing.getWorkerSessionLock(),
                null);

        Update u = new Update()
                .set("_id", agentId)
                .set("schemaVersion", cap.getSchemaVersion())
                .set("throttleSupported", cap.isThrottleSupported())
                .set("meterVersion", cap.getMeterVersion())
                .set("supportedTaskKinds", cap.getSupportedTaskKinds())
                .set("supportedPaths", cap.getSupportedPaths())
                .set("supportedDimensions", cap.getSupportedDimensions())
                .set("cdcSampleConfigVersion", cap.getCdcSampleConfigVersion())
                .set("cdcSampleRefreshIntervalSeconds", cap.getCdcSampleRefreshIntervalSeconds())
                .set("reportedAt", reportedAt)
                .set("updatedAt", now)
                .set("publicKey", newPublicKey)
                .set("ownerUserId", ownerUserId)
                .set("ownerTenantId", ownerTenantId)
                .set("workerSessionLock", sessionLock);
        mongo.upsert(q, u, AgentThrottleCapabilityEntity.class);
        if (verifiedRotation && existing != null && !isBlank(existing.getPublicKey()) && !isBlank(newPublicKey)) {
            // Cryptographically verified rotation signed by the previous private key safely refreshes
            // bound public keys on active protected runs owned by this same Agent.
            List<TaskThrottlePolicyEntity> boundPolicies = mongo.find(
                    Query.query(Criteria.where("currentAgentId").is(agentId)
                            .and("currentAgentPublicKey").is(existing.getPublicKey())),
                    TaskThrottlePolicyEntity.class);
            if (boundPolicies != null) {
                for (TaskThrottlePolicyEntity bound : boundPolicies) {
                    if (bound == null || isBlank(bound.getId())) {
                        continue;
                    }
                    mongo.updateFirst(
                            Query.query(Criteria.where("_id").is(bound.getId())
                                    .and("currentAgentId").is(agentId)
                                    .and("currentAgentPublicKey").is(existing.getPublicKey())),
                            new Update().set("currentAgentPublicKey", newPublicKey),
                            TaskThrottlePolicyEntity.class);
                }
            }
        }
        return mongo.findOne(q, AgentThrottleCapabilityEntity.class);
    }

    private static void validateCapabilitySignature(
            AgentThrottleCapabilities cap, String agentId, long reportedAt, String newPublicKey) {
        if (cap.isThrottleSupported() && isBlank(newPublicKey)) {
            throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                    "Throttle-capable agent registration requires a valid Ed25519 publicKey");
        }
        if (isBlank(newPublicKey)) {
            return;
        }
        String capPayload = AgentThrottleSignature.capabilityPayload(agentId, reportedAt, newPublicKey);
        if (!AgentThrottleSignature.isValidPublicKey(newPublicKey)
                || !AgentThrottleSignature.verify(newPublicKey, capPayload, cap.getRegistrationSignature())) {
            throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                    "Agent capability registration signature verification failed");
        }
    }

    private static boolean verifyCapabilityOwnershipAndRotation(
            String agentId,
            AgentThrottleCapabilities cap,
            UserDetail caller,
            AgentThrottleCapabilityEntity existing,
            Worker activeWorker,
            String newPublicKey) {
        if (caller != null && !caller.isRoot()) {
            if (existing != null && !matchesOwner(existing.getOwnerTenantId(), existing.getOwnerUserId(), caller)) {
                throw new BizException(ERR_NOT_AUTHORIZED, "Caller is not authorized to register capabilities for agent " + agentId);
            }
            if (activeWorker != null && !matchesOwner(activeWorker.getCustomId(), activeWorker.getUserId(), caller)) {
                throw new BizException(ERR_NOT_AUTHORIZED, "Caller is not authorized for worker " + agentId);
            }
        }
        if (existing != null && !isBlank(existing.getPublicKey()) && !isBlank(newPublicKey)
                && !existing.getPublicKey().equals(newPublicKey)) {
            String rotatePayload = AgentThrottleSignature.keyRotationPayload(agentId, existing.getPublicKey(), newPublicKey);
            boolean hasValidRotationSig = AgentThrottleSignature.verify(
                    existing.getPublicKey(), rotatePayload, cap.getPreviousKeyRotationSignature());
            String activeLock = resolveWorkerSessionFingerprint(activeWorker);
            if (!isBlank(activeLock) && activeLock.equals(existing.getWorkerSessionLock()) && !hasValidRotationSig) {
                throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                        "Cannot replace active agent public key without rotation signature or process restart");
            }
            return hasValidRotationSig;
        }
        return false;
    }

    private static String resolveWorkerSessionFingerprint(Worker worker) {
        if (worker == null) {
            return null;
        }
        String rawLock = isBlank(worker.getSingletonLock()) ? null : worker.getSingletonLock().trim();
        Long startTime = worker.getStartTime();
        boolean hasStart = startTime != null && startTime > 0L;
        if (rawLock != null && hasStart) {
            return rawLock + "@" + startTime;
        }
        if (rawLock != null) {
            return rawLock;
        }
        return hasStart ? ("start@" + startTime) : null;
    }

    private static String firstNonBlank(String a, String b, String c) {
        if (!isBlank(a)) {
            return a.trim();
        }
        if (!isBlank(b)) {
            return b.trim();
        }
        return !isBlank(c) ? c.trim() : null;
    }

    public String getAgentPublicKey(String agentId) {
        if (mongo == null || isBlank(agentId)) {
            return null;
        }
        AgentThrottleCapabilityEntity cap = mongo.findOne(
                Query.query(Criteria.where("_id").is(agentId.trim())),
                AgentThrottleCapabilityEntity.class);
        return cap != null && !isBlank(cap.getPublicKey()) ? cap.getPublicKey().trim() : null;
    }

    public boolean isAgentCompatible(String agentId, String taskKind) {
        if (agentId == null || agentId.isBlank()) {
            return false;
        }
        AgentThrottleCapabilityEntity cap = mongo.findOne(
                Query.query(Criteria.where("_id").is(agentId.trim())),
                AgentThrottleCapabilityEntity.class);
        if (cap == null || !cap.isThrottleSupported()) {
            return false;
        }
        if (!ThrottleConstants.METER_VERSION.equals(cap.getMeterVersion())) {
            return false;
        }
        if (!AgentThrottleSignature.isValidPublicKey(cap.getPublicKey())) {
            return false;
        }
        String normalizedKind = (taskKind == null || taskKind.isBlank()) ? "sync" : taskKind.trim();
        Set<String> kinds = cap.getSupportedTaskKinds();
        return kinds == null || kinds.isEmpty() || kinds.contains(normalizedKind);
    }

    public List<String> filterCompatibleAgentIds(List<String> candidateAgentIds, String taskKind) {
        if (candidateAgentIds == null || candidateAgentIds.isEmpty()) {
            return List.of();
        }
        List<String> compatible = new ArrayList<>();
        for (String id : candidateAgentIds) {
            if (isAgentCompatible(id, taskKind)) {
                compatible.add(id);
            }
        }
        return compatible;
    }

    /**
     * Submits stop evidence (either graceful stop receipt signed by the executing Agent or verified manual operator evidence).
     * Verifies caller authorization, cryptographic agent signature (on agent path), epoch match,
     * required exit/write-settled flags, and stores idempotently for CAS takeover consumption.
     */
    public TaskThrottleStopEvidenceEntity submitStopEvidence(TaskThrottleStopEvidenceDto dto, boolean operatorManual) {
        return submitStopEvidence(dto, operatorManual, null);
    }

    public TaskThrottleStopEvidenceEntity submitStopEvidence(
            TaskThrottleStopEvidenceDto dto,
            boolean operatorManual,
            UserDetail caller) {
        if (!operatorManual && caller != null && isWebUserSession(caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Web login sessions cannot submit agent stop evidence; use manual operator stop-evidence API");
        }
        if (dto == null || isBlank(dto.getTaskId()) || isBlank(dto.getOldAgentId())
                || dto.getOldRunEpoch() <= 0L || isBlank(dto.getEvidenceRef())) {
            throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED,
                    "Stop evidence requires taskId, oldAgentId, oldRunEpoch > 0, and evidenceRef");
        }
        if (!dto.isWriteSettled()) {
            throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED,
                    "Stop evidence requires confirmed writeSettled=true before releasing takeover gate");
        }
        if (operatorManual && !dto.isProcessExited()) {
            throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED,
                    "Manual stop evidence requires verified processExited=true");
        }

        String normalizedTaskId = dto.getTaskId().trim();
        String normalizedAgentId = dto.getOldAgentId().trim();
        TaskThrottlePolicyEntity policy = findPolicyByTaskId(normalizedTaskId);

        if (!operatorManual) {
            verifyAgentStopEvidenceCaller(normalizedTaskId, normalizedAgentId, policy, caller);
        }

        if (policy == null) {
            throw new BizException(ThrottleConstants.ERR_STALE_RUN_EPOCH, "No protected throttle run found for task " + dto.getTaskId());
        }
        if (policy.getCurrentRunEpoch() != dto.getOldRunEpoch()
                || isBlank(policy.getCurrentAgentId())
                || !policy.getCurrentAgentId().equals(normalizedAgentId)) {
            throw new BizException(ThrottleConstants.ERR_STALE_RUN_EPOCH,
                    "Stop evidence epoch/agent mismatch: currentRunEpoch=" + policy.getCurrentRunEpoch()
                            + ", currentAgentId=" + policy.getCurrentAgentId());
        }

        if (!operatorManual) {
            String boundPublicKey = policy.getCurrentAgentPublicKey();
            if (isBlank(boundPublicKey)) {
                throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                        "Protected run lacks a bound agent public key; verified manual operator stop evidence is required");
            }
            String payload = AgentThrottleSignature.stopEvidencePayload(dto);
            if (!AgentThrottleSignature.verify(boundPublicKey, payload, dto.getAgentSignature())) {
                throw new BizException(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED,
                        "Invalid or missing agent signature for stop evidence");
            }
        }

        String evId = TaskThrottleStopEvidenceEntity.buildEvidenceId(
                normalizedTaskId, normalizedAgentId, dto.getOldRunEpoch(), dto.getEvidenceRef().trim());
        TaskThrottleStopEvidenceEntity existing = mongo.findOne(
                Query.query(Criteria.where("_id").is(evId)), TaskThrottleStopEvidenceEntity.class);
        if (existing != null) {
            return existing;
        }

        long now = clock.millis();
        String effectiveSource = operatorManual
                ? TaskThrottleStopEvidenceDto.SOURCE_OPERATOR_MANUAL
                : TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP;
        String effectiveSubmittedBy = operatorManual
                ? (isBlank(dto.getSubmittedBy()) ? "system" : dto.getSubmittedBy().trim())
                : ("agent:" + normalizedAgentId);

        TaskThrottleStopEvidenceEntity entity = TaskThrottleStopEvidenceEntity.builder()
                .id(evId)
                .tenantId(policy.getTenantId())
                .taskKind(policy.getTaskKind())
                .taskId(policy.getTaskId())
                .oldAgentId(normalizedAgentId)
                .oldRunEpoch(dto.getOldRunEpoch())
                .source(effectiveSource)
                .evidenceRef(dto.getEvidenceRef().trim())
                .observedAt(dto.getObservedAt() > 0L ? dto.getObservedAt() : now)
                .submittedBy(effectiveSubmittedBy)
                .processExited(dto.isProcessExited())
                .writeSettled(dto.isWriteSettled())
                .note(dto.getNote())
                .consumed(false)
                .build();
        try {
            mongo.insert(entity);
        } catch (DuplicateKeyException dup) {
            TaskThrottleStopEvidenceEntity race = mongo.findOne(
                    Query.query(Criteria.where("_id").is(evId)), TaskThrottleStopEvidenceEntity.class);
            if (race != null) {
                return race;
            }
        }

        recordAuditLog(TaskThrottleChangeLogEntity.builder()
                .id(UUID.randomUUID().toString())
                .dedupKey("STOP:" + policy.getTaskId() + ":" + dto.getOldRunEpoch() + ":" + dto.getEvidenceRef().trim())
                .tenantId(policy.getTenantId())
                .taskKind(policy.getTaskKind())
                .taskId(policy.getTaskId())
                .taskKey(policy.getId())
                .eventType(TaskThrottleChangeLogEntity.EVENT_STOP_EVIDENCE)
                .runEpoch(dto.getOldRunEpoch())
                .policyVersion(policy.getDesiredVersion())
                .outcome(entity.getSource())
                .reason(entity.getNote())
                .operator(entity.getSubmittedBy())
                .agentId(entity.getOldAgentId())
                .occurredAt(now)
                .build());
        return entity;
    }

    /**
     * Unified authorization gate invoked before TM dispatches a task start/takeover to {@code targetAgentId}.
     * Atomically verifies capability, consumes stop evidence if an old protected epoch is unconfirmed,
     * and advances currentRunEpoch via CAS.
     */
    public AuthorizationDecision authorizeStartOrTakeover(TaskDto taskDto, String targetAgentId) {
        if (taskDto == null || taskDto.getId() == null) {
            return AuthorizationDecision.allowUnprotected();
        }
        String taskId = taskDto.getId().toHexString();
        TaskThrottlePolicyEntity policy = findPolicyByTaskId(taskId);
        if (policy == null) {
            return AuthorizationDecision.allowUnprotected();
        }
        boolean hasEnabled = hasEnabledPhase(policy);
        if (!policy.isProtectedRunActive() && !hasEnabled) {
            return AuthorizationDecision.allowUnprotected();
        }

        String kind = policy.getTaskKind() != null ? policy.getTaskKind() : taskDto.getSyncType();
        if (hasEnabled && !isAgentCompatible(targetAgentId, kind)) {
            updateStopGate(policy.getId(), TaskThrottlePolicyEntity.STOP_GATE_WAITING_COMPATIBLE_AGENT,
                    "Agent " + targetAgentId + " is not compatible with task throttling");
            return AuthorizationDecision.block(ThrottleConstants.ERR_UNSUPPORTED_PATH, "等待兼容执行路径");
        }

        long oldEpoch = policy.getCurrentRunEpoch();
        String oldAgent = policy.getCurrentAgentId();

        String targetPublicKey = hasEnabled ? getAgentPublicKey(targetAgentId) : null;
        if (policy.isProtectedRunActive()) {
            TaskThrottleStopEvidenceEntity evidence = findUnconsumedVerifiedEvidence(taskId, oldAgent, oldEpoch);
            boolean taskStillActivelyRunning = TaskDto.STATUS_RUNNING.equals(taskDto.getStatus())
                    || TaskDto.STATUS_WAIT_RUN.equals(taskDto.getStatus());
            boolean allowUnmaterializedRestart = !taskStillActivelyRunning && isUnmaterializedLazyActivation(policy);
            if (evidence == null && !allowUnmaterializedRestart) {
                updateStopGate(policy.getId(), TaskThrottlePolicyEntity.STOP_GATE_WAITING_EVIDENCE,
                        "Pending verified stop evidence for oldAgent=" + oldAgent + ", oldRunEpoch=" + oldEpoch);
                return AuthorizationDecision.block(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED, "等待确认旧执行已停止");
            }
            long nextEpoch = oldEpoch + 1L;
            long now = clock.millis();
            // 1. Atomic CAS advance runEpoch FIRST on (currentRunEpoch == oldEpoch).
            //    This guarantees at most one concurrent caller advances oldEpoch -> nextEpoch,
            //    and prevents permanently stranding a task in WAITING_STOP_EVIDENCE if advancing fails.
            TaskThrottlePolicyEntity updated = casAdvanceEpoch(policy, oldEpoch, nextEpoch, oldAgent, targetAgentId, targetPublicKey, hasEnabled);
            if (updated == null) {
                return AuthorizationDecision.block(ThrottleConstants.ERR_STALE_RUN_EPOCH, "Concurrent epoch takeover detected");
            }
            // 2. Mark stop evidence consumed after epoch transition succeeded (idempotent audit record).
            if (evidence != null) {
                try {
                    Query evQuery = Query.query(Criteria.where("_id").is(evidence.getId()).and("consumed").is(false));
                    Update evUpdate = new Update()
                            .set("consumed", true)
                            .set("consumedAt", now)
                            .set("consumedByRunEpoch", nextEpoch);
                    mongo.updateFirst(evQuery, evUpdate, TaskThrottleStopEvidenceEntity.class);
                } catch (RuntimeException ex) {
                    log.warn("Epoch {} advanced for task {}, but marking stop evidence {} consumed failed (harmless because epoch moved past {}): {}",
                            nextEpoch, taskId, evidence.getId(), oldEpoch, ex.getMessage());
                }
            } else {
                log.info("Advancing unmaterialized lazy-activated runEpoch {} -> {} for task {} without stop evidence (agent runtime never materialized)",
                        oldEpoch, nextEpoch, taskId);
            }
            return hasEnabled
                    ? AuthorizationDecision.allowProtected(nextEpoch, toPolicyDto(updated))
                    : AuthorizationDecision.allowUnprotected();
        }

        // First protected run authorization from unprotected baseline.
        long nextEpoch = oldEpoch + 1L;
        TaskThrottlePolicyEntity updated = casAdvanceEpoch(policy, oldEpoch, nextEpoch, oldAgent, targetAgentId, targetPublicKey, true);
        if (updated == null) {
            return AuthorizationDecision.block(ThrottleConstants.ERR_STALE_RUN_EPOCH, "Concurrent startup authorization conflict");
        }
        return AuthorizationDecision.allowProtected(nextEpoch, toPolicyDto(updated));
    }

    /**
     * Releases an epoch reservation that was authorized by TM scheduling before the task
     * actually transitioned to {@code WAIT_RUN} / launched on Agent, preventing permanent lockouts.
     */
    public boolean releaseUnstartedEpoch(String taskId, long expectedRunEpoch, String expectedAgentId, String reason) {
        if (mongo == null || isBlank(taskId) || expectedRunEpoch <= 0L) {
            return false;
        }
        Criteria criteria = Criteria.where("taskId").is(taskId.trim())
                .and("currentRunEpoch").is(expectedRunEpoch)
                .and("protectedRunActive").is(true);
        if (!isBlank(expectedAgentId)) {
            criteria = criteria.and("currentAgentId").is(expectedAgentId.trim());
        }
        Update update = new Update()
                .set("protectedRunActive", false)
                .set("stopGateStatus", TaskThrottlePolicyEntity.STOP_GATE_NONE)
                .set("stopGateReason", null)
                .set("deltaSeq", nextDeltaSeq());
        UpdateResult res = mongo.updateFirst(Query.query(criteria), update, TaskThrottlePolicyEntity.class);
        boolean released = res != null && res.getModifiedCount() > 0L;
        if (released) {
            log.info("Released unstarted protected runEpoch {} for task {} (agent={}, reason={})",
                    expectedRunEpoch, taskId, expectedAgentId, reason);
        }
        return released;
    }

    /**
     * Releases any pending protected epoch on {@code taskDto} if its Agent run never started
     * (e.g. start message failure, WAIT_RUN timeout, or user stop while still in WAIT_RUN).
     */
    public boolean releaseUnstartedEpochIfPresent(TaskDto taskDto, String reason) {
        if (mongo == null || taskDto == null || taskDto.getId() == null) {
            return false;
        }
        String taskId = taskDto.getId().toHexString();
        long expectedEpoch = 0L;
        if (taskDto.getAttrs() != null && taskDto.getAttrs().get("throttleRunEpoch") instanceof Number num) {
            expectedEpoch = num.longValue();
        }
        if (expectedEpoch <= 0L) {
            TaskThrottlePolicyEntity policy = findPolicyByTaskId(taskId);
            if (policy == null || !policy.isProtectedRunActive() || policy.getCurrentRunEpoch() <= 0L) {
                return false;
            }
            expectedEpoch = policy.getCurrentRunEpoch();
        }
        return releaseUnstartedEpoch(taskId, expectedEpoch, taskDto.getAgentId(), reason);
    }

    /**
     * Returns {@code true} when a running task enabled throttling via lazy activation,
     * but the Agent has never acknowledged materializing a runtime for that target version/epoch.
     */
    public static boolean isUnmaterializedLazyActivation(TaskThrottlePolicyEntity policy) {
        if (policy == null || !policy.isProtectedRunActive() || policy.getCurrentRunEpoch() <= 0L) {
            return false;
        }
        long lazyAt = policy.getLazyActivatedAt();
        if (lazyAt <= 0L) {
            return false;
        }
        long targetVer = policy.getLazyActivatedTargetVersion();
        return targetVer > 0L
                ? policy.getAppliedVersion() < targetVer
                : policy.getAppliedVersion() <= 0L;
    }

    /**
     * Releases a lazy-activated protected epoch if the task stopped before the Agent ever materialized
     * the throttle runtime (preventing permanent lockout in {@code WAITING_STOP_EVIDENCE}).
     */
    public boolean releaseUnmaterializedLazyEpochIfPresent(TaskDto taskDto, String reason) {
        if (mongo == null || taskDto == null || taskDto.getId() == null) {
            return false;
        }
        String taskId = taskDto.getId().toHexString();
        TaskThrottlePolicyEntity policy = findPolicyByTaskId(taskId);
        if (!isUnmaterializedLazyActivation(policy)) {
            return false;
        }
        Criteria criteria = Criteria.where("_id").is(policy.getId())
                .and("currentRunEpoch").is(policy.getCurrentRunEpoch())
                .and("protectedRunActive").is(true)
                .and("lazyActivatedAt").gt(0L);
        if (policy.getLazyActivatedTargetVersion() > 0L) {
            criteria = criteria.and("appliedVersion").lt(policy.getLazyActivatedTargetVersion());
        } else {
            criteria = criteria.and("appliedVersion").lte(0L);
        }
        Update update = new Update()
                .set("protectedRunActive", false)
                .set("lazyActivatedAt", 0L)
                .set("lazyActivatedTargetVersion", 0L)
                .set("stopGateStatus", TaskThrottlePolicyEntity.STOP_GATE_NONE)
                .set("stopGateReason", null)
                .set("deltaSeq", nextDeltaSeq());
        UpdateResult res = mongo.updateFirst(Query.query(criteria), update, TaskThrottlePolicyEntity.class);
        boolean released = res != null && res.getModifiedCount() > 0L;
        if (released) {
            log.info("Released unmaterialized lazy-activated runEpoch {} for task {} (reason={})",
                    policy.getCurrentRunEpoch(), taskId, reason);
        }
        return released;
    }

    /**
     * Prevents heartbeat-timeout schedulers from reassigning a protected task solely on ping timeout
     * when verified stop evidence has not been recorded for an active protected runEpoch.
     */
    public boolean shouldBlockTimeoutReschedule(TaskDto taskDto) {
        if (taskDto == null || taskDto.getId() == null) {
            return false;
        }
        String taskId = taskDto.getId().toHexString();
        TaskThrottlePolicyEntity policy = findPolicyByTaskId(taskId);
        if (policy == null || !policy.isProtectedRunActive() || policy.getCurrentRunEpoch() <= 0L) {
            return false;
        }
        TaskThrottleStopEvidenceEntity valid = findUnconsumedVerifiedEvidence(
                taskId, policy.getCurrentAgentId(), policy.getCurrentRunEpoch());
        if (valid == null) {
            if (isUnmaterializedLazyActivation(policy)) {
                releaseUnmaterializedLazyEpochIfPresent(taskDto, "Heartbeat timeout before lazy throttle runtime materialized");
                return false;
            }
            updateStopGate(policy.getId(), TaskThrottlePolicyEntity.STOP_GATE_WAITING_EVIDENCE,
                    "Heartbeat timeout cannot override unconfirmed protected runEpoch=" + policy.getCurrentRunEpoch());
            return true;
        }
        return false;
    }

    /**
     * Rejects stale-epoch checkpoint updates while preserving unprotected legacy checkpoint writes untouched.
     *
     * @return {@code true} iff this task currently has an active protected throttle runEpoch enforced.
     */
    public boolean validateCheckpointWrite(String taskId, Long runEpoch, String agentId) {
        if (isBlank(taskId)) {
            return false;
        }
        TaskThrottlePolicyEntity policy = findPolicyByTaskId(taskId.trim());
        if (policy == null || !policy.isProtectedRunActive()) {
            return false;
        }
        if (!isBlank(agentId) && !isBlank(policy.getCurrentAgentId()) && !agentId.trim().equals(policy.getCurrentAgentId())) {
            throw new BizException(ThrottleConstants.ERR_STALE_RUN_EPOCH,
                    "Checkpoint agentId rejected: provided=" + agentId + ", authorized=" + policy.getCurrentAgentId());
        }
        if (runEpoch == null) {
            long lazyAt = policy.getLazyActivatedAt();
            long lazyTargetVersion = policy.getLazyActivatedTargetVersion();
            boolean receiptPending = lazyTargetVersion > 0L
                    ? policy.getAppliedVersion() < lazyTargetVersion
                    : policy.getAppliedVersion() <= 0L;
            boolean inLazyActivationGrace = lazyAt > 0L
                    && receiptPending
                    && (clock.millis() - lazyAt) <= LAZY_ACTIVATE_CHECKPOINT_GRACE_MILLIS;
            if (inLazyActivationGrace) {
                return false;
            }
            throw new BizException(ThrottleConstants.ERR_STALE_RUN_EPOCH,
                    "Checkpoint runEpoch rejected: provided=null, authorized=" + policy.getCurrentRunEpoch());
        }
        if (!Objects.equals(runEpoch, policy.getCurrentRunEpoch())) {
            throw new BizException(ThrottleConstants.ERR_STALE_RUN_EPOCH,
                    "Checkpoint runEpoch rejected: provided=" + runEpoch + ", authorized=" + policy.getCurrentRunEpoch());
        }
        return true;
    }

    public TaskThrottlePolicyEntity findPolicyByTaskId(String taskId) {
        if (mongo == null || isBlank(taskId)) {
            return null;
        }
        return mongo.findOne(Query.query(Criteria.where("taskId").is(taskId)), TaskThrottlePolicyEntity.class);
    }

    public static boolean hasEnabledPhase(TaskThrottlePolicyEntity policy) {
        if (policy == null || policy.getPhases() == null) {
            return false;
        }
        for (ThrottlePhaseLimit limit : policy.getPhases().values()) {
            if (limit != null && limit.isEnabled()) {
                return true;
            }
        }
        return false;
    }

    public static TaskThrottlePolicyDto toPolicyDto(TaskThrottlePolicyEntity entity) {
        return TaskThrottlePolicyDto.builder()
                .schemaVersion(entity.getSchemaVersion())
                .tenantId(entity.getTenantId())
                .taskKind(entity.getTaskKind())
                .taskId(entity.getTaskId())
                .desiredVersion(entity.getDesiredVersion())
                .phases(entity.getPhases())
                .updatedBy(entity.getUpdatedBy())
                .updatedAt(entity.getUpdatedAt())
                .build();
    }

    private TaskThrottlePolicyEntity casAdvanceEpoch(
            TaskThrottlePolicyEntity policy,
            long expectedOldEpoch,
            long nextEpoch,
            String oldAgentId,
            String targetAgentId,
            String targetAgentPublicKey,
            boolean nextProtected) {
        Query q = Query.query(Criteria.where("_id").is(policy.getId()).and("currentRunEpoch").is(expectedOldEpoch));
        long preSeq = nextDeltaSeq();
        Update u = new Update()
                .set("currentRunEpoch", nextEpoch)
                .set("previousAgentId", oldAgentId)
                .set("currentAgentId", targetAgentId)
                .set("currentAgentPublicKey", nextProtected ? targetAgentPublicKey : null)
                .set("protectedRunActive", nextProtected)
                .set("lazyActivatedAt", 0L)
                .set("lazyActivatedTargetVersion", 0L)
                .set("stopGateStatus", TaskThrottlePolicyEntity.STOP_GATE_NONE)
                .set("stopGateReason", null)
                .set("deltaSeq", preSeq);
        TaskThrottlePolicyEntity updated = mongo.findAndModify(q, u, FindAndModifyOptions.options().returnNew(true), TaskThrottlePolicyEntity.class);
        if (updated != null) {
            restampDeltaSeqIfOvertaken(mongo, policy.getId(), preSeq);
        }
        return updated;
    }

    private void verifyAgentStopEvidenceCaller(
            String normalizedTaskId, String normalizedAgentId, TaskThrottlePolicyEntity policy, UserDetail caller) {
        if (caller == null || caller.isRoot()) {
            return;
        }
        if (taskService != null && ObjectId.isValid(normalizedTaskId)
                && taskService.checkExistById(new ObjectId(normalizedTaskId), caller) == null) {
            throw new BizException(ERR_NOT_AUTHORIZED, "Caller is not authorized to access task " + normalizedTaskId);
        }
        if (policy != null && !isBlank(policy.getTenantId()) && !matchesTenant(policy.getTenantId(), caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED, "Caller tenant does not match task throttle policy tenant");
        }
        Worker activeWorker = findActiveWorker(normalizedAgentId);
        if (activeWorker != null && !matchesOwner(activeWorker.getCustomId(), activeWorker.getUserId(), caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED, "Caller is not authorized for agent " + normalizedAgentId);
        }
    }

    private Worker findActiveWorker(String agentId) {
        if (mongo == null || isBlank(agentId)) {
            return null;
        }
        try {
            Query q = Query.query(Criteria.where("process_id").is(agentId.trim())
                    .and("deleted").ne(true)
                    .and("isDeleted").ne(true));
            Worker worker = mongo.findOne(q, Worker.class);
            if (worker == null) {
                worker = mongo.findOne(Query.query(Criteria.where("processId").is(agentId.trim())
                        .and("deleted").ne(true)
                        .and("isDeleted").ne(true)), Worker.class);
            }
            return worker;
        } catch (RuntimeException ex) {
            log.debug("Lookup active worker {} failed: {}", agentId, ex.getMessage());
            return null;
        }
    }

    private static boolean isWebUserSession(UserDetail caller) {
        String authType = caller.getAuthType();
        return AuthType.USERNAME_LOGIN.getValue().equals(authType)
                || AuthType.SAML_LOGIN.getValue().equals(authType);
    }

    public static boolean matchesCallerTenant(String expectedTenantId, UserDetail caller) {
        return matchesTenant(expectedTenantId, caller);
    }

    public void verifyAgentControlPlaneCaller(String agentId, UserDetail caller) {
        if (caller == null) {
            return;
        }
        if (isWebUserSession(caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Web login sessions cannot access agent throttle control-plane endpoints");
        }
        String normalizedAgentId = trimToNull(agentId);
        if (normalizedAgentId == null) {
            throw new BizException(ThrottleConstants.ERR_UNSUPPORTED_PATH, "agentId must not be blank");
        }
        if (caller.isRoot()) {
            return;
        }
        AgentThrottleCapabilityEntity existing = mongo == null ? null : mongo.findOne(
                Query.query(Criteria.where("_id").is(normalizedAgentId)),
                AgentThrottleCapabilityEntity.class);
        Worker activeWorker = findActiveWorker(normalizedAgentId);
        if (existing == null && activeWorker == null) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Caller is not authorized for unknown agent " + normalizedAgentId);
        }
        if (existing != null && !matchesOwner(existing.getOwnerTenantId(), existing.getOwnerUserId(), caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Caller is not authorized to access throttle state for agent " + normalizedAgentId);
        }
        if (activeWorker != null && !matchesOwner(activeWorker.getCustomId(), activeWorker.getUserId(), caller)) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Caller is not authorized for worker " + normalizedAgentId);
        }
    }

    private static boolean matchesTenant(String expectedTenantId, UserDetail caller) {
        String normalized = trimToNull(expectedTenantId);
        if (normalized == null || caller == null || caller.isRoot()) {
            return true;
        }
        return normalized.equals(caller.getCustomerId()) || normalized.equals(caller.getUserId());
    }

    private static boolean matchesOwner(String ownerTenantId, String ownerUserId, UserDetail caller) {
        if (caller == null || caller.isRoot()) {
            return true;
        }
        String normalizedOwnerTenant = trimToNull(ownerTenantId);
        String normalizedOwnerUser = trimToNull(ownerUserId);
        if (normalizedOwnerTenant == null && normalizedOwnerUser == null) {
            return true;
        }
        String callerTenant = trimToNull(caller.getCustomerId());
        if (normalizedOwnerTenant != null && callerTenant != null && normalizedOwnerTenant.equals(callerTenant)) {
            return true;
        }
        String callerUser = trimToNull(caller.getUserId());
        return normalizedOwnerUser != null && callerUser != null && normalizedOwnerUser.equals(callerUser);
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private TaskThrottleStopEvidenceEntity findUnconsumedVerifiedEvidence(String taskId, String oldAgentId, long oldRunEpoch) {
        Criteria criteria = Criteria.where("taskId").is(taskId)
                .and("oldRunEpoch").is(oldRunEpoch)
                .and("consumed").is(false)
                .and("writeSettled").is(true);
        if (!isBlank(oldAgentId)) {
            criteria = criteria.and("oldAgentId").is(oldAgentId);
        }
        List<TaskThrottleStopEvidenceEntity> candidates = mongo.find(Query.query(criteria), TaskThrottleStopEvidenceEntity.class);
        if (candidates == null) {
            return null;
        }
        for (TaskThrottleStopEvidenceEntity ev : candidates) {
            if (TaskThrottleStopEvidenceDto.SOURCE_OPERATOR_MANUAL.equals(ev.getSource()) && !ev.isProcessExited()) {
                continue;
            }
            return ev;
        }
        return null;
    }

    private void updateStopGate(String policyId, String gateStatus, String reason) {
        mongo.updateFirst(
                Query.query(Criteria.where("_id").is(policyId)),
                new Update().set("stopGateStatus", gateStatus).set("stopGateReason", reason),
                TaskThrottlePolicyEntity.class);
    }

    private void recordAuditLog(TaskThrottleChangeLogEntity entry) {
        try {
            mongo.insert(entry);
        } catch (DuplicateKeyException ignored) {
            // Idempotent
        }
    }

    /**
     * Initializes the MongoDB {@code deltaSeq} counter with atomic {@code $max} to at least the highest
     * existing {@code deltaSeq} in {@code TaskThrottlePolicy}, ensuring seamless migration from legacy
     * wall-clock sequence numbers without ever regressing below existing Agent cursors.
     */
    public static long ensureDeltaSeqSeededFromExistingPolicies(MongoOperations mongoOps) {
        if (mongoOps == null) {
            return 0L;
        }
        Query maxQuery = new Query().with(Sort.by(Sort.Direction.DESC, "deltaSeq")).limit(1);
        TaskThrottlePolicyEntity latest = mongoOps.findOne(maxQuery, TaskThrottlePolicyEntity.class);
        long maxExisting = latest != null ? latest.getDeltaSeq() : 0L;
        long effectiveSeq = maxExisting;
        if (maxExisting > 0L) {
            TaskThrottleSequenceEntity seeded = findAndModifySequenceWithRetry(
                    mongoOps, new Update().max("seq", maxExisting));
            if (seeded == null || seeded.getSeq() < maxExisting) {
                throw new IllegalStateException("Failed to seed global throttle deltaSeq counter with $max=" + maxExisting);
            }
            effectiveSeq = seeded.getSeq();
        }
        SEEDED_MONGO_INSTANCES.add(mongoOps);
        return effectiveSeq;
    }

    /**
     * Allocates a globally monotonic delta sequence number across all TM instances using MongoDB
     * atomic {@code $inc}, completely independent of local wall clocks. Never falls back to wall-clock
     * sequences when MongoDB is configured; allocation failures propagate so the write can be retried
     * without poisoning Agent delta cursors.
     */
    public static long nextGlobalDeltaSeq(MongoOperations mongoOps) {
        if (mongoOps == null) {
            return LOCAL_FALLBACK_DELTA_SEQ.incrementAndGet();
        }
        if (!SEEDED_MONGO_INSTANCES.contains(mongoOps)) {
            ensureDeltaSeqSeededFromExistingPolicies(mongoOps);
        }
        TaskThrottleSequenceEntity seqDoc = findAndModifySequenceWithRetry(
                mongoOps, new Update().inc("seq", 1L));
        if (seqDoc == null || seqDoc.getSeq() <= 0L) {
            throw new IllegalStateException("Failed to allocate global throttle deltaSeq from MongoDB");
        }
        return seqDoc.getSeq();
    }

    /**
     * If a concurrent TM write allocated a higher {@code deltaSeq} and committed before this write
     * finished committing, re-stamps this policy document with a fresh {@code deltaSeq} strictly
     * after the concurrent commit so polling Agents with an advanced cursor never skip this document.
     */
    public static void restampDeltaSeqIfOvertaken(MongoOperations mongoOps, String policyId, long allocatedSeq) {
        if (mongoOps == null || isBlank(policyId) || allocatedSeq <= 0L) {
            return;
        }
        try {
            TaskThrottleSequenceEntity current = mongoOps.findOne(
                    Query.query(Criteria.where("_id").is(TaskThrottleSequenceEntity.KEY_DELTA_SEQ)),
                    TaskThrottleSequenceEntity.class);
            if (current == null || current.getSeq() <= allocatedSeq) {
                return;
            }
            long committedSeq = nextGlobalDeltaSeq(mongoOps);
            mongoOps.updateFirst(
                    Query.query(Criteria.where("_id").is(policyId).and("deltaSeq").is(allocatedSeq)),
                    new Update().set("deltaSeq", committedSeq),
                    TaskThrottlePolicyEntity.class);
        } catch (RuntimeException ex) {
            log.warn("Best-effort restamp deltaSeq failed for policyId={}, allocatedSeq={}; relying on preSeq and periodic full sync: {}",
                    policyId, allocatedSeq, ex.getMessage());
        }
    }

    private static TaskThrottleSequenceEntity findAndModifySequenceWithRetry(
            MongoOperations mongoOps, Update update) {
        Query seqQuery = Query.query(Criteria.where("_id").is(TaskThrottleSequenceEntity.KEY_DELTA_SEQ));
        FindAndModifyOptions opts = FindAndModifyOptions.options().upsert(true).returnNew(true);
        DuplicateKeyException lastDup = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                return mongoOps.findAndModify(seqQuery, update, opts, TaskThrottleSequenceEntity.class);
            } catch (DuplicateKeyException dup) {
                lastDup = dup;
            }
        }
        throw new IllegalStateException("Failed to upsert global throttle deltaSeq counter after retries", lastDup);
    }

    private long nextDeltaSeq() {
        return nextGlobalDeltaSeq(mongo);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    public record AuthorizationDecision(
            boolean allowed,
            boolean protectedRun,
            long runEpoch,
            TaskThrottlePolicyDto policy,
            String errorCode,
            String reason) {

        public static AuthorizationDecision allowUnprotected() {
            return new AuthorizationDecision(true, false, 0L, null, null, null);
        }

        public static AuthorizationDecision allowProtected(long runEpoch, TaskThrottlePolicyDto policy) {
            return new AuthorizationDecision(true, true, runEpoch, policy, null, null);
        }

        public static AuthorizationDecision block(String errorCode, String reason) {
            return new AuthorizationDecision(false, false, 0L, null, errorCode, reason);
        }
    }
}
