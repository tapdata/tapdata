package com.tapdata.tm.throttle.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.LogPositionStatus;
import com.tapdata.tm.commons.throttle.SampleQuality;
import com.tapdata.tm.commons.throttle.TaskThrottleApplyReceipt;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.throttle.TimeQuality;
import com.tapdata.tm.commons.throttle.WaitReason;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.chart.ChartViewService;
import com.tapdata.tm.throttle.dto.TaskThrottleLiveStatusView;
import com.tapdata.tm.throttle.dto.TaskThrottleRankingResponse;
import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleLiveStatusEntity;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleTelemetryEntity;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Handles incremental Agent policy delta pulling, idempotent receipt ingestion,
 * 5s telemetry persistence, real-time wait status evaluation (5s renew / 15s unknown expiry),
 * and >= 90%-coverage dashboard data-rate rankings using union-deduplicated time intervals.
 */
@Service
@Slf4j
public class TaskThrottleTelemetryAndRankingService {

    public static final double MIN_RANKING_COVERAGE_RATIO = 0.90d;
    public static final int MAX_LIVE_TRACKERS = 5_000;
    private static final String ERR_NOT_AUTHORIZED = "NotAuthorized";
    private static final long LIVE_UNKNOWN_EXPIRE_MILLIS = TimeUnit.SECONDS.toMillis(ThrottleConstants.REALTIME_WAIT_UNKNOWN_SECONDS);
    private static final long LIVE_TRACKER_EVICT_IDLE_MILLIS = LIVE_UNKNOWN_EXPIRE_MILLIS * 4L;
    private static final long LIVE_STATUS_DOC_TTL_MILLIS = TimeUnit.SECONDS.toMillis(TaskThrottleLiveStatusEntity.LIVE_STATUS_TTL_SECONDS);
    private static final long HISTORICAL_BACKFILL_CUTOFF_MILLIS = TimeUnit.SECONDS.toMillis(30L);

    private static final Set<String> RANKABLE_TASK_KINDS = Set.of("sync", "migrate", "logCollector");

    private final MongoOperations mongo;
    private final TaskThrottleSampleConfigService sampleConfigService;
    private final Clock clock;

    @Autowired(required = false)
    private ChartViewService chartViewService;
    @Autowired(required = false)
    private TaskServiceImpl taskService;

    private final Map<String, LiveTaskTracker> liveTrackers = new ConcurrentHashMap<>();

    @Autowired
    public TaskThrottleTelemetryAndRankingService(
            MongoOperations mongo,
            TaskThrottleSampleConfigService sampleConfigService) {
        this(mongo, sampleConfigService, Clock.systemUTC());
    }

    public TaskThrottleTelemetryAndRankingService(
            MongoOperations mongo,
            TaskThrottleSampleConfigService sampleConfigService,
            Clock clock) {
        this.mongo = mongo;
        this.sampleConfigService = sampleConfigService;
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    public void setChartViewService(ChartViewService chartViewService) {
        this.chartViewService = chartViewService;
    }

    public void setTaskService(TaskServiceImpl taskService) {
        this.taskService = taskService;
    }

    /**
     * Pulls incremental task policies, authorized runEpochs, fencing directives for displaced runs,
     * and the latest CDC sampling interval configuration for the polling Agent.
     */
    public AgentThrottleDeltaResponse pullDelta(String agentId, long cursor) {
        return pullDelta(agentId, cursor, null);
    }

    public AgentThrottleDeltaResponse pullDelta(String agentId, long cursor, UserDetail caller) {
        long now = clock.millis();
        TaskThrottleSampleConfigService.ConfigSnapshot sampleCfg = sampleConfigService.getCurrentConfig();
        List<AgentThrottleDeltaResponse.TaskDirective> directives = new ArrayList<>();
        long maxSeq = Math.max(0L, cursor);
        String normalizedAgentId = trimToNull(agentId);

        if (mongo != null && normalizedAgentId != null) {
            Criteria activeCriteria = Criteria.where("currentAgentId").is(normalizedAgentId);
            if (cursor > 0L) {
                activeCriteria = activeCriteria.and("deltaSeq").gt(cursor);
            }
            List<TaskThrottlePolicyEntity> active = mongo.find(Query.query(activeCriteria), TaskThrottlePolicyEntity.class);
            if (active != null) {
                for (TaskThrottlePolicyEntity entity : active) {
                    if (caller != null && !caller.isRoot()
                            && !TaskThrottleExecutionGuardService.matchesCallerTenant(entity.getTenantId(), caller)) {
                        continue;
                    }
                    maxSeq = Math.max(maxSeq, entity.getDeltaSeq());
                    directives.add(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId(entity.getTenantId())
                            .taskKind(entity.getTaskKind())
                            .taskId(entity.getTaskId())
                            .authorizedRunEpoch(entity.getCurrentRunEpoch())
                            .protectedRun(entity.isProtectedRunActive())
                            .fenced(false)
                            .policy(TaskThrottleExecutionGuardService.toPolicyDto(entity))
                            .build());
                }
            }

            Criteria displacedCriteria = Criteria.where("previousAgentId").is(normalizedAgentId).and("currentAgentId").ne(normalizedAgentId);
            if (cursor > 0L) {
                displacedCriteria = displacedCriteria.and("deltaSeq").gt(cursor);
            }
            List<TaskThrottlePolicyEntity> displaced = mongo.find(Query.query(displacedCriteria), TaskThrottlePolicyEntity.class);
            if (displaced != null) {
                for (TaskThrottlePolicyEntity entity : displaced) {
                    if (caller != null && !caller.isRoot()
                            && !TaskThrottleExecutionGuardService.matchesCallerTenant(entity.getTenantId(), caller)) {
                        continue;
                    }
                    maxSeq = Math.max(maxSeq, entity.getDeltaSeq());
                    directives.add(AgentThrottleDeltaResponse.TaskDirective.builder()
                            .tenantId(entity.getTenantId())
                            .taskKind(entity.getTaskKind())
                            .taskId(entity.getTaskId())
                            .authorizedRunEpoch(entity.getCurrentRunEpoch())
                            .protectedRun(entity.isProtectedRunActive())
                            .fenced(true)
                            .policy(null)
                            .build());
                }
            }
        }

        boolean queriedAllActive = mongo != null && normalizedAgentId != null;
        return AgentThrottleDeltaResponse.builder()
                .schemaVersion(1)
                .cursor(maxSeq)
                .fullSync(queriedAllActive && cursor <= 0L)
                .serverTimeUtc(now)
                .sampleConfigVersion(sampleCfg.configVersion())
                .cdcSampleRefreshIntervalSeconds(sampleCfg.intervalSeconds())
                .directives(directives)
                .build();
    }

    /**
     * Ingests policy apply receipts idempotently by (taskKey, runEpoch, policyVersion).
     * Only monotonic receipts within [appliedVersion, desiredVersion] for the currently authorized runEpoch
     * update applied summary fields; applyStatus moves to APPLIED only when policyVersion reaches desiredVersion.
     */
    public void ingestReceipts(String agentId, List<TaskThrottleApplyReceipt> receipts) {
        ingestReceipts(agentId, receipts, null);
    }

    public void ingestReceipts(String agentId, List<TaskThrottleApplyReceipt> receipts, UserDetail caller) {
        if (mongo == null || receipts == null || receipts.isEmpty()) {
            return;
        }
        String normalizedAgentId = trimToNull(agentId);
        long now = clock.millis();
        for (TaskThrottleApplyReceipt receipt : receipts) {
            if (receipt == null) {
                continue;
            }
            String rawTaskKey = receipt.getTaskKey();
            if (rawTaskKey == null) {
                continue;
            }
            String taskId = extractTaskIdFromKey(rawTaskKey);
            TaskThrottlePolicyEntity policy = mongo.findOne(
                    Query.query(Criteria.where("_id").is(rawTaskKey)),
                    TaskThrottlePolicyEntity.class);
            if (policy == null && taskId != null && !taskId.isBlank()) {
                policy = mongo.findOne(
                        Query.query(Criteria.where("taskId").is(taskId)),
                        TaskThrottlePolicyEntity.class);
            }

            try {
                if (!verifyReceiptAuthorization(normalizedAgentId, policy, caller)) {
                    continue;
                }
            } catch (BizException authEx) {
                if (ERR_NOT_AUTHORIZED.equals(authEx.getErrorCode())) {
                    log.warn("Skipping unauthorized throttle apply receipt for taskKey={}, agentId={}: {}",
                            rawTaskKey, normalizedAgentId, authEx.getMessage());
                    continue;
                }
                throw authEx;
            }
            if (policy != null && (receipt.getPolicyVersion() <= 0L || receipt.getPolicyVersion() > policy.getDesiredVersion())) {
                continue;
            }

            String canonicalTaskKey = policy != null ? policy.getId() : rawTaskKey;
            String canonicalTaskId = policy != null ? policy.getTaskId() : taskId;
            String dedupKey = "RECEIPT:" + canonicalTaskKey + ":" + receipt.getRunEpoch() + ":" + receipt.getPolicyVersion();
            String receiptAgentId = receipt.getAgentId();

            try {
                mongo.insert(TaskThrottleChangeLogEntity.builder()
                        .id(UUID.randomUUID().toString())
                        .dedupKey(dedupKey)
                        .tenantId(policy != null ? policy.getTenantId() : null)
                        .taskKind(policy != null ? policy.getTaskKind() : null)
                        .taskKey(canonicalTaskKey)
                        .taskId(canonicalTaskId)
                        .eventType(TaskThrottleChangeLogEntity.EVENT_APPLY_RECEIPT)
                        .runEpoch(receipt.getRunEpoch())
                        .policyVersion(receipt.getPolicyVersion())
                        .outcome(receipt.getOutcome())
                        .reason(receipt.getReason())
                        .skippedVersions(receipt.getSkippedVersions())
                        .agentId(receiptAgentId != null ? receiptAgentId : normalizedAgentId)
                        .occurredAt(receipt.getAppliedAt() > 0L ? receipt.getAppliedAt() : now)
                        .build());
            } catch (DuplicateKeyException ignored) {
                // Already recorded: receipt redelivery still evaluates monotonic summary safely below
            }

            if (policy == null) {
                continue;
            }
            // Only current authorized runEpoch and monotonic policy versions can advance running summary.
            if (receipt.getRunEpoch() != policy.getCurrentRunEpoch()
                    || receipt.getPolicyVersion() < policy.getAppliedVersion()) {
                continue;
            }
            boolean appliedSuccess = "APPLIED".equalsIgnoreCase(receipt.getOutcome());
            long appliedAt = receipt.getAppliedAt() > 0L ? receipt.getAppliedAt() : now;
            if (appliedSuccess) {
                Map<ThrottlePhase, ThrottlePhaseLimit> snapshotPhases = resolvePhasesForVersion(policy, receipt.getPolicyVersion());
                boolean settledLatestDesired = receipt.getPolicyVersion() == policy.getDesiredVersion();
                boolean clearsLazyGrace = policy.getLazyActivatedAt() > 0L
                        && (policy.getLazyActivatedTargetVersion() <= 0L
                        || receipt.getPolicyVersion() >= policy.getLazyActivatedTargetVersion());
                if (settledLatestDesired) {
                    Query latestCasQ = Query.query(Criteria.where("_id").is(policy.getId())
                            .and("currentRunEpoch").is(policy.getCurrentRunEpoch())
                            .and("desiredVersion").is(policy.getDesiredVersion())
                            .and("appliedVersion").lte(receipt.getPolicyVersion()));
                    Update latestUpdate = new Update()
                            .set("appliedVersion", receipt.getPolicyVersion())
                            .set("appliedAt", appliedAt)
                            .set("applyStatus", TaskThrottlePolicyEntity.APPLY_APPLIED)
                            .set("lastApplyReason", null);
                    if (clearsLazyGrace) {
                        latestUpdate.set("lazyActivatedAt", 0L);
                    }
                    if (snapshotPhases != null) {
                        latestUpdate.set("appliedPhases", snapshotPhases);
                    }
                    var latestRes = mongo.updateFirst(latestCasQ, latestUpdate, TaskThrottlePolicyEntity.class);
                    if (latestRes != null && latestRes.getModifiedCount() > 0L) {
                        continue;
                    }
                }
                // Intermediate version (< desiredVersion), or desiredVersion concurrently advanced:
                // advance appliedVersion/appliedPhases monotonically without overwriting APPLY_PENDING.
                Query intermediateCasQ = Query.query(Criteria.where("_id").is(policy.getId())
                        .and("currentRunEpoch").is(policy.getCurrentRunEpoch())
                        .and("appliedVersion").lte(receipt.getPolicyVersion()));
                Update intermediateUpdate = new Update()
                        .set("appliedVersion", receipt.getPolicyVersion())
                        .set("appliedAt", appliedAt);
                if (clearsLazyGrace) {
                    intermediateUpdate.set("lazyActivatedAt", 0L);
                }
                if (snapshotPhases != null) {
                    intermediateUpdate.set("appliedPhases", snapshotPhases);
                }
                mongo.updateFirst(intermediateCasQ, intermediateUpdate, TaskThrottlePolicyEntity.class);
            } else if (receipt.getPolicyVersion() == policy.getDesiredVersion()) {
                // Keep last successful appliedVersion/appliedPhases intact; only mark FAILED if still on this desiredVersion.
                Query failQ = Query.query(Criteria.where("_id").is(policy.getId())
                        .and("currentRunEpoch").is(policy.getCurrentRunEpoch())
                        .and("desiredVersion").is(policy.getDesiredVersion()));
                Update u = new Update()
                        .set("applyStatus", TaskThrottlePolicyEntity.APPLY_FAILED)
                        .set("lastApplyReason", receipt.getReason());
                mongo.updateFirst(failQ, u, TaskThrottlePolicyEntity.class);
            }
        }
    }

    /**
     * Persists telemetry windows deduplicated by (taskId, runEpoch, sampleSeq, phase, direction)
     * and refreshes real-time throttling status only for current epoch & strictly newer non-backfill sequences.
     */
    public void ingestTelemetry(String agentId, Map<String, List<TaskThrottleTelemetrySample>> samplesByTask) {
        ingestTelemetry(agentId, samplesByTask, null);
    }

    public void ingestTelemetry(
            String agentId,
            Map<String, List<TaskThrottleTelemetrySample>> samplesByTask,
            UserDetail caller) {
        if (samplesByTask == null || samplesByTask.isEmpty()) {
            return;
        }
        String normalizedAgentId = trimToNull(agentId);
        long nowUtc = clock.millis();
        int acceptedTasks = 0;
        BizException firstAuthFailure = null;
        for (Map.Entry<String, List<TaskThrottleTelemetrySample>> entry : samplesByTask.entrySet()) {
            String rawTaskId = entry.getKey();
            String taskId = trimToNull(rawTaskId);
            List<TaskThrottleTelemetrySample> list = entry.getValue();
            if (taskId == null || list == null || list.isEmpty()) {
                continue;
            }

            TaskThrottlePolicyEntity policy = mongo == null ? null : mongo.findOne(
                    Query.query(Criteria.where("taskId").is(taskId)), TaskThrottlePolicyEntity.class);
            TaskDto verifiedTask;
            try {
                verifiedTask = verifyTelemetryTaskAuthorization(taskId, normalizedAgentId, policy, caller);
            } catch (BizException authEx) {
                if (firstAuthFailure == null) {
                    firstAuthFailure = authEx;
                }
                log.warn("Skipping unauthorized or deleted task {} telemetry from agent {}: {}",
                        taskId, normalizedAgentId, authEx.getMessage());
                continue;
            }
            acceptedTasks++;
            String resolvedTenantId = policy != null
                    ? policy.getTenantId()
                    : resolveTaskTenantId(verifiedTask, caller);
            String resolvedTaskKind = policy != null
                    ? policy.getTaskKind()
                    : (verifiedTask == null ? null : verifiedTask.getSyncType());

            long authorizedEpoch = policy == null ? 0L : policy.getCurrentRunEpoch();
            List<TaskThrottleTelemetrySample> liveBatch = new ArrayList<>(list.size());
            for (TaskThrottleTelemetrySample sample : list) {
                if (sample == null || sample.getPhase() == null || sample.getDirection() == null) {
                    continue;
                }
                if (mongo != null) {
                    String sampleDocId = TaskThrottleTelemetryEntity.buildSampleId(
                            taskId, sample.getRunEpoch(), sample.getSampleSeq(), sample.getPhase(), sample.getDirection());
                    TaskThrottleTelemetryEntity doc = TaskThrottleTelemetryEntity.builder()
                            .id(sampleDocId)
                            .tenantId(resolvedTenantId)
                            .taskKind(resolvedTaskKind)
                            .taskId(taskId)
                            .agentId(normalizedAgentId != null ? normalizedAgentId : agentId)
                            .receivedAtUtc(nowUtc)
                            .expireAt(new Date(sample.getWindowEndUtc() > 0L ? sample.getWindowEndUtc() : nowUtc))
                            .runEpoch(sample.getRunEpoch())
                            .sampleSeq(sample.getSampleSeq())
                            .meterVersion(sample.getMeterVersion())
                            .sampleConfigVersion(sample.getSampleConfigVersion())
                            .cdcSampleRefreshIntervalSeconds(sample.getCdcSampleRefreshIntervalSeconds())
                            .phase(sample.getPhase())
                            .direction(sample.getDirection())
                            .windowStartUtc(sample.getWindowStartUtc())
                            .windowEndUtc(sample.getWindowEndUtc())
                            .durationNanos(sample.getDurationNanos())
                            .timeQuality(sample.getTimeQuality())
                            .appliedVersion(sample.getAppliedVersion())
                            .admittedEvents(sample.getAdmittedEvents())
                            .estimatedAdmittedBytes(sample.getEstimatedAdmittedBytes())
                            .sampleCount(sample.getSampleCount())
                            .sampleQuality(sample.getSampleQuality())
                            .cancelledAfterDebitEvents(sample.getCancelledAfterDebitEvents())
                            .cancelledEstimatedBytes(sample.getCancelledEstimatedBytes())
                            .waitReason(sample.getWaitReason())
                            .waitingDimensions(sample.getWaitingDimensions())
                            .bufferWatermark(sample.getBufferWatermark())
                            .logPositionStatus(sample.getLogPositionStatus())
                            .build();
                    try {
                        mongo.insert(doc);
                    } catch (DuplicateKeyException ignored) {
                        // Duplicate upload still doesn't renew older live status
                    }
                }

                // Update live status ONLY when epoch matches current authorized epoch (when known) AND not backfill.
                if (authorizedEpoch > 0L && sample.getRunEpoch() != authorizedEpoch) {
                    continue;
                }
                boolean isHistoricalBackfill = sample.getWindowEndUtc() > 0L
                        && (nowUtc - sample.getWindowEndUtc() > HISTORICAL_BACKFILL_CUTOFF_MILLIS);
                if (isHistoricalBackfill) {
                    continue;
                }
                liveBatch.add(sample);
            }
            if (!liveBatch.isEmpty()) {
                if (mongo != null && policy != null && authorizedEpoch > 0L && policy.getLazyActivatedAt() > 0L) {
                    mongo.updateFirst(
                            Query.query(Criteria.where("_id").is(policy.getId())
                                    .and("currentRunEpoch").is(authorizedEpoch)
                                    .and("lazyActivatedAt").gt(0L)),
                            new Update().set("lazyActivatedAt", 0L),
                            TaskThrottlePolicyEntity.class);
                }
                if (mongo != null) {
                    upsertPersistedLiveStatusBatch(taskId, liveBatch, authorizedEpoch, nowUtc);
                } else {
                    LiveTaskTracker tracker = getOrCreateLiveTrackerBounded(taskId, nowUtc);
                    if (tracker != null) {
                        for (TaskThrottleTelemetrySample liveSample : liveBatch) {
                            tracker.updateFromSample(liveSample, authorizedEpoch, nowUtc);
                        }
                    }
                }
            }
        }
        if (acceptedTasks == 0 && firstAuthFailure != null) {
            throw firstAuthFailure;
        }
    }

    private boolean verifyReceiptAuthorization(
            String normalizedAgentId,
            TaskThrottlePolicyEntity policy,
            UserDetail caller) {
        if (caller == null) {
            return true;
        }
        if (policy == null) {
            return false;
        }
        if (!caller.isRoot()) {
            if (!TaskThrottleExecutionGuardService.matchesCallerTenant(policy.getTenantId(), caller)) {
                throw new BizException(ERR_NOT_AUTHORIZED, "Caller tenant does not match task throttle policy tenant");
            }
            if (!isAuthorizedTaskAgent(normalizedAgentId, policy.getCurrentAgentId(), policy.getPreviousAgentId())) {
                throw new BizException(ERR_NOT_AUTHORIZED,
                        "Agent is not authorized to report throttle receipt for task " + policy.getTaskId());
            }
        }
        return true;
    }

    private TaskDto verifyTelemetryTaskAuthorization(
            String taskId,
            String normalizedAgentId,
            TaskThrottlePolicyEntity policy,
            UserDetail caller) {
        if (caller == null || caller.isRoot()) {
            return null;
        }
        if (policy != null) {
            if (!TaskThrottleExecutionGuardService.matchesCallerTenant(policy.getTenantId(), caller)) {
                throw new BizException(ERR_NOT_AUTHORIZED,
                        "Caller tenant does not match task throttle policy tenant for task " + taskId);
            }
            if (!isAuthorizedTaskAgent(normalizedAgentId, policy.getCurrentAgentId(), policy.getPreviousAgentId())) {
                throw new BizException(ERR_NOT_AUTHORIZED,
                        "Agent is not authorized to report telemetry for task " + taskId);
            }
            return null;
        }
        if (taskService == null || !ObjectId.isValid(taskId)) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Caller is not authorized to report telemetry for unknown task " + taskId);
        }
        TaskDto ownedTask;
        try {
            ownedTask = taskService.checkExistById(new ObjectId(taskId), caller);
        } catch (BizException ex) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Caller is not authorized to report telemetry for task " + taskId);
        }
        if (ownedTask == null) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Caller is not authorized to report telemetry for task " + taskId);
        }
        String assignedAgent = trimToNull(ownedTask.getAgentId());
        if (assignedAgent != null && normalizedAgentId != null && !assignedAgent.equals(normalizedAgentId)) {
            throw new BizException(ERR_NOT_AUTHORIZED,
                    "Agent is not authorized to report telemetry for task " + taskId);
        }
        return ownedTask;
    }

    private static boolean isAuthorizedTaskAgent(
            String reportingAgentId,
            String currentAgentId,
            String previousAgentId) {
        String current = trimToNull(currentAgentId);
        String previous = trimToNull(previousAgentId);
        if (current == null && previous == null) {
            return true;
        }
        if (reportingAgentId == null) {
            return false;
        }
        return reportingAgentId.equals(current) || reportingAgentId.equals(previous);
    }

    private static String resolveTaskTenantId(TaskDto taskDto, UserDetail caller) {
        if (taskDto != null) {
            String customId = trimToNull(taskDto.getCustomId());
            if (customId != null) {
                return customId;
            }
            String userId = trimToNull(taskDto.getUserId());
            if (userId != null) {
                return userId;
            }
        }
        if (caller != null) {
            String callerTenant = trimToNull(caller.getCustomerId());
            return callerTenant != null ? callerTenant : trimToNull(caller.getUserId());
        }
        return null;
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private LiveTaskTracker getOrCreateLiveTrackerBounded(String taskId, long nowUtc) {
        LiveTaskTracker existing = liveTrackers.get(taskId);
        if (existing != null) {
            return existing;
        }
        if (liveTrackers.size() >= MAX_LIVE_TRACKERS) {
            liveTrackers.entrySet().removeIf(e -> {
                LiveTaskTracker tracker = e.getValue();
                return tracker == null || tracker.isIdleForEviction(nowUtc);
            });
            if (liveTrackers.size() >= MAX_LIVE_TRACKERS) {
                return null;
            }
        }
        return liveTrackers.computeIfAbsent(taskId, LiveTaskTracker::new);
    }

    public TaskThrottleLiveStatusView evaluateLiveStatus(String taskId) {
        if (taskId == null) {
            return null;
        }
        long nowUtc = clock.millis();
        if (mongo != null) {
            TaskThrottleLiveStatusEntity entity = mongo.findOne(
                    Query.query(Criteria.where("_id").is(taskId)), TaskThrottleLiveStatusEntity.class);
            return entity == null ? emptyLiveStatusView(taskId) : toLiveStatusView(entity, nowUtc);
        }
        LiveTaskTracker tracker = liveTrackers.get(taskId);
        return tracker == null ? emptyLiveStatusView(taskId) : tracker.toView(nowUtc);
    }

    public Map<String, TaskThrottleLiveStatusView> evaluateLiveStatuses(List<String> taskIds) {
        Map<String, TaskThrottleLiveStatusView> map = new LinkedHashMap<>();
        List<String> normalizedIds = new ArrayList<>();
        if (taskIds != null) {
            for (String taskId : taskIds) {
                if (taskId != null && !taskId.isBlank() && !map.containsKey(taskId)) {
                    map.put(taskId, emptyLiveStatusView(taskId));
                    normalizedIds.add(taskId);
                }
            }
        }
        long nowUtc = clock.millis();
        if (mongo != null && !normalizedIds.isEmpty()) {
            List<TaskThrottleLiveStatusEntity> persisted = mongo.find(
                    Query.query(Criteria.where("_id").in(normalizedIds)),
                    TaskThrottleLiveStatusEntity.class);
            if (persisted != null) {
                for (TaskThrottleLiveStatusEntity entity : persisted) {
                    if (entity == null) {
                        continue;
                    }
                    String tid = entity.getTaskId();
                    if (tid != null && map.containsKey(tid)) {
                        map.put(tid, toLiveStatusView(entity, nowUtc));
                    }
                }
            }
            Map<String, Set<ThrottlePhase>> configuredByTaskId = loadConfiguredPhases(map.keySet());
            for (Map.Entry<String, TaskThrottleLiveStatusView> entry : map.entrySet()) {
                Set<ThrottlePhase> phases = configuredByTaskId.getOrDefault(entry.getKey(), Set.of());
                TaskThrottleLiveStatusView view = entry.getValue();
                view.setConfiguredPhases(phases);
                view.setPolicyConfigured(!phases.isEmpty());
                if (phases.isEmpty()) {
                    view.setStatusUnknown(false);
                }
            }
        } else if (!normalizedIds.isEmpty()) {
            for (String taskId : normalizedIds) {
                LiveTaskTracker tracker = liveTrackers.get(taskId);
                if (tracker != null) {
                    map.put(taskId, tracker.toView(nowUtc));
                }
            }
        }
        return map;
    }

    private void upsertPersistedLiveStatusBatch(
            String taskId,
            List<TaskThrottleTelemetrySample> samples,
            long authorizedEpoch,
            long nowUtc) {
        if (samples == null || samples.isEmpty()) {
            return;
        }
        long batchEpoch = authorizedEpoch;
        if (batchEpoch <= 0L) {
            batchEpoch = Long.MIN_VALUE;
            for (TaskThrottleTelemetrySample s : samples) {
                if (s != null && s.getRunEpoch() > batchEpoch) {
                    batchEpoch = s.getRunEpoch();
                }
            }
            if (batchEpoch == Long.MIN_VALUE) {
                return;
            }
        }
        Map<String, TaskThrottleLiveStatusEntity.SlotState> mergedIncoming = new HashMap<>(Math.max(2, samples.size()));
        for (TaskThrottleTelemetrySample sample : samples) {
            if (sample == null || sample.getPhase() == null || sample.getDirection() == null) {
                continue;
            }
            if (sample.getRunEpoch() != batchEpoch) {
                continue;
            }
            String slotKey = sample.getPhase() + ":" + sample.getDirection();
            TaskThrottleLiveStatusEntity.SlotState prevIncoming = mergedIncoming.get(slotKey);
            if (prevIncoming != null && sample.getSampleSeq() <= prevIncoming.getSampleSeq()) {
                continue;
            }
            Set<ThrottleDimension> rawDims = sample.getWaitingDimensions();
            Set<ThrottleDimension> dims = (rawDims == null || rawDims.isEmpty())
                    ? EnumSet.noneOf(ThrottleDimension.class)
                    : EnumSet.copyOf(rawDims);
            WaitReason waitReason = sample.getWaitReason();
            LogPositionStatus logPos = sample.getLogPositionStatus();
            mergedIncoming.put(slotKey, TaskThrottleLiveStatusEntity.SlotState.builder()
                    .phase(sample.getPhase())
                    .direction(sample.getDirection())
                    .sampleSeq(sample.getSampleSeq())
                    .waitReason(waitReason == null ? WaitReason.NONE : waitReason)
                    .waitingDimensions(dims)
                    .appliedVersion(sample.getAppliedVersion())
                    .bufferWatermark(sample.getBufferWatermark())
                    .logPositionStatus(logPos == null ? LogPositionStatus.UNKNOWN : logPos)
                    .receivedAtUtc(nowUtc)
                    .build());
        }
        if (mergedIncoming.isEmpty()) {
            return;
        }

        for (int attempt = 0; attempt < 4; attempt++) {
            TaskThrottleLiveStatusEntity existing = mongo.findOne(
                    Query.query(Criteria.where("_id").is(taskId)), TaskThrottleLiveStatusEntity.class);
            if (existing == null) {
                TaskThrottleLiveStatusEntity created = TaskThrottleLiveStatusEntity.builder()
                        .id(taskId)
                        .taskId(taskId)
                        .docVersion(1L)
                        .runEpoch(batchEpoch)
                        .throttlingActive(computeThrottlingActive(mergedIncoming))
                        .lastReceivedAtUtc(nowUtc)
                        .expireAt(new Date(nowUtc + LIVE_STATUS_DOC_TTL_MILLIS))
                        .slots(new HashMap<>(mergedIncoming))
                        .build();
                try {
                    mongo.insert(created);
                    return;
                } catch (DuplicateKeyException ignored) {
                    continue;
                }
            }

            long currentEpoch = existing.getRunEpoch();
            boolean epochReset;
            long nextEpoch;
            if (authorizedEpoch > 0L) {
                if (authorizedEpoch < currentEpoch) {
                    return;
                }
                epochReset = authorizedEpoch > currentEpoch;
                nextEpoch = authorizedEpoch;
            } else if (batchEpoch > currentEpoch) {
                epochReset = true;
                nextEpoch = batchEpoch;
            } else if (batchEpoch < currentEpoch) {
                return;
            } else {
                epochReset = false;
                nextEpoch = currentEpoch;
            }

            Map<String, TaskThrottleLiveStatusEntity.SlotState> existingSlots = existing.getSlots();
            Map<String, TaskThrottleLiveStatusEntity.SlotState> nextSlots = (epochReset || existingSlots == null)
                    ? new HashMap<>(mergedIncoming.size())
                    : new HashMap<>(existingSlots);
            boolean anySlotAdvanced = epochReset;
            for (Map.Entry<String, TaskThrottleLiveStatusEntity.SlotState> entry : mergedIncoming.entrySet()) {
                String slotKey = entry.getKey();
                TaskThrottleLiveStatusEntity.SlotState candidate = entry.getValue();
                if (!epochReset && existingSlots != null) {
                    TaskThrottleLiveStatusEntity.SlotState prevSlot = existingSlots.get(slotKey);
                    if (prevSlot != null && candidate.getSampleSeq() <= prevSlot.getSampleSeq()) {
                        continue;
                    }
                }
                nextSlots.put(slotKey, candidate);
                anySlotAdvanced = true;
            }
            if (!anySlotAdvanced) {
                return;
            }

            long nextLastReceived = Math.max(existing.getLastReceivedAtUtc(), nowUtc);
            long nextDocVersion = existing.getDocVersion() + 1L;
            Date nextExpireAt = new Date(nextLastReceived + LIVE_STATUS_DOC_TTL_MILLIS);
            boolean nextThrottlingActive = computeThrottlingActive(nextSlots);

            TaskThrottleLiveStatusEntity updated = mongo.findAndModify(
                    Query.query(Criteria.where("_id").is(taskId).and("docVersion").is(existing.getDocVersion())),
                    new Update()
                            .set("taskId", taskId)
                            .set("runEpoch", nextEpoch)
                            .set("throttlingActive", nextThrottlingActive)
                            .set("lastReceivedAtUtc", nextLastReceived)
                            .set("expireAt", nextExpireAt)
                            .set("slots", nextSlots)
                            .set("docVersion", nextDocVersion),
                    FindAndModifyOptions.options().returnNew(true),
                    TaskThrottleLiveStatusEntity.class);
            if (updated != null) {
                return;
            }
        }
    }

    private static boolean computeThrottlingActive(Map<String, TaskThrottleLiveStatusEntity.SlotState> slots) {
        if (slots == null || slots.isEmpty()) {
            return false;
        }
        for (TaskThrottleLiveStatusEntity.SlotState sw : slots.values()) {
            if (sw == null) {
                continue;
            }
            Set<ThrottleDimension> dims = sw.getWaitingDimensions();
            if (sw.getWaitReason() == WaitReason.RATE_WAIT
                    && sw.getPhase() != null
                    && dims != null && !dims.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static TaskThrottleLiveStatusView emptyLiveStatusView(String taskId) {
        return TaskThrottleLiveStatusView.builder()
                .taskId(taskId)
                .throttlingActive(false)
                .statusUnknown(false)
                .policyConfigured(false)
                .configuredPhases(Set.of())
                .runEpoch(0L)
                .activeWaits(List.of())
                .activeDimensionsByPhase(Map.of())
                .build();
    }

    private static TaskThrottleLiveStatusView toLiveStatusView(TaskThrottleLiveStatusEntity entity, long nowUtc) {
        long lastReceived = entity.getLastReceivedAtUtc();
        boolean unknown = lastReceived > 0L && (nowUtc - lastReceived > LIVE_UNKNOWN_EXPIRE_MILLIS);
        List<TaskThrottleLiveStatusView.ActiveWaitDetail> activeWaits = new ArrayList<>();
        Map<ThrottlePhase, Set<ThrottleDimension>> byPhase = new EnumMap<>(ThrottlePhase.class);
        boolean anyRateWait = false;

        Map<String, TaskThrottleLiveStatusEntity.SlotState> slots = entity.getSlots();
        if (!unknown && slots != null) {
            for (TaskThrottleLiveStatusEntity.SlotState sw : slots.values()) {
                if (sw == null) {
                    continue;
                }
                WaitReason waitReason = sw.getWaitReason();
                if (waitReason == null || waitReason == WaitReason.NONE) {
                    continue;
                }
                ThrottlePhase phase = sw.getPhase();
                LogPositionStatus logPos = sw.getLogPositionStatus();
                Set<ThrottleDimension> rawDims = sw.getWaitingDimensions();
                Set<ThrottleDimension> dims = (rawDims == null || rawDims.isEmpty())
                        ? Set.of()
                        : EnumSet.copyOf(rawDims);
                activeWaits.add(TaskThrottleLiveStatusView.ActiveWaitDetail.builder()
                        .phase(phase)
                        .direction(sw.getDirection())
                        .waitReason(waitReason)
                        .waitingDimensions(dims)
                        .appliedVersion(sw.getAppliedVersion())
                        .bufferWatermark(sw.getBufferWatermark())
                        .logPositionStatus(logPos == null ? LogPositionStatus.UNKNOWN : logPos)
                        .build());
                if (waitReason == WaitReason.RATE_WAIT && !dims.isEmpty() && phase != null) {
                    anyRateWait = true;
                    byPhase.computeIfAbsent(phase, p -> EnumSet.noneOf(ThrottleDimension.class))
                            .addAll(dims);
                }
            }
        }
        return TaskThrottleLiveStatusView.builder()
                .taskId(entity.getTaskId())
                .throttlingActive(anyRateWait)
                .statusUnknown(unknown)
                .policyConfigured(false)
                .configuredPhases(Set.of())
                .runEpoch(entity.getRunEpoch())
                .lastReportedAtUtc(lastReceived > 0L ? lastReceived : null)
                .activeWaits(activeWaits)
                .activeDimensionsByPhase(byPhase)
                .build();
    }

    private Map<String, Set<ThrottlePhase>> loadConfiguredPhases(Set<String> taskIds) {
        Map<String, Set<ThrottlePhase>> result = new HashMap<>();
        if (mongo == null || taskIds == null || taskIds.isEmpty()) {
            return result;
        }
        List<TaskThrottlePolicyEntity> policies = mongo.find(
                Query.query(Criteria.where("taskId").in(taskIds)),
                TaskThrottlePolicyEntity.class);
        if (policies != null) {
            for (TaskThrottlePolicyEntity policy : policies) {
                if (policy == null || policy.getTaskId() == null) {
                    continue;
                }
                EnumSet<ThrottlePhase> enabled = EnumSet.noneOf(ThrottlePhase.class);
                if (policy.getPhases() != null) {
                    for (Map.Entry<ThrottlePhase, ThrottlePhaseLimit> phaseEntry : policy.getPhases().entrySet()) {
                        if (phaseEntry.getKey() != null
                                && phaseEntry.getValue() != null
                                && phaseEntry.getValue().isEnabled()) {
                            enabled.add(phaseEntry.getKey());
                        }
                    }
                }
                if (!enabled.isEmpty()) {
                    result.computeIfAbsent(policy.getTaskId(), k -> EnumSet.noneOf(ThrottlePhase.class))
                            .addAll(enabled);
                }
            }
        }
        return result;
    }

    public void clearLiveStatus(String taskId) {
        if (taskId != null) {
            liveTrackers.remove(taskId);
            if (mongo != null) {
                mongo.remove(Query.query(Criteria.where("_id").is(taskId)), TaskThrottleLiveStatusEntity.class);
            }
        }
    }

    /**
     * Computes Dashboard Estimated Data Rate ranking (MB/s) using only event-v1 samples,
     * merging overlapping FULL/CDC intervals on the same direction by union, and enforcing >= 90% window coverage.
     */
    public TaskThrottleRankingResponse queryEstimatedDataRateRanking(
            UserDetail user,
            ThrottleDirection direction,
            long windowSeconds,
            int topN) {
        ThrottleDirection resolvedDir = direction == null ? ThrottleDirection.OUTPUT : direction;
        if (windowSeconds < ThrottleConstants.MIN_RANKING_WINDOW_SECONDS
                || windowSeconds > ThrottleConstants.MAX_RANKING_WINDOW_SECONDS) {
            throw new BizException(
                    ThrottleConstants.ERR_INVALID_WINDOW,
                    "windowSeconds must be between " + ThrottleConstants.MIN_RANKING_WINDOW_SECONDS
                            + " and " + ThrottleConstants.MAX_RANKING_WINDOW_SECONDS + ", got " + windowSeconds);
        }
        long resolvedWinSec = windowSeconds;
        int resolvedTop = Math.max(1, Math.min(50, topN <= 0 ? 5 : topN));

        long windowEndUtc = clock.millis();
        long windowStartUtc = windowEndUtc - TimeUnit.SECONDS.toMillis(resolvedWinSec);

        List<TaskDto> authorizedTasks = (chartViewService != null && user != null)
                ? chartViewService.getViewTaskDtoByUser(user)
                : List.of();
        Map<String, TaskDto> taskById = new LinkedHashMap<>();
        if (authorizedTasks != null) {
            for (TaskDto t : authorizedTasks) {
                if (t == null || t.getId() == null) {
                    continue;
                }
                String kind = TaskThrottlePolicyService.normalizeSupportedKindOrNull(t.getSyncType());
                if (kind != null && RANKABLE_TASK_KINDS.contains(kind)) {
                    taskById.put(t.getId().toHexString(), t);
                }
            }
        }

        List<TaskThrottleRankingResponse.RankingItem> qualified = new ArrayList<>();
        List<TaskThrottleRankingResponse.ExcludedItem> excluded = new ArrayList<>();

        if (mongo != null && !taskById.isEmpty()) {
            Query query = Query.query(Criteria.where("taskId").in(taskById.keySet())
                    .and("meterVersion").is(ThrottleConstants.METER_VERSION)
                    .and("direction").is(resolvedDir)
                    .and("windowEndUtc").gte(windowStartUtc)
                    .and("windowStartUtc").lte(windowEndUtc));
            List<TaskThrottleTelemetryEntity> allSamples = mongo.find(query, TaskThrottleTelemetryEntity.class);
            Map<String, List<TaskThrottleTelemetryEntity>> byTask = new HashMap<>();
            if (allSamples != null) {
                for (TaskThrottleTelemetryEntity s : allSamples) {
                    byTask.computeIfAbsent(s.getTaskId(), k -> new ArrayList<>()).add(s);
                }
            }

            Map<String, TaskThrottlePolicyEntity> policyByTaskId = loadPoliciesByTaskId(taskById.keySet());

            for (Map.Entry<String, TaskDto> entry : taskById.entrySet()) {
                String taskId = entry.getKey();
                TaskDto task = entry.getValue();
                List<TaskThrottleTelemetryEntity> taskSamples = byTask.getOrDefault(taskId, List.of());
                TaskThrottlePolicyEntity policy = policyByTaskId.get(taskId);
                long targetRunEpoch = policy != null && policy.getCurrentRunEpoch() > 0L
                        ? policy.getCurrentRunEpoch()
                        : taskSamples.stream().mapToLong(TaskThrottleTelemetryEntity::getRunEpoch).max().orElse(0L);

                List<long[]> validIntervals = new ArrayList<>();
                long totalValidBytes = 0L;
                boolean sawUnaligned = false;
                boolean sawMissingBytes = false;

                for (TaskThrottleTelemetryEntity s : taskSamples) {
                    if (s.getRunEpoch() != targetRunEpoch) {
                        continue;
                    }
                    if (s.getTimeQuality() == TimeQuality.UNALIGNED) {
                        sawUnaligned = true;
                        continue;
                    }
                    if (s.getSampleQuality() != SampleQuality.VALID || s.getEstimatedAdmittedBytes() == null) {
                        sawMissingBytes = true;
                        continue;
                    }
                    long clippedStart = Math.max(windowStartUtc, s.getWindowStartUtc());
                    long clippedEnd = Math.min(windowEndUtc, s.getWindowEndUtc());
                    if (clippedEnd > clippedStart) {
                        validIntervals.add(new long[]{clippedStart, clippedEnd});
                        long rawBytes = Math.max(0L, s.getEstimatedAdmittedBytes());
                        long sampleSpanMs = s.getWindowEndUtc() - s.getWindowStartUtc();
                        long clippedSpanMs = clippedEnd - clippedStart;
                        long effectiveBytes = (sampleSpanMs > 0L && clippedSpanMs < sampleSpanMs)
                                ? Math.round((double) rawBytes * clippedSpanMs / sampleSpanMs)
                                : rawBytes;
                        totalValidBytes += Math.max(0L, effectiveBytes);
                    }
                }

                double coveredSec = mergeIntervalUnionMillis(validIntervals) / 1000.0d;
                double coverageRatio = Math.min(1.0d, coveredSec / resolvedWinSec);

                if (coveredSec <= 0.0d || coverageRatio < MIN_RANKING_COVERAGE_RATIO) {
                    String reason = sawUnaligned
                            ? "CLOCK_UNALIGNED"
                            : (sawMissingBytes ? "MISSING_BYTES_OR_SAMPLE" : "COVERAGE_BELOW_90_PERCENT");
                    excluded.add(TaskThrottleRankingResponse.ExcludedItem.builder()
                            .taskId(taskId)
                            .taskName(task.getName())
                            .taskKind(TaskThrottlePolicyService.normalizeSupportedKindOrNull(task.getSyncType()))
                            .coveredSeconds(coveredSec)
                            .coverageRatio(coverageRatio)
                            .reason(reason)
                            .build());
                    continue;
                }

                double bytesPerSec = totalValidBytes / coveredSec;
                double mbPerSec = bytesPerSec / ThrottleConstants.BYTES_PER_MB;
                qualified.add(TaskThrottleRankingResponse.RankingItem.builder()
                        .taskId(taskId)
                        .taskName(task.getName())
                        .taskKind(TaskThrottlePolicyService.normalizeSupportedKindOrNull(task.getSyncType()))
                        .estimatedBytesPerSec(bytesPerSec)
                        .estimatedMbPerSec(mbPerSec)
                        .totalEstimatedBytes(totalValidBytes)
                        .coveredSeconds(coveredSec)
                        .coverageRatio(coverageRatio)
                        .throttleEnabled(TaskThrottleExecutionGuardService.hasEnabledPhase(policy))
                        .liveStatus(evaluateLiveStatus(taskId))
                        .build());
            }
        }

        qualified.sort(Comparator.comparingDouble(TaskThrottleRankingResponse.RankingItem::getEstimatedBytesPerSec).reversed());
        List<TaskThrottleRankingResponse.RankingItem> topItems = qualified.size() > resolvedTop
                ? new ArrayList<>(qualified.subList(0, resolvedTop))
                : qualified;

        return TaskThrottleRankingResponse.builder()
                .meterVersion(ThrottleConstants.METER_VERSION)
                .direction(resolvedDir)
                .windowSeconds(resolvedWinSec)
                .minCoverageRatio(MIN_RANKING_COVERAGE_RATIO)
                .items(topItems)
                .excluded(excluded)
                .build();
    }

    /**
     * Translates an optional {@code throttleStatus} filter field on task list queries into a pre-pagination
     * Mongo {@code _id} condition and removes the virtual {@code throttleStatus} key from {@code where}.
     *
     * @return {@code true} if querying should proceed, {@code false} when the positive match set is empty.
     */
    public boolean applyThrottleStatusWhere(Where where) {
        if (where == null || !where.containsKey("throttleStatus")) {
            return true;
        }
        Object rawObj = where.remove("throttleStatus");
        if (rawObj == null) {
            return true;
        }
        String mode = normalizeThrottleStatusFilter(String.valueOf(rawObj));
        if (mode == null) {
            return true;
        }
        Set<String> matchedIds = findTaskIdsForThrottleFilter(mode);
        List<ObjectId> objectIds = new ArrayList<>(matchedIds.size());
        for (String id : matchedIds) {
            if (ObjectId.isValid(id)) {
                objectIds.add(new ObjectId(id));
            }
        }
        if ("disabled".equals(mode)) {
            if (!objectIds.isEmpty()) {
                return mergeIdOperatorIntoWhere(where, "$nin", objectIds);
            }
            return true;
        }
        if (objectIds.isEmpty()) {
            return false;
        }
        return mergeIdOperatorIntoWhere(where, "$in", objectIds);
    }

    public Set<String> findTaskIdsForThrottleFilter(String rawThrottleStatus) {
        String mode = normalizeThrottleStatusFilter(rawThrottleStatus);
        if (mode == null) {
            return Set.of();
        }
        Set<String> throttlingIds = new java.util.LinkedHashSet<>();
        Set<String> unknownIds = new java.util.LinkedHashSet<>();
        long nowUtc = clock.millis();
        boolean needThrottlingIds = "throttling".equals(mode) || "configured_idle".equals(mode) || "disabled".equals(mode);
        boolean needUnknownIds = "unknown".equals(mode) || "configured_idle".equals(mode) || "disabled".equals(mode);
        if (mongo != null) {
            long activeCutoff = nowUtc - LIVE_UNKNOWN_EXPIRE_MILLIS;
            if (needThrottlingIds) {
                Query activeQuery = Query.query(Criteria.where("throttlingActive").is(true)
                        .and("lastReceivedAtUtc").gte(activeCutoff));
                activeQuery.fields().include("taskId");
                List<TaskThrottleLiveStatusEntity> activeDocs = mongo.find(activeQuery, TaskThrottleLiveStatusEntity.class);
                if (activeDocs != null) {
                    for (TaskThrottleLiveStatusEntity entity : activeDocs) {
                        String tid = entity != null ? entity.getTaskId() : null;
                        if (tid != null) {
                            throttlingIds.add(tid);
                        }
                    }
                }
            }
            if (needUnknownIds) {
                Query unknownQuery = Query.query(Criteria.where("lastReceivedAtUtc").gt(0L).lt(activeCutoff));
                unknownQuery.fields().include("taskId");
                List<TaskThrottleLiveStatusEntity> unknownDocs = mongo.find(unknownQuery, TaskThrottleLiveStatusEntity.class);
                if (unknownDocs != null) {
                    for (TaskThrottleLiveStatusEntity entity : unknownDocs) {
                        String tid = entity != null ? entity.getTaskId() : null;
                        if (tid != null) {
                            unknownIds.add(tid);
                        }
                    }
                }
                if (!unknownIds.isEmpty()) {
                    unknownIds.retainAll(loadConfiguredPhases(unknownIds).keySet());
                }
            }
        } else {
            for (LiveTaskTracker tracker : liveTrackers.values()) {
                if (tracker == null) {
                    continue;
                }
                TaskThrottleLiveStatusView view = tracker.toView(nowUtc);
                if (view.isStatusUnknown()) {
                    unknownIds.add(tracker.taskId);
                } else if (view.isThrottlingActive()) {
                    throttlingIds.add(tracker.taskId);
                }
            }
        }
        if ("throttling".equals(mode)) {
            return throttlingIds;
        }
        if ("unknown".equals(mode)) {
            return unknownIds;
        }
        if (mongo == null) {
            return Set.of();
        }
        Set<String> matched = new java.util.LinkedHashSet<>();
        List<TaskThrottlePolicyEntity> policies = mongo.findAll(TaskThrottlePolicyEntity.class);
        if (policies != null) {
            for (TaskThrottlePolicyEntity p : policies) {
                if (p == null || p.getTaskId() == null) {
                    continue;
                }
                if ("waiting_agent".equals(mode)) {
                    if (TaskThrottlePolicyEntity.STOP_GATE_WAITING_COMPATIBLE_AGENT.equals(p.getStopGateStatus())
                            || TaskThrottlePolicyEntity.APPLY_WAITING_COMPATIBLE_AGENT.equals(p.getApplyStatus())) {
                        matched.add(p.getTaskId());
                    }
                } else if (TaskThrottleExecutionGuardService.hasEnabledPhase(p)) {
                    if ("configured_idle".equals(mode)) {
                        if (!throttlingIds.contains(p.getTaskId()) && !unknownIds.contains(p.getTaskId())) {
                            matched.add(p.getTaskId());
                        }
                    } else if ("enabled".equals(mode) || "disabled".equals(mode)) {
                        matched.add(p.getTaskId());
                    }
                }
            }
        }
        if ("disabled".equals(mode)) {
            matched.addAll(throttlingIds);
            matched.addAll(unknownIds);
        }
        return matched;
    }

    public static String normalizeThrottleStatusFilter(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String s = raw.trim().toLowerCase(java.util.Locale.ROOT);
        return switch (s) {
            case "throttling", "rate_wait" -> "throttling";
            case "configured_idle", "idle" -> "configured_idle";
            case "unknown", "status_unknown" -> "unknown";
            case "waiting_agent", "waiting_compatible_agent" -> "waiting_agent";
            case "enabled", "configured" -> "enabled";
            case "disabled", "unconfigured" -> "disabled";
            default -> null;
        };
    }

    @SuppressWarnings("unchecked")
    private static boolean mergeIdOperatorIntoWhere(Where where, String operator, List<ObjectId> objectIds) {
        boolean hasUnderId = where.containsKey("_id");
        boolean hasId = where.containsKey("id");
        if (!hasUnderId && !hasId) {
            Map<String, Object> idCond = new LinkedHashMap<>();
            idCond.put(operator, objectIds);
            where.put("_id", idCond);
            return true;
        }
        if (!(hasUnderId && hasId)) {
            String existingKey = hasUnderId ? "_id" : "id";
            Object existingVal = where.get(existingKey);
            Boolean merged = tryMergeIdCondition(where, existingKey, existingVal, operator, objectIds);
            if (merged != null) {
                return merged;
            }
        }
        Map<String, Object> idCond = new LinkedHashMap<>();
        idCond.put(operator, objectIds);
        String andKey = where.containsKey("and") ? "and" : "$and";
        List<Map<String, Object>> andList;
        Object existingAnd = where.get(andKey);
        if (existingAnd instanceof List<?> list) {
            andList = (List<Map<String, Object>>) list;
        } else {
            andList = new ArrayList<>();
            where.put(andKey, andList);
        }
        Map<String, Object> clause = new LinkedHashMap<>();
        clause.put("_id", idCond);
        andList.add(clause);
        return true;
    }

    private static Boolean tryMergeIdCondition(
            Where where, String existingKey, Object existingVal, String operator, List<ObjectId> targetIds) {
        Set<ObjectId> targetSet = new java.util.LinkedHashSet<>(targetIds);
        ObjectId singleExisting = extractObjectId(existingVal);
        if (singleExisting != null) {
            boolean matches = "$in".equals(operator)
                    ? targetSet.contains(singleExisting)
                    : !targetSet.contains(singleExisting);
            return matches ? Boolean.TRUE : Boolean.FALSE;
        }
        if (!(existingVal instanceof Map<?, ?> map) || map.size() != 1) {
            return null;
        }
        Map.Entry<?, ?> entry = map.entrySet().iterator().next();
        String op = entry.getKey() == null ? "" : String.valueOf(entry.getKey());
        if ("$in".equals(op) || "in".equals(op) || "$inq".equals(op) || "inq".equals(op)) {
            List<ObjectId> existingList = extractObjectIdList(entry.getValue());
            if (existingList == null) {
                return null;
            }
            List<ObjectId> combined = new ArrayList<>();
            for (ObjectId id : existingList) {
                boolean keep = "$in".equals(operator) ? targetSet.contains(id) : !targetSet.contains(id);
                if (keep && !combined.contains(id)) {
                    combined.add(id);
                }
            }
            if (combined.isEmpty()) {
                return Boolean.FALSE;
            }
            where.remove(existingKey);
            Map<String, Object> idCond = new LinkedHashMap<>();
            idCond.put("$in", combined);
            where.put("_id", idCond);
            return Boolean.TRUE;
        }
        if ("$nin".equals(op)) {
            List<ObjectId> excludedList = extractObjectIdList(entry.getValue());
            if (excludedList == null) {
                return null;
            }
            Set<ObjectId> excludedSet = new java.util.LinkedHashSet<>(excludedList);
            if ("$nin".equals(operator)) {
                excludedSet.addAll(targetSet);
                where.remove(existingKey);
                Map<String, Object> idCond = new LinkedHashMap<>();
                idCond.put("$nin", new ArrayList<>(excludedSet));
                where.put("_id", idCond);
                return Boolean.TRUE;
            }
            List<ObjectId> allowed = new ArrayList<>();
            for (ObjectId id : targetSet) {
                if (!excludedSet.contains(id)) {
                    allowed.add(id);
                }
            }
            if (allowed.isEmpty()) {
                return Boolean.FALSE;
            }
            where.remove(existingKey);
            Map<String, Object> idCond = new LinkedHashMap<>();
            idCond.put("$in", allowed);
            where.put("_id", idCond);
            return Boolean.TRUE;
        }
        return null;
    }

    private static ObjectId extractObjectId(Object val) {
        if (val instanceof ObjectId oid) {
            return oid;
        }
        if (val instanceof String s && ObjectId.isValid(s)) {
            return new ObjectId(s);
        }
        if (val instanceof Map<?, ?> map && map.size() == 1 && map.containsKey("$oid")) {
            Object raw = map.get("$oid");
            if (raw != null && ObjectId.isValid(String.valueOf(raw))) {
                return new ObjectId(String.valueOf(raw));
            }
        }
        return null;
    }

    private static List<ObjectId> extractObjectIdList(Object rawList) {
        if (!(rawList instanceof Iterable<?> iterable)) {
            return null;
        }
        List<ObjectId> result = new ArrayList<>();
        for (Object item : iterable) {
            ObjectId oid = extractObjectId(item);
            if (oid == null) {
                return null;
            }
            if (!result.contains(oid)) {
                result.add(oid);
            }
        }
        return result;
    }

    private Map<String, TaskThrottlePolicyEntity> loadPoliciesByTaskId(Set<String> taskIds) {
        Map<String, TaskThrottlePolicyEntity> map = new HashMap<>();
        if (mongo == null || taskIds.isEmpty()) {
            return map;
        }
        List<TaskThrottlePolicyEntity> policies = mongo.find(
                Query.query(Criteria.where("taskId").in(taskIds)), TaskThrottlePolicyEntity.class);
        if (policies != null) {
            for (TaskThrottlePolicyEntity p : policies) {
                map.put(p.getTaskId(), p);
            }
        }
        return map;
    }

    private Map<ThrottlePhase, ThrottlePhaseLimit> resolvePhasesForVersion(TaskThrottlePolicyEntity policy, long version) {
        if (policy.getDesiredVersion() == version) {
            return policy.getPhases();
        }
        if (mongo != null) {
            String changeDedup = "CHANGE:" + policy.getId() + ":" + version;
            TaskThrottleChangeLogEntity change = mongo.findOne(
                    Query.query(Criteria.where("dedupKey").is(changeDedup)),
                    TaskThrottleChangeLogEntity.class);
            if (change != null && change.getAfterPhases() != null) {
                return change.getAfterPhases();
            }
        }
        return policy.getPhases();
    }

    static long mergeIntervalUnionMillis(List<long[]> intervals) {
        if (intervals == null || intervals.isEmpty()) {
            return 0L;
        }
        intervals.sort(Comparator.comparingLong((long[] a) -> a[0]).thenComparingLong(a -> a[1]));
        long total = 0L;
        long curStart = intervals.get(0)[0];
        long curEnd = intervals.get(0)[1];
        for (int i = 1; i < intervals.size(); i++) {
            long[] next = intervals.get(i);
            if (next[0] <= curEnd) {
                curEnd = Math.max(curEnd, next[1]);
            } else {
                total += (curEnd - curStart);
                curStart = next[0];
                curEnd = next[1];
            }
        }
        total += (curEnd - curStart);
        return Math.max(0L, total);
    }

    private static String extractTaskIdFromKey(String taskKey) {
        int idx = taskKey.lastIndexOf(':');
        return (idx >= 0 && idx + 1 < taskKey.length()) ? taskKey.substring(idx + 1) : taskKey;
    }

    private static final class LiveTaskTracker {
        private final String taskId;
        private long latestRunEpoch = 0L;
        private long lastReceivedAtUtc = 0L;
        private final Map<String, SlotWait> slots = new HashMap<>();

        LiveTaskTracker(String taskId) {
            this.taskId = taskId;
        }

        synchronized void updateFromSample(TaskThrottleTelemetrySample sample, long authorizedEpoch, long nowUtc) {
            if (authorizedEpoch > 0L) {
                if (sample.getRunEpoch() != authorizedEpoch || authorizedEpoch < latestRunEpoch) {
                    return;
                }
                if (authorizedEpoch > latestRunEpoch) {
                    latestRunEpoch = authorizedEpoch;
                    slots.clear();
                }
            } else if (sample.getRunEpoch() > latestRunEpoch) {
                latestRunEpoch = sample.getRunEpoch();
                slots.clear();
            } else if (sample.getRunEpoch() < latestRunEpoch) {
                return;
            }
            String slotKey = sample.getPhase() + ":" + sample.getDirection();
            SlotWait prev = slots.get(slotKey);
            if (prev != null && sample.getSampleSeq() <= prev.sampleSeq) {
                return;
            }
            Set<ThrottleDimension> dims = (sample.getWaitingDimensions() == null || sample.getWaitingDimensions().isEmpty())
                    ? EnumSet.noneOf(ThrottleDimension.class)
                    : EnumSet.copyOf(sample.getWaitingDimensions());
            slots.put(slotKey, new SlotWait(
                    sample.getPhase(),
                    sample.getDirection(),
                    sample.getSampleSeq(),
                    sample.getWaitReason() == null ? WaitReason.NONE : sample.getWaitReason(),
                    dims,
                    sample.getAppliedVersion(),
                    sample.getBufferWatermark(),
                    sample.getLogPositionStatus() == null ? LogPositionStatus.UNKNOWN : sample.getLogPositionStatus(),
                    nowUtc
            ));
            lastReceivedAtUtc = Math.max(lastReceivedAtUtc, nowUtc);
        }

        synchronized boolean isIdleForEviction(long nowUtc) {
            return lastReceivedAtUtc <= 0L || (nowUtc - lastReceivedAtUtc > LIVE_TRACKER_EVICT_IDLE_MILLIS);
        }

        synchronized TaskThrottleLiveStatusView toView(long nowUtc) {
            boolean unknown = lastReceivedAtUtc > 0L && (nowUtc - lastReceivedAtUtc > LIVE_UNKNOWN_EXPIRE_MILLIS);
            List<TaskThrottleLiveStatusView.ActiveWaitDetail> activeWaits = new ArrayList<>();
            Map<ThrottlePhase, Set<ThrottleDimension>> byPhase = new EnumMap<>(ThrottlePhase.class);
            boolean anyRateWait = false;

            if (!unknown) {
                for (SlotWait sw : slots.values()) {
                    if (sw.waitReason != null && sw.waitReason != WaitReason.NONE) {
                        Set<ThrottleDimension> dims = sw.waitingDimensions.isEmpty()
                                ? Set.of()
                                : EnumSet.copyOf(sw.waitingDimensions);
                        activeWaits.add(TaskThrottleLiveStatusView.ActiveWaitDetail.builder()
                                .phase(sw.phase)
                                .direction(sw.direction)
                                .waitReason(sw.waitReason)
                                .waitingDimensions(dims)
                                .appliedVersion(sw.appliedVersion)
                                .bufferWatermark(sw.bufferWatermark)
                                .logPositionStatus(sw.logPositionStatus)
                                .build());
                        if (sw.waitReason == WaitReason.RATE_WAIT && !sw.waitingDimensions.isEmpty()) {
                            anyRateWait = true;
                            byPhase.computeIfAbsent(sw.phase, p -> EnumSet.noneOf(ThrottleDimension.class))
                                    .addAll(sw.waitingDimensions);
                        }
                    }
                }
            }

            return TaskThrottleLiveStatusView.builder()
                    .taskId(taskId)
                    .throttlingActive(anyRateWait)
                    .statusUnknown(unknown)
                    .policyConfigured(false)
                    .configuredPhases(Set.of())
                    .runEpoch(latestRunEpoch)
                    .lastReportedAtUtc(lastReceivedAtUtc > 0L ? lastReceivedAtUtc : null)
                    .activeWaits(activeWaits)
                    .activeDimensionsByPhase(byPhase)
                    .build();
        }
    }

    private record SlotWait(
            ThrottlePhase phase,
            ThrottleDirection direction,
            long sampleSeq,
            WaitReason waitReason,
            Set<ThrottleDimension> waitingDimensions,
            long appliedVersion,
            double bufferWatermark,
            LogPositionStatus logPositionStatus,
            long receivedAtUtc) {
    }
}
