package io.tapdata.flow.engine.V2.throttle;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.tm.commons.throttle.LogPositionStatus;
import com.tapdata.tm.commons.throttle.SampleQuality;
import com.tapdata.tm.commons.throttle.TaskThrottleApplyReceipt;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.WaitReason;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.observable.metric.throttle.BatchMeteringResult;
import io.tapdata.observable.metric.throttle.CdcTableDmlSampleCache;
import io.tapdata.observable.metric.throttle.ContinuousBatchMeter;
import io.tapdata.observable.metric.throttle.EventCostMeter;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.observable.metric.throttle.ThrottleMetricsWindowAggregator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Per-task execution-epoch throttling and metering runtime unifying:
 * - continuous FULL/CDC metering on input and output directions,
 * - dual-dimension token bucket rate limiting,
 * - two-level in-flight capacity leases & 80%/60% write backpressure,
 * - CDC log retention monitoring & stale-epoch fencing / checkpoint isolation.
 */
public class TaskThrottleRuntime {

    private static final Logger logger = LoggerFactory.getLogger(TaskThrottleRuntime.class);

    public static final String INFO_KEY_LEASE_ID = "_throttleLeaseId";
    public static final String INFO_KEY_SOURCE_NODE_ID = "_throttleSourceNodeId";
    public static final String INFO_KEY_BATCH_SEQ = "_throttleBatchSeq";

    private static final long MIN_FALLBACK_RECORD_MEM_BYTES = 256L;
    /** Conservative per-record byte cost used when byte metering fails after bounded retries under BYTES throttling. */
    static final long FALLBACK_UNKNOWN_RECORD_BYTES = 1024L;
    private static final long DEFAULT_TASK_BUDGET_BYTES = 64L * 1024L * 1024L;
    private static final long DEFAULT_TASK_BUDGET_RECORDS = 200_000L;
    private static final long DEFAULT_TASK_BUDGET_BATCHES = 8_192L;
    private static final long DEFAULT_DRAIN_RESERVE_BYTES = 2L * 1024L * 1024L;
    private static final int MAX_SAMPLE_UNKNOWN_RETRIES = 8;
    private static final long SAMPLE_UNKNOWN_RETRY_SLEEP_MS = 50L;

    private final TaskRunKey runKey;
    private final MonotonicClock clock;
    private final EventCostMeter costMeter;
    private final CdcTableDmlSampleCache inputSampleCache;
    private final CdcTableDmlSampleCache outputSampleCache;
    private final ContinuousBatchMeter inputMeter;
    private final ContinuousBatchMeter outputMeter;
    private final ThrottleMetricsWindowAggregator aggregator;
    private final TaskThrottleController controller;
    private final InFlightBudget inFlightBudget;
    private final WriteBackpressureSignal backpressureSignal;
    private final LogRetentionMonitor logRetentionMonitor;

    private final AtomicLong batchSeqGenerator = new AtomicLong(1L);
    private final ConcurrentHashMap<String, Set<String>> sourceToTargets = new ConcurrentHashMap<>();
    private final Set<String> registeredTargets = ConcurrentHashMap.newKeySet();
    private final Set<String> completedFullSources = ConcurrentHashMap.newKeySet();
    private final Set<String> completedFullTargets = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> maxCompletedSeqBySourceAndTarget = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> activeTargetWriters = new ConcurrentHashMap<>();

    private final long createdMonoNanos;
    private volatile boolean protectedRun;
    private volatile boolean fenced;
    private volatile String fenceReason;
    private volatile boolean closed;
    private volatile String agentId;
    private final AtomicReference<TaskThrottleRuntime> migratedTarget = new AtomicReference<>();
    private final AtomicReference<TaskThrottlePolicyDto> latestPolicyDto = new AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicBoolean pendingCriticalTelemetryFlush = new java.util.concurrent.atomic.AtomicBoolean(false);

    public TaskThrottleRuntime(
            TaskRunKey runKey,
            AgentMemoryBudgetPool agentPool,
            MonotonicClock clock,
            boolean protectedRun) {
        this(runKey, agentPool, clock, protectedRun, 0L);
    }

    public TaskThrottleRuntime(
            TaskRunKey runKey,
            AgentMemoryBudgetPool agentPool,
            MonotonicClock clock,
            boolean protectedRun,
            long initialSampleSeq) {
        this(
                runKey,
                agentPool,
                clock,
                protectedRun,
                DEFAULT_TASK_BUDGET_BYTES,
                DEFAULT_TASK_BUDGET_RECORDS,
                DEFAULT_TASK_BUDGET_BATCHES,
                DEFAULT_DRAIN_RESERVE_BYTES,
                InFlightBudget.DEFAULT_STALE_LEASE_GRACE_NANOS,
                initialSampleSeq
        );
    }

    public TaskThrottleRuntime(
            TaskRunKey runKey,
            AgentMemoryBudgetPool agentPool,
            MonotonicClock clock,
            boolean protectedRun,
            long taskMaxBytes,
            long taskMaxRecords,
            long taskMaxBatches,
            long taskDrainReserveBytes) {
        this(
                runKey,
                agentPool,
                clock,
                protectedRun,
                taskMaxBytes,
                taskMaxRecords,
                taskMaxBatches,
                taskDrainReserveBytes,
                InFlightBudget.DEFAULT_STALE_LEASE_GRACE_NANOS,
                0L
        );
    }

    public TaskThrottleRuntime(
            TaskRunKey runKey,
            AgentMemoryBudgetPool agentPool,
            MonotonicClock clock,
            boolean protectedRun,
            long taskMaxBytes,
            long taskMaxRecords,
            long taskMaxBatches,
            long taskDrainReserveBytes,
            long staleLeaseGraceNanos) {
        this(
                runKey,
                agentPool,
                clock,
                protectedRun,
                taskMaxBytes,
                taskMaxRecords,
                taskMaxBatches,
                taskDrainReserveBytes,
                staleLeaseGraceNanos,
                0L
        );
    }

    public TaskThrottleRuntime(
            TaskRunKey runKey,
            AgentMemoryBudgetPool agentPool,
            MonotonicClock clock,
            boolean protectedRun,
            long taskMaxBytes,
            long taskMaxRecords,
            long taskMaxBatches,
            long taskDrainReserveBytes,
            long staleLeaseGraceNanos,
            long initialSampleSeq) {
        if (runKey == null || agentPool == null) {
            throw new IllegalArgumentException("runKey and agentPool must not be null");
        }
        this.runKey = runKey;
        this.clock = clock == null ? MonotonicClock.SYSTEM : clock;
        this.createdMonoNanos = this.clock.nanoTime();
        this.protectedRun = protectedRun;

        this.costMeter = new EventCostMeter();
        this.inputSampleCache = new CdcTableDmlSampleCache(
                runKey.getTaskId(),
                runKey.getRunEpoch(),
                ThrottleDirection.INPUT,
                this.clock,
                costMeter,
                CdcTableDmlSampleCache.CacheConfig.defaults());
        this.outputSampleCache = new CdcTableDmlSampleCache(
                runKey.getTaskId(),
                runKey.getRunEpoch(),
                ThrottleDirection.OUTPUT,
                this.clock,
                costMeter,
                CdcTableDmlSampleCache.CacheConfig.defaults());
        this.inputMeter = new ContinuousBatchMeter(runKey.getTaskId(), runKey.getRunEpoch(), ThrottleDirection.INPUT, costMeter, inputSampleCache);
        this.outputMeter = new ContinuousBatchMeter(runKey.getTaskId(), runKey.getRunEpoch(), ThrottleDirection.OUTPUT, costMeter, outputSampleCache);
        this.aggregator = new ThrottleMetricsWindowAggregator(
                runKey.getRunEpoch(), ThrottleConstants.METER_VERSION, this.clock, initialSampleSeq);
        this.controller = new TaskThrottleController(runKey, this.clock);
        this.inFlightBudget = new InFlightBudget(
                runKey,
                agentPool,
                taskMaxBytes,
                taskMaxRecords,
                taskMaxBatches,
                taskDrainReserveBytes,
                InFlightBudget.DEFAULT_HIGH_WATERMARK,
                InFlightBudget.DEFAULT_LOW_WATERMARK,
                this.clock,
                staleLeaseGraceNanos
        );
        this.backpressureSignal = new WriteBackpressureSignal(this.inFlightBudget, this.clock);
        this.logRetentionMonitor = new LogRetentionMonitor();
    }

    public static final class ThrottleRunFencedException extends RuntimeException {
        public ThrottleRunFencedException(String message) {
            super(message);
        }
    }

    public static final class SliceDispatchCancelledException extends RuntimeException {
        public SliceDispatchCancelledException(String message) {
            super(message);
        }
    }

    public ThrottleRunFencedException buildFencedException(String stageDesc) {
        String prefix = (stageDesc == null || stageDesc.isBlank()) ? "Throttle runtime" : stageDesc;
        String reasonSuffix = (fenceReason != null && !fenceReason.isBlank()) ? " (" + fenceReason + ")" : "";
        return new ThrottleRunFencedException(
                prefix + " aborted because throttle runEpoch is fenced: " + runKey + reasonSuffix);
    }

    public void clearTargetWaiting(String targetNodeId, ThrottlePhase phase) {
        backpressureSignal.clearTargetWaiting(targetNodeId);
        if (!backpressureSignal.getWaitingTargetIds().isEmpty()) {
            return;
        }
        ThrottlePhase resolved = phase == null ? ThrottlePhase.FULL : phase;
        aggregator.updateWaitState(
                resolved,
                ThrottleDirection.OUTPUT,
                WaitReason.NONE,
                EnumSet.noneOf(ThrottleDimension.class),
                inFlightBudget.currentWatermarkRatio(),
                logRetentionMonitor.worstStatus()
        );
    }

    public TaskRunKey getRunKey() {
        return runKey;
    }

    public boolean isProtectedRun() {
        return protectedRun;
    }

    public void setProtectedRun(boolean protectedRun) {
        this.protectedRun = protectedRun;
    }

    public boolean isFenced() {
        return fenced;
    }

    public String getFenceReason() {
        return fenceReason;
    }

    public boolean isClosed() {
        return closed;
    }

    public String getAgentId() {
        return agentId;
    }

    public void setAgentId(String agentId) {
        this.agentId = agentId;
    }

    public long currentBatchSeq() {
        return batchSeqGenerator.get();
    }

    public void advanceBatchSeqAtLeast(long minSeq) {
        if (minSeq > 1L) {
            batchSeqGenerator.accumulateAndGet(minSeq, Math::max);
        }
    }

    public TaskThrottleController getController() {
        return controller;
    }

    public InFlightBudget getInFlightBudget() {
        return inFlightBudget;
    }

    public WriteBackpressureSignal getBackpressureSignal() {
        return backpressureSignal;
    }

    public LogRetentionMonitor getLogRetentionMonitor() {
        return logRetentionMonitor;
    }

    /**
     * Records a confirmed CDC log position expiration into both {@link LogRetentionMonitor}
     * (locking automatic retry) and the telemetry aggregator immediately so EXPIRED is never lost
     * if the task fails and closes before the next data batch.
     */
    public LogRetentionMonitor.PartitionAssessment recordLogPositionExpired(
            String partitionId,
            String earliestDurablePos,
            String reason) {
        LogRetentionMonitor.PartitionAssessment assessment =
                logRetentionMonitor.handleReadFailure(partitionId, earliestDurablePos, true, reason);
        aggregator.activateSlot(ThrottlePhase.CDC, ThrottleDirection.INPUT, controller.getAppliedVersion());
        aggregator.updateWaitState(
                ThrottlePhase.CDC,
                ThrottleDirection.INPUT,
                WaitReason.NONE,
                EnumSet.noneOf(ThrottleDimension.class),
                inFlightBudget.currentWatermarkRatio(),
                LogPositionStatus.EXPIRED
        );
        pendingCriticalTelemetryFlush.set(true);
        return assessment;
    }

    public boolean hasPendingCriticalTelemetry() {
        return pendingCriticalTelemetryFlush.get();
    }

    public TaskThrottlePolicyDto getLatestPolicyDto() {
        return latestPolicyDto.get();
    }

    public ThrottleMetricsWindowAggregator getAggregator() {
        return aggregator;
    }

    public ContinuousBatchMeter getInputMeter() {
        return inputMeter;
    }

    public ContinuousBatchMeter getOutputMeter() {
        return outputMeter;
    }

    /**
     * Marks this runtime as fenced (e.g., TM reassigned runEpoch elsewhere). Stops all new admissions
     * and blocks further checkpoint writes from this stale runtime.
     */
    public void markFenced(String reason) {
        this.fenced = true;
        this.fenceReason = reason == null ? "Stale runEpoch fenced by TM" : reason;
        controller.shutdown();
        inFlightBudget.cancelWaiting();
        backpressureSignal.signalDrainProgress();
        logger.warn("TaskThrottleRuntime fenced: runKey={}, reason={}", runKey, this.fenceReason);
    }

    public boolean beforeCheckpointPersist() {
        if (fenced) {
            logger.warn("Blocked stale checkpoint persistence for fenced runtime {}", runKey);
            return false;
        }
        return true;
    }

    /**
     * Appends {@code runEpoch} and {@code agentId} query params only for protected runs,
     * preserving unmodified collection URIs for non-protected legacy tests and flows.
     */
    public String buildSyncProgressResource(String baseCollection, String currentAgentId) {
        if (!protectedRun || runKey.getRunEpoch() <= 0L || baseCollection == null) {
            return baseCollection;
        }
        String sep = baseCollection.contains("?") ? "&" : "?";
        StringBuilder sb = new StringBuilder(baseCollection)
                .append(sep)
                .append("runEpoch=")
                .append(runKey.getRunEpoch());
        String resolvedAgent = currentAgentId != null && !currentAgentId.isBlank() ? currentAgentId : agentId;
        if (resolvedAgent != null && !resolvedAgent.isBlank()) {
            sb.append("&agentId=").append(URLEncoder.encode(resolvedAgent, StandardCharsets.UTF_8));
        }
        return sb.toString();
    }

    public TaskThrottleApplyReceipt applyPolicy(TaskThrottlePolicyDto dto, String currentAgentId, List<Long> skippedVersions) {
        if (currentAgentId != null && !currentAgentId.isBlank()) {
            this.agentId = currentAgentId;
        }
        boolean wasFullEnabled = controller.isPhaseEnabled(ThrottlePhase.FULL);
        boolean wasCdcEnabled = controller.isPhaseEnabled(ThrottlePhase.CDC);
        TaskThrottleApplyReceipt receipt = controller.applyPolicy(dto, this.agentId, skippedVersions);
        if (dto != null) {
            latestPolicyDto.set(dto);
        }
        boolean nowFullEnabled = controller.isPhaseEnabled(ThrottlePhase.FULL);
        boolean nowCdcEnabled = controller.isPhaseEnabled(ThrottlePhase.CDC);
        if (runKey.getRunEpoch() > 0L
                && dto != null && dto.getPhases() != null
                && dto.getPhases().values().stream().anyMatch(p -> p != null && p.isEnabled())) {
            this.protectedRun = true;
        }
        if ((wasFullEnabled && !nowFullEnabled) || (wasCdcEnabled && !nowCdcEnabled)) {
            if (!nowFullEnabled && !nowCdcEnabled) {
                backpressureSignal.clearAllTargetWaiting();
            }
            inFlightBudget.cancelWaiting();
            backpressureSignal.signalDrainProgress();
        }
        // Intentionally do NOT call aggregator.deactivatePhase(...) when disabling a phase mid-run:
        // active running stages must keep reporting valid zero-rate windows to satisfy PRD AC-16/AC-32
        // ("distinguish valid 0 rate from missing telemetry" for >=90% ranking coverage).
        // Completed FULL stages are deactivated explicitly via snapshot completion signals instead.
        return receipt;
    }

    public long getCreatedMonoNanos() {
        return createdMonoNanos;
    }

    /**
     * Registers source -> reachable target node dependencies so fan-out leases and
     * write backpressure track each branch independently.
     */
    public void registerTopology(Map<String, Set<String>> sourceToTargetsMap) {
        if (sourceToTargetsMap == null || sourceToTargetsMap.isEmpty()) {
            return;
        }
        for (Map.Entry<String, Set<String>> entry : sourceToTargetsMap.entrySet()) {
            String sourceNodeId = entry.getKey();
            Set<String> targets = entry.getValue();
            if (sourceNodeId == null || sourceNodeId.isBlank() || targets == null || targets.isEmpty()) {
                continue;
            }
            Set<String> copy = Collections.unmodifiableSet(new HashSet<>(targets));
            this.sourceToTargets.put(sourceNodeId, copy);
            for (String targetNodeId : copy) {
                if (targetNodeId != null && !targetNodeId.isBlank()) {
                    registeredTargets.add(targetNodeId);
                    backpressureSignal.registerDependency(sourceNodeId, targetNodeId);
                }
            }
        }
    }

    /**
     * Invoked when a source node finishes its initial snapshot read (emits {@code TapdataCompleteSnapshotEvent}).
     * Once all registered source nodes have finished initial sync, deactivates the {@code FULL INPUT} telemetry slot
     * so long-running CDC tasks stop emitting redundant zero-value FULL INPUT samples every 5 seconds.
     */
    public void onSourceInitialSyncCompleted(String sourceNodeId) {
        TaskThrottleRuntime handoff = this.migratedTarget.get();
        if (handoff != null) {
            handoff.onSourceInitialSyncCompleted(sourceNodeId);
            return;
        }
        String key = (sourceNodeId == null || sourceNodeId.isBlank()) ? "__default_src__" : sourceNodeId;
        completedFullSources.add(key);
        Set<String> knownSources = sourceToTargets.keySet();
        if (knownSources.isEmpty() || completedFullSources.containsAll(knownSources)) {
            aggregator.deactivateSlot(ThrottlePhase.FULL, ThrottleDirection.INPUT);
        }
    }

    /**
     * Invoked when a target node finishes writing all upstream initial snapshots (processes final {@code TapdataCompleteSnapshotEvent}).
     * Once all registered target nodes have finished initial sync, deactivates the {@code FULL OUTPUT} telemetry slot
     * so long-running CDC tasks stop emitting redundant zero-value FULL OUTPUT samples every 5 seconds.
     */
    public void onTargetInitialSyncCompleted(String targetNodeId) {
        TaskThrottleRuntime handoff = this.migratedTarget.get();
        if (handoff != null) {
            handoff.onTargetInitialSyncCompleted(targetNodeId);
            return;
        }
        String key = (targetNodeId == null || targetNodeId.isBlank()) ? "__default_tgt__" : targetNodeId;
        completedFullTargets.add(key);
        if (registeredTargets.isEmpty() || completedFullTargets.containsAll(registeredTargets)) {
            aggregator.deactivateSlot(ThrottlePhase.FULL, ThrottleDirection.OUTPUT);
        }
    }

    void copyCompletedFullStageStateTo(TaskThrottleRuntime target) {
        if (target == null) {
            return;
        }
        for (String src : completedFullSources) {
            target.onSourceInitialSyncCompleted(src);
        }
        for (String tgt : completedFullTargets) {
            target.onTargetInitialSyncCompleted(tgt);
        }
    }

    public Map<String, Set<String>> getSourceToTargetsSnapshot() {
        if (sourceToTargets.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, Set<String>> copy = new HashMap<>(sourceToTargets.size());
        for (Map.Entry<String, Set<String>> e : sourceToTargets.entrySet()) {
            copy.put(e.getKey(), Set.copyOf(e.getValue()));
        }
        return Collections.unmodifiableMap(copy);
    }

    /**
     * Releases any budget leases held by an unactivated epoch-0 placeholder runtime when seamlessly
     * migrated to an authorized runEpoch (> 0), handing off any in-flight callers to {@code target}
     * without setting fenced/closed flags. Cancelling this placeholder's own runKey-scoped waiter
     * prevents a retired epoch-0 entry from blocking {@link AgentMemoryBudgetPool}'s FIFO head
     * while leaving {@code target}'s waiter untouched.
     */
    public void retirePlaceholderTo(TaskThrottleRuntime target) {
        this.migratedTarget.set(target);
        inFlightBudget.invalidateAndReclaimAll();
        backpressureSignal.signalDrainProgress();
    }

    public void retirePlaceholderQuietly() {
        retirePlaceholderTo(null);
    }

    public void updateCdcSampleInterval(int intervalSeconds, long configVersion) {
        inputSampleCache.updateRefreshInterval(intervalSeconds, configVersion);
        outputSampleCache.updateRefreshInterval(intervalSeconds, configVersion);
    }

    /**
     * Source admission entrypoint called OUTSIDE sourceRunnerLock / critical connector locks.
     * Always meters batches continuously; applies backpressure, capacity lease reservation,
     * and (when phase throttling is enabled) token bucket slicing/gating before dispatching each slice.
     */
    public <T extends TapEvent> AdmitOutcome admitSourceBatch(
            String sourceNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<T> events,
            Function<TapEvent, String> tableNormalizer,
            BooleanSupplier cancelled,
            Consumer<AdmittedSourceSlice<T>> sliceDispatcher) {
        if (events == null || events.isEmpty()) {
            return AdmitOutcome.ADMITTED;
        }
        TaskThrottleRuntime handoff = this.migratedTarget.get();
        if (handoff != null) {
            return handoff.admitSourceBatch(sourceNodeId, endpointId, phase, events, tableNormalizer, cancelled, sliceDispatcher);
        }
        if (fenced || closed) {
            return AdmitOutcome.FENCED_OR_STOPPED;
        }
        if (cancelled != null && cancelled.getAsBoolean()) {
            return AdmitOutcome.CANCELLED;
        }

        ThrottlePhase resolvedPhase = phase == null ? ThrottlePhase.FULL : phase;
        if (resolvedPhase == ThrottlePhase.FULL) {
            String srcKey = (sourceNodeId == null || sourceNodeId.isBlank()) ? "__default_src__" : sourceNodeId;
            completedFullSources.remove(srcKey);
        }
        boolean phaseEnabled = controller.isPhaseEnabled(resolvedPhase);
        aggregator.activateSlot(resolvedPhase, ThrottleDirection.INPUT, controller.getAppliedVersion());

        if (!phaseEnabled) {
            return bypassDisabledSourceBatch(sourceNodeId, endpointId, resolvedPhase, events, tableNormalizer, cancelled, sliceDispatcher);
        }

        long maxLeaseBytes = inFlightBudget.maxSingleLeaseBytes();
        long budgetMaxBytes = Math.max(1L, maxLeaseBytes / 2L);
        long budgetMaxRecords = Math.min(inFlightBudget.maxSingleLeaseRecords(),
                Math.max(1L, maxLeaseBytes / MIN_FALLBACK_RECORD_MEM_BYTES));

        // Throttling enabled: slice large splittable batches so each piece stays within QPS/BYTES burst limits and hard capacity bounds.
        long initMaxEvents = Math.min(controller.maxSplittableEvents(resolvedPhase), budgetMaxRecords);
        long initMaxBytes = Math.min(controller.maxSplittableBytes(resolvedPhase), budgetMaxBytes);

        BatchMeteringResult probe = meterBatch(inputMeter, resolvedPhase, endpointId, events, tableNormalizer, true, true);
        int currentSliceCap = computeSliceRecordCount(events.size(), probe, initMaxEvents, initMaxBytes);

        int offset = 0;
        while (offset < events.size()) {
            TaskThrottleRuntime migratedNow = this.migratedTarget.get();
            if (migratedNow != null) {
                return migratedNow.admitSourceBatch(
                        sourceNodeId, endpointId, resolvedPhase, new ArrayList<>(events.subList(offset, events.size())),
                        tableNormalizer, cancelled, sliceDispatcher);
            }
            if (fenced || closed) {
                return AdmitOutcome.FENCED_OR_STOPPED;
            }
            if (cancelled != null && cancelled.getAsBoolean()) {
                return AdmitOutcome.CANCELLED;
            }
            if (!controller.isPhaseEnabled(resolvedPhase)) {
                List<T> remaining = (offset == 0) ? events : new ArrayList<>(events.subList(offset, events.size()));
                return bypassDisabledSourceBatch(sourceNodeId, endpointId, resolvedPhase, remaining, tableNormalizer, cancelled, sliceDispatcher);
            }
            long chunkMaxEvents = Math.min(controller.maxSplittableEvents(resolvedPhase), budgetMaxRecords);
            long chunkMaxBytes = Math.min(controller.maxSplittableBytes(resolvedPhase), budgetMaxBytes);
            SubSlice<T> next = nextBoundedSlice(
                    events, offset, currentSliceCap, inputMeter, resolvedPhase, endpointId,
                    tableNormalizer, chunkMaxEvents, chunkMaxBytes, probe, true, true);
            boolean splittable = next.events().size() > 1;
            boolean finalSlice = next.nextOffset() >= events.size();
            SliceAttemptOutcome attempt = admitSingleSlice(
                    sourceNodeId, endpointId, resolvedPhase, next.events(), tableNormalizer, next.meter(), splittable, finalSlice, cancelled, sliceDispatcher);
            if (attempt == SliceAttemptOutcome.RESLICE_SMALLER) {
                // Strictly halve slice size down to 1 (where splittable=false admits via overdraft) to guarantee finite termination.
                currentSliceCap = Math.max(1, next.events().size() / 2);
                continue;
            }
            if (attempt != SliceAttemptOutcome.ADMITTED) {
                TaskThrottleRuntime migratedAfter = this.migratedTarget.get();
                if (migratedAfter != null) {
                    return migratedAfter.admitSourceBatch(
                            sourceNodeId, endpointId, resolvedPhase, new ArrayList<>(events.subList(offset, events.size())),
                            tableNormalizer, cancelled, sliceDispatcher);
                }
                return attempt == SliceAttemptOutcome.FENCED_OR_STOPPED
                        ? AdmitOutcome.FENCED_OR_STOPPED
                        : AdmitOutcome.CANCELLED;
            }
            offset = next.nextOffset();
            if (offset < events.size()) {
                currentSliceCap = computeSliceRecordCount(
                        events.size() - offset,
                        probe,
                        Math.min(controller.maxSplittableEvents(resolvedPhase), budgetMaxRecords),
                        Math.min(controller.maxSplittableBytes(resolvedPhase), budgetMaxBytes));
            }
        }
        return AdmitOutcome.ADMITTED;
    }

    private <T extends TapEvent> AdmitOutcome bypassDisabledSourceBatch(
            String sourceNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<T> events,
            Function<TapEvent, String> tableNormalizer,
            BooleanSupplier cancelled,
            Consumer<AdmittedSourceSlice<T>> sliceDispatcher) {
        if (fenced || closed) {
            return AdmitOutcome.FENCED_OR_STOPPED;
        }
        if (cancelled != null && cancelled.getAsBoolean()) {
            return AdmitOutcome.CANCELLED;
        }
        BatchMeteringResult probe = meterBatch(inputMeter, phase, endpointId, events, tableNormalizer, false, true);
        long seq = batchSeqGenerator.getAndIncrement();
        if (sliceDispatcher != null) {
            try {
                sliceDispatcher.accept(new AdmittedSourceSlice<>(events, null, sourceNodeId, seq, true));
            } catch (SliceDispatchCancelledException cancelledEx) {
                return (fenced || closed) ? AdmitOutcome.FENCED_OR_STOPPED : AdmitOutcome.CANCELLED;
            }
        }
        aggregator.updateWaitState(
                phase,
                ThrottleDirection.INPUT,
                WaitReason.NONE,
                EnumSet.noneOf(ThrottleDimension.class),
                inFlightBudget.currentWatermarkRatio(),
                logRetentionMonitor.worstStatus()
        );
        aggregator.recordAdmitted(probe, controller.getAppliedVersion());
        return AdmitOutcome.ADMITTED;
    }

    private enum SliceAttemptOutcome {
        ADMITTED,
        CANCELLED,
        FENCED_OR_STOPPED,
        RESLICE_SMALLER
    }

    private <T extends TapEvent> SliceAttemptOutcome admitSingleSlice(
            String sourceNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<T> sliceEvents,
            Function<TapEvent, String> tableNormalizer,
            BatchMeteringResult meterResult,
            boolean splittable,
            boolean finalSlice,
            BooleanSupplier cancelled,
            Consumer<AdmittedSourceSlice<T>> sliceDispatcher) {
        long seq = batchSeqGenerator.getAndIncrement();
        long memBytes = estimateConservativeMemoryBytes(meterResult, sliceEvents.size());
        long recordCount = sliceEvents.size();

        long effectiveMemBytes = memBytes;
        long effectiveRecordCount = recordCount;
        if (!inFlightBudget.canEverFit(memBytes, recordCount, 1L)) {
            effectiveMemBytes = Math.min(memBytes, inFlightBudget.maxSingleLeaseBytes());
            effectiveRecordCount = Math.min(recordCount, inFlightBudget.maxSingleLeaseRecords());
            logger.warn("Single slice exceeds hard in-flight capacity budget (task={}, bytes={}, records={}); clamping lease to ({}, {}) for bounded-wait admission",
                    runKey, memBytes, recordCount, effectiveMemBytes, effectiveRecordCount);
        }

        CapacityLease lease = acquireCapacityWithBackpressure(sourceNodeId, seq, phase, effectiveMemBytes, effectiveRecordCount, cancelled);
        if (lease == null) {
            if (fenced || closed) {
                return SliceAttemptOutcome.FENCED_OR_STOPPED;
            }
            if (migratedTarget.get() == null
                    && !controller.isPhaseEnabled(phase)
                    && !Thread.currentThread().isInterrupted()
                    && (cancelled == null || !cancelled.getAsBoolean())) {
                if (sliceDispatcher != null) {
                    try {
                        sliceDispatcher.accept(new AdmittedSourceSlice<>(sliceEvents, null, sourceNodeId, seq, finalSlice));
                    } catch (SliceDispatchCancelledException cancelledEx) {
                        return (fenced || closed) ? SliceAttemptOutcome.FENCED_OR_STOPPED : SliceAttemptOutcome.CANCELLED;
                    }
                }
                aggregator.updateWaitState(
                        phase,
                        ThrottleDirection.INPUT,
                        WaitReason.NONE,
                        EnumSet.noneOf(ThrottleDimension.class),
                        inFlightBudget.currentWatermarkRatio(),
                        logRetentionMonitor.worstStatus()
                );
                aggregator.recordAdmitted(meterResult, controller.getAppliedVersion());
                return SliceAttemptOutcome.ADMITTED;
            }
            return SliceAttemptOutcome.CANCELLED;
        }

        boolean leaseTransferredToDispatcher = false;
        long appliedVersion = controller.getAppliedVersion();
        BatchMeteringResult effectiveMeter = meterResult;
        boolean tokenDebited = false;
        try {
            if (controller.isPhaseEnabled(phase)) {
                TaskThrottleController.WaitStateObserver observer = new TaskThrottleController.WaitStateObserver() {
                    @Override
                    public void onWaiting(TaskThrottleController.AcquireResult waitResult) {
                        WaitReason reason = waitResult.outcome() == TaskThrottleController.Outcome.SAMPLE_UNKNOWN_WAIT
                                ? WaitReason.SAMPLE_WAIT
                                : WaitReason.RATE_WAIT;
                        aggregator.updateWaitState(
                                phase,
                                ThrottleDirection.INPUT,
                                reason,
                                waitResult.waitingDimensions(),
                                inFlightBudget.currentWatermarkRatio(),
                                logRetentionMonitor.worstStatus()
                        );
                    }

                    @Override
                    public void onAdmitted(TaskThrottleController.AcquireResult admittedResult) {
                        aggregator.updateWaitState(
                                phase,
                                ThrottleDirection.INPUT,
                                WaitReason.NONE,
                                EnumSet.noneOf(ThrottleDimension.class),
                                inFlightBudget.currentWatermarkRatio(),
                                logRetentionMonitor.worstStatus()
                        );
                    }
                };
                MeteredAcquireResult acqResult = acquireQuotaWithSampleRetry(
                        phase, ThrottleDirection.INPUT, splittable, effectiveMeter,
                        () -> meterBatch(inputMeter, phase, endpointId, sliceEvents, tableNormalizer, true, false),
                        cancelled, observer);
                effectiveMeter = acqResult.meter();
                TaskThrottleController.AcquireResult acq = acqResult.acquire();

                appliedVersion = acq.appliedVersion();
                if (acq.outcome() == TaskThrottleController.Outcome.CANCELLED) {
                    return SliceAttemptOutcome.CANCELLED;
                }
                if (acq.outcome() == TaskThrottleController.Outcome.STOPPED) {
                    return SliceAttemptOutcome.FENCED_OR_STOPPED;
                }
                if (acq.outcome() == TaskThrottleController.Outcome.EXCEEDS_ATOMIC_LIMIT) {
                    if (splittable && sliceEvents.size() > 1) {
                        return SliceAttemptOutcome.RESLICE_SMALLER;
                    }
                    throw new IllegalStateException(
                            "Atomic batch exceeds 5s throttle limit on " + acq.exceededDimension()
                                    + ": cost=" + acq.requestedCost() + ", limit=" + acq.limitCost());
                }
                tokenDebited = true;
            }

            if (fenced || closed || (cancelled != null && cancelled.getAsBoolean())) {
                if (tokenDebited) {
                    aggregator.recordCancelledAfterDebit(
                            phase, ThrottleDirection.INPUT, effectiveMeter.getDmlCount(), effectiveMeter.getEstimatedBytes());
                }
                return (fenced || closed) ? SliceAttemptOutcome.FENCED_OR_STOPPED : SliceAttemptOutcome.CANCELLED;
            }

            if (sliceDispatcher != null) {
                lease.transferOwnership(lease.getHolderVersion(), "pipeline-queue");
                try {
                    sliceDispatcher.accept(new AdmittedSourceSlice<>(sliceEvents, lease, sourceNodeId, seq, finalSlice));
                } catch (SliceDispatchCancelledException cancelledEx) {
                    if (tokenDebited) {
                        aggregator.recordCancelledAfterDebit(
                                phase, ThrottleDirection.INPUT, effectiveMeter.getDmlCount(), effectiveMeter.getEstimatedBytes());
                    }
                    return (fenced || closed) ? SliceAttemptOutcome.FENCED_OR_STOPPED : SliceAttemptOutcome.CANCELLED;
                }
                leaseTransferredToDispatcher = true;
            }
            aggregator.recordAdmitted(effectiveMeter, appliedVersion);
            return SliceAttemptOutcome.ADMITTED;
        } catch (RuntimeException ex) {
            if (tokenDebited && !leaseTransferredToDispatcher) {
                aggregator.recordCancelledAfterDebit(
                        phase, ThrottleDirection.INPUT, effectiveMeter.getDmlCount(), effectiveMeter.getEstimatedBytes());
            }
            throw ex;
        } finally {
            if (!leaseTransferredToDispatcher) {
                lease.release(lease.getHolderVersion());
            }
        }
    }

    private CapacityLease acquireCapacityWithBackpressure(
            String sourceNodeId,
            long batchSeq,
            ThrottlePhase phase,
            long memBytes,
            long recordCount,
            BooleanSupplier cancelled) {
        while (true) {
            if (migratedTarget.get() != null || inFlightBudget.isInvalidated()) {
                return null;
            }
            if (!controller.isPhaseEnabled(phase)) {
                inFlightBudget.cancelWaiting();
                return null;
            }
            if (fenced || closed || Thread.currentThread().isInterrupted() || (cancelled != null && cancelled.getAsBoolean())) {
                inFlightBudget.cancelWaiting();
                return null;
            }
            if (backpressureSignal.shouldPauseSourcePull(sourceNodeId)) {
                inFlightBudget.cancelWaiting();
                if (sweepSilentBranchesIfNeeded(sourceNodeId, batchSeq, false) > 0) {
                    continue;
                }
                WaitReason reason = backpressureSignal.dominantUpstreamReason(sourceNodeId);
                aggregator.updateWaitState(
                        phase,
                        ThrottleDirection.INPUT,
                        reason == WaitReason.NONE ? WaitReason.BACKPRESSURE_WAIT : reason,
                        EnumSet.noneOf(ThrottleDimension.class),
                        inFlightBudget.currentWatermarkRatio(),
                        logRetentionMonitor.worstStatus()
                );
                backpressureSignal.awaitDrainStep(100L);
                continue;
            }
            CapacityLease lease = inFlightBudget.tryAcquireLease(
                    memBytes, recordCount, 1L, sourceNodeId, sourceNodeId, batchSeq,
                    sourceToTargets.getOrDefault(sourceNodeId, Collections.emptySet()), true);
            if (lease != null) {
                aggregator.updateWaitState(
                        phase,
                        ThrottleDirection.INPUT,
                        WaitReason.NONE,
                        EnumSet.noneOf(ThrottleDimension.class),
                        inFlightBudget.currentWatermarkRatio(),
                        logRetentionMonitor.worstStatus()
                );
                return lease;
            }
            if (sweepSilentBranchesIfNeeded(sourceNodeId, batchSeq, false) > 0) {
                continue;
            }
            aggregator.updateWaitState(
                    phase,
                    ThrottleDirection.INPUT,
                    WaitReason.BUFFER_WAIT,
                    EnumSet.noneOf(ThrottleDimension.class),
                    inFlightBudget.currentWatermarkRatio(),
                    logRetentionMonitor.worstStatus()
            );
            try {
                inFlightBudget.awaitCapacityOrDrain(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                inFlightBudget.cancelWaiting();
                return null;
            }
        }
    }

    /**
     * Performs output metering and rate-limit quota admission BEFORE opening an external database
     * transaction (e.g. exactly-once transactional writes), so transaction locks are never held
     * while waiting on token buckets.
     */
    public <E extends TapEvent> void admitTargetAtomicWriteBeforeTransaction(
            String targetNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<E> records,
            Function<TapEvent, String> tableNormalizer,
            BooleanSupplier cancelled) {
        if (records == null || records.isEmpty()) {
            return;
        }
        TaskThrottleRuntime handoff = this.migratedTarget.get();
        if (handoff != null) {
            handoff.admitTargetAtomicWriteBeforeTransaction(targetNodeId, endpointId, phase, records, tableNormalizer, cancelled);
            return;
        }
        try {
            executeTargetWriteChunked(targetNodeId, endpointId, phase, records, tableNormalizer, false, cancelled, chunk -> {
            });
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("Unexpected checked exception during pre-transaction throttle admission", ex);
        }
    }

    /**
     * Target write gating & metering for business DML chunks.
     * Internal helper writes (e.g., exactly-once auxiliary caches) must NOT call this method.
     */
    public <E extends TapEvent> void executeTargetWriteChunked(
            String targetNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<E> records,
            Function<TapEvent, String> tableNormalizer,
            boolean splittable,
            BooleanSupplier cancelled,
            ChunkWriter<E> writer) throws Exception {
        if (records == null || records.isEmpty()) {
            return;
        }
        TaskThrottleRuntime handoff = this.migratedTarget.get();
        if (handoff != null) {
            handoff.executeTargetWriteChunked(targetNodeId, endpointId, phase, records, tableNormalizer, splittable, cancelled, writer);
            return;
        }
        if (fenced) {
            backpressureSignal.clearTargetWaiting(targetNodeId);
            throw buildFencedException("Target write");
        }
        if (closed || Thread.currentThread().isInterrupted() || (cancelled != null && cancelled.getAsBoolean())) {
            backpressureSignal.clearTargetWaiting(targetNodeId);
            throw new ThrottleWriteCancelledException("Target throttled write cancelled before start");
        }
        ThrottlePhase resolvedPhase = phase == null ? ThrottlePhase.FULL : phase;
        if (resolvedPhase == ThrottlePhase.FULL) {
            String tgtKey = (targetNodeId == null || targetNodeId.isBlank()) ? "__default_tgt__" : targetNodeId;
            completedFullTargets.remove(tgtKey);
        }
        aggregator.activateSlot(resolvedPhase, ThrottleDirection.OUTPUT, controller.getAppliedVersion());

        boolean phaseEnabled = controller.isPhaseEnabled(resolvedPhase);
        if (!splittable || records.size() <= 1) {
            executeSingleTargetWriteChunk(
                    targetNodeId, endpointId, resolvedPhase, records, tableNormalizer, false, cancelled, writer);
            return;
        }
        if (!phaseEnabled) {
            if (executeSingleTargetWriteChunk(
                    targetNodeId, endpointId, resolvedPhase, records, tableNormalizer, true, cancelled, writer)) {
                return;
            }
        }

        long initMaxEvents = controller.maxSplittableEvents(resolvedPhase);
        long initMaxBytes = controller.maxSplittableBytes(resolvedPhase);
        BatchMeteringResult probe = meterBatch(outputMeter, resolvedPhase, endpointId, records, tableNormalizer, true, true);
        int currentSliceCap = computeSliceRecordCount(records.size(), probe, initMaxEvents, initMaxBytes);

        int offset = 0;
        while (offset < records.size()) {
            TaskThrottleRuntime migratedNow = this.migratedTarget.get();
            if (migratedNow != null) {
                migratedNow.executeTargetWriteChunked(
                        targetNodeId, endpointId, resolvedPhase, new ArrayList<>(records.subList(offset, records.size())),
                        tableNormalizer, splittable, cancelled, writer);
                return;
            }
            if (fenced) {
                backpressureSignal.clearTargetWaiting(targetNodeId);
                throw buildFencedException("Target write");
            }
            if (closed || Thread.currentThread().isInterrupted() || (cancelled != null && cancelled.getAsBoolean())) {
                backpressureSignal.clearTargetWaiting(targetNodeId);
                throw new ThrottleWriteCancelledException("Target throttled write cancelled between chunks");
            }
            long chunkMaxEvents = controller.maxSplittableEvents(resolvedPhase);
            long chunkMaxBytes = controller.maxSplittableBytes(resolvedPhase);
            SubSlice<E> next = nextBoundedSlice(
                    records, offset, currentSliceCap, outputMeter, resolvedPhase, endpointId,
                    tableNormalizer, chunkMaxEvents, chunkMaxBytes, probe, true, false);
            boolean written = executeSingleTargetWriteChunk(
                    targetNodeId, endpointId, resolvedPhase, next.events(), tableNormalizer,
                    next.events().size() > 1, cancelled, writer, next.meter());
            if (!written) {
                currentSliceCap = Math.max(1, next.events().size() / 2);
                continue;
            }
            offset = next.nextOffset();
            if (offset < records.size()) {
                currentSliceCap = computeSliceRecordCount(
                        records.size() - offset,
                        probe,
                        controller.maxSplittableEvents(resolvedPhase),
                        controller.maxSplittableBytes(resolvedPhase));
            }
        }
    }

    private <E extends TapEvent> boolean executeSingleTargetWriteChunk(
            String targetNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<E> chunk,
            Function<TapEvent, String> tableNormalizer,
            boolean splittable,
            BooleanSupplier cancelled,
            ChunkWriter<E> writer) throws Exception {
        return executeSingleTargetWriteChunk(targetNodeId, endpointId, phase, chunk, tableNormalizer, splittable, cancelled, writer, null);
    }

    private <E extends TapEvent> boolean executeSingleTargetWriteChunk(
            String targetNodeId,
            String endpointId,
            ThrottlePhase phase,
            List<E> chunk,
            Function<TapEvent, String> tableNormalizer,
            boolean splittable,
            BooleanSupplier cancelled,
            ChunkWriter<E> writer,
            BatchMeteringResult precomputedMeter) throws Exception {
        if (fenced) {
            backpressureSignal.clearTargetWaiting(targetNodeId);
            throw buildFencedException("Target write");
        }
        if (closed || Thread.currentThread().isInterrupted() || (cancelled != null && cancelled.getAsBoolean())) {
            backpressureSignal.clearTargetWaiting(targetNodeId);
            throw new ThrottleWriteCancelledException("Target throttled write cancelled before admission");
        }
        BatchMeteringResult meter = precomputedMeter != null
                ? precomputedMeter
                : meterBatch(outputMeter, phase, endpointId, chunk, tableNormalizer, controller.isPhaseEnabled(phase), true);
        long appliedVersion = controller.getAppliedVersion();
        boolean tokenDebited = false;

        if (controller.isPhaseEnabled(phase)) {
            TaskThrottleController.WaitStateObserver observer = new TaskThrottleController.WaitStateObserver() {
                @Override
                public void onWaiting(TaskThrottleController.AcquireResult waitResult) {
                    WaitReason reason = waitResult.outcome() == TaskThrottleController.Outcome.SAMPLE_UNKNOWN_WAIT
                            ? WaitReason.SAMPLE_WAIT
                            : WaitReason.RATE_WAIT;
                    backpressureSignal.markTargetWaiting(targetNodeId, reason);
                    aggregator.updateWaitState(
                            phase,
                            ThrottleDirection.OUTPUT,
                            reason,
                            waitResult.waitingDimensions(),
                            inFlightBudget.currentWatermarkRatio(),
                            logRetentionMonitor.worstStatus()
                    );
                }

                @Override
                public void onAdmitted(TaskThrottleController.AcquireResult admittedResult) {
                    backpressureSignal.clearTargetWaiting(targetNodeId);
                    if (backpressureSignal.getWaitingTargetIds().isEmpty()) {
                        aggregator.updateWaitState(
                                phase,
                                ThrottleDirection.OUTPUT,
                                WaitReason.NONE,
                                EnumSet.noneOf(ThrottleDimension.class),
                                inFlightBudget.currentWatermarkRatio(),
                                logRetentionMonitor.worstStatus()
                        );
                    }
                }
            };
            MeteredAcquireResult acqResult = acquireQuotaWithSampleRetry(
                    phase, ThrottleDirection.OUTPUT, splittable, meter,
                    () -> meterBatch(outputMeter, phase, endpointId, chunk, tableNormalizer, true, false),
                    cancelled, observer);
            meter = acqResult.meter();
            TaskThrottleController.AcquireResult acq = acqResult.acquire();
            appliedVersion = acq.appliedVersion();
            if (acq.outcome() == TaskThrottleController.Outcome.CANCELLED || acq.outcome() == TaskThrottleController.Outcome.STOPPED) {
                backpressureSignal.clearTargetWaiting(targetNodeId);
                if (fenced) {
                    throw buildFencedException("Target write");
                }
                throw new ThrottleWriteCancelledException("Target throttled write cancelled while waiting for quota");
            }
            if (acq.outcome() == TaskThrottleController.Outcome.EXCEEDS_ATOMIC_LIMIT) {
                backpressureSignal.clearTargetWaiting(targetNodeId);
                if (splittable && chunk.size() > 1) {
                    return false;
                }
                throw new IllegalStateException("Output batch exceeds 5s atomic limit on " + acq.exceededDimension());
            }
            tokenDebited = true;
        }

        if (fenced) {
            backpressureSignal.clearTargetWaiting(targetNodeId);
            if (tokenDebited) {
                aggregator.recordCancelledAfterDebit(phase, ThrottleDirection.OUTPUT, meter.getDmlCount(), meter.getEstimatedBytes());
            }
            throw buildFencedException("Target write");
        }
        if (closed || Thread.currentThread().isInterrupted() || (cancelled != null && cancelled.getAsBoolean())) {
            backpressureSignal.clearTargetWaiting(targetNodeId);
            if (tokenDebited) {
                aggregator.recordCancelledAfterDebit(phase, ThrottleDirection.OUTPUT, meter.getDmlCount(), meter.getEstimatedBytes());
            }
            throw new ThrottleWriteCancelledException("Target throttled write cancelled after quota admission");
        }

        aggregator.recordAdmitted(meter, appliedVersion);
        try (ActiveWriterHandle writerHandle = trackActiveTargetWriter(targetNodeId)) {
            if (isFenced()) {
                if (tokenDebited) {
                    aggregator.recordCancelledAfterDebit(phase, ThrottleDirection.OUTPUT, meter.getDmlCount(), meter.getEstimatedBytes());
                }
                throw buildFencedException("Target write");
            }
            if (closed) {
                if (tokenDebited) {
                    aggregator.recordCancelledAfterDebit(phase, ThrottleDirection.OUTPUT, meter.getDmlCount(), meter.getEstimatedBytes());
                }
                throw new ThrottleWriteCancelledException("Target throttled write cancelled because throttle runtime is closing");
            }
            writer.write(chunk);
            backpressureSignal.clearTargetWaiting(targetNodeId);
        } catch (Exception ex) {
            if (tokenDebited && cancelled != null && cancelled.getAsBoolean()) {
                aggregator.recordCancelledAfterDebit(phase, ThrottleDirection.OUTPUT, meter.getDmlCount(), meter.getEstimatedBytes());
            }
            if (controller.isPhaseEnabled(phase)) {
                backpressureSignal.markTargetWaiting(targetNodeId, WaitReason.WRITE_IO_WAIT);
                aggregator.updateWaitState(
                        phase,
                        ThrottleDirection.OUTPUT,
                        WaitReason.WRITE_IO_WAIT,
                        EnumSet.noneOf(ThrottleDimension.class),
                        inFlightBudget.currentWatermarkRatio(),
                        logRetentionMonitor.worstStatus()
                );
            }
            throw ex;
        }
        return true;
    }

    /**
     * Scoped handle tracking an in-flight target write (including external transactional writes such as
     * exactly-once) so {@link #awaitActiveWritersSettled(long)} never reports settled while a transaction
     * is still writing, committing, or rolling back.
     */
    @FunctionalInterface
    public interface ActiveWriterHandle extends AutoCloseable {
        @Override
        void close();
    }

    public ActiveWriterHandle trackActiveTargetWriter(String targetNodeId) {
        TaskThrottleRuntime handoff = this.migratedTarget.get();
        if (handoff != null) {
            return handoff.trackActiveTargetWriter(targetNodeId);
        }
        String writerKey = (targetNodeId == null || targetNodeId.isBlank()) ? "__default__" : targetNodeId;
        activeTargetWriters.compute(writerKey, (k, existing) -> {
            if (existing == null) {
                return new AtomicInteger(1);
            }
            existing.incrementAndGet();
            return existing;
        });
        java.util.concurrent.atomic.AtomicBoolean released = new java.util.concurrent.atomic.AtomicBoolean(false);
        return () -> {
            if (released.compareAndSet(false, true)) {
                activeTargetWriters.computeIfPresent(writerKey, (k, existing) ->
                        existing.decrementAndGet() <= 0 ? null : existing);
            }
        };
    }

    /**
     * Releases proportional capacity for processed target events and sweeps older source batches only
     * once every downstream target feeding from that source has passed the older batch sequence.
     */
    public void onTargetEventsCompleted(String targetNodeId, List<TapdataEvent> completedEvents) {
        if (completedEvents == null || completedEvents.isEmpty()) {
            return;
        }
        Map<String, Long> countByLease = new HashMap<>();
        Map<String, Long> maxSeqBySource = new HashMap<>();

        for (TapdataEvent ev : completedEvents) {
            if (ev == null) {
                continue;
            }
            Object leaseObj = ev.getInfo(INFO_KEY_LEASE_ID);
            if (leaseObj instanceof String leaseId && !leaseId.isEmpty()) {
                countByLease.merge(leaseId, 1L, Long::sum);
            }
            Object srcObj = ev.getInfo(INFO_KEY_SOURCE_NODE_ID);
            Object seqObj = ev.getInfo(INFO_KEY_BATCH_SEQ);
            if (srcObj instanceof String srcId && seqObj instanceof Number seqNum) {
                maxSeqBySource.merge(srcId, seqNum.longValue(), Math::max);
            }
        }

        for (Map.Entry<String, Long> entry : countByLease.entrySet()) {
            CapacityLease lease = inFlightBudget.getLease(entry.getKey());
            if (lease != null) {
                lease.ackProcessedEvents(targetNodeId, entry.getValue());
            }
        }

        String resolvedTarget = (targetNodeId == null || targetNodeId.isBlank()) ? "__default__" : targetNodeId;
        for (Map.Entry<String, Long> entry : maxSeqBySource.entrySet()) {
            String src = entry.getKey();
            long seq = entry.getValue();
            ConcurrentHashMap<String, Long> perTarget = maxCompletedSeqBySourceAndTarget.computeIfAbsent(
                    src, k -> new ConcurrentHashMap<>());
            perTarget.merge(resolvedTarget, seq, Math::max);

            Set<String> expectedTargets = sourceToTargets.get(src);
            if (expectedTargets != null && !expectedTargets.isEmpty()) {
                long minAcrossAllTargets = Long.MAX_VALUE;
                long maxAcrossObservedTargets = 0L;
                boolean allTargetsObserved = true;
                for (String target : expectedTargets) {
                    Long targetMax = perTarget.get(target);
                    if (targetMax == null) {
                        allTargetsObserved = false;
                    } else {
                        if (targetMax < minAcrossAllTargets) {
                            minAcrossAllTargets = targetMax;
                        }
                        if (targetMax > maxAcrossObservedTargets) {
                            maxAcrossObservedTargets = targetMax;
                        }
                    }
                }
                if (allTargetsObserved && minAcrossAllTargets > 1L) {
                    if (!hasWaitingTargetForSource(src)) {
                        inFlightBudget.flushOlderLeasesForSource(src, minAcrossAllTargets);
                    }
                } else if (!allTargetsObserved && maxAcrossObservedTargets > 0L) {
                    sweepSilentBranchesIfNeeded(src, maxAcrossObservedTargets, true);
                }
            } else if (seq > 1L && !hasWaitingTargetForSource(src)) {
                inFlightBudget.flushOlderLeasesForSource(src, seq);
            }
        }
        backpressureSignal.signalDrainProgress();
    }

    /**
     * When a fan-out target filters out every event in a source batch, it never invokes
     * {@link #onTargetEventsCompleted}. Once active branches or subsequent source batches advance and
     * no dependent target is blocked on write/backpressure wait, stale unresolved leases past the
     * budget's grace window are safely reclaimed so {@link InFlightBudget} cannot stay wedged forever.
     */
    private int sweepSilentBranchesIfNeeded(String sourceNodeId, long candidateSeq, boolean inclusive) {
        if (sourceNodeId == null || candidateSeq <= 0L) {
            return 0;
        }
        if (inclusive ? candidateSeq < 1L : candidateSeq <= 1L) {
            return 0;
        }
        if (hasWaitingTargetForSource(sourceNodeId)) {
            return 0;
        }
        if (inclusive) {
            return inFlightBudget.flushStaleLeasesUpTo(sourceNodeId, candidateSeq);
        }
        return inFlightBudget.flushOlderLeasesForSource(sourceNodeId, candidateSeq);
    }

    private boolean hasWaitingTargetForSource(String sourceNodeId) {
        Set<String> waitingTargets = backpressureSignal.getWaitingTargetIds();
        boolean anyActiveWriter = false;
        for (AtomicInteger count : activeTargetWriters.values()) {
            if (count != null && count.get() > 0) {
                anyActiveWriter = true;
                break;
            }
        }
        if (waitingTargets.isEmpty() && !anyActiveWriter) {
            return false;
        }
        Set<String> expectedTargets = sourceToTargets.get(sourceNodeId);
        if (expectedTargets == null || expectedTargets.isEmpty()) {
            return true;
        }
        for (String target : expectedTargets) {
            if (waitingTargets.contains(target)) {
                return true;
            }
            AtomicInteger writerCount = activeTargetWriters.get(target);
            if (writerCount != null && writerCount.get() > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Gracefully closes new admissions, wakes waiters, reclaims all remaining in-flight leases,
     * and creates a verifiable stop evidence payload for TM persistence.
     */
    public TaskThrottleStopEvidenceDto shutdownAndBuildStopEvidence(
            String currentAgentId,
            boolean writesSettled,
            String note) {
        this.closed = true;
        if (currentAgentId != null && !currentAgentId.isBlank()) {
            this.agentId = currentAgentId;
        }
        controller.shutdown();
        inFlightBudget.invalidateAndReclaimAll();
        backpressureSignal.signalDrainProgress();

        long now = clock.currentTimeMillis();
        return TaskThrottleStopEvidenceDto.builder()
                .tenantId(runKey.getTenantId())
                .taskKind(runKey.getTaskKind())
                .taskId(runKey.getTaskId())
                .oldAgentId(this.agentId)
                .oldRunEpoch(runKey.getRunEpoch())
                .source(TaskThrottleStopEvidenceDto.SOURCE_AGENT_GRACEFUL_STOP)
                .evidenceRef(runKey.toString() + "#" + now)
                .observedAt(now)
                .submittedBy("agent:" + (this.agentId == null ? "unknown" : this.agentId))
                .processExited(false)
                .writeSettled(writesSettled)
                .note(note == null ? "Agent closed task runtime cleanly" : note)
                .build();
    }

    public boolean hasActiveTargetWriters() {
        for (AtomicInteger count : activeTargetWriters.values()) {
            if (count != null && count.get() > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Halts new quota admissions and waits up to {@code timeoutMillis} for in-flight target writes to drain.
     *
     * @return {@code true} if all tracked target writers settled to zero within the deadline.
     */
    public boolean awaitActiveWritersSettled(long timeoutMillis) {
        this.closed = true;
        controller.shutdown();
        inFlightBudget.cancelWaiting();
        backpressureSignal.signalDrainProgress();
        if (!hasActiveTargetWriters()) {
            return true;
        }
        if (timeoutMillis <= 0L) {
            return !hasActiveTargetWriters();
        }
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (hasActiveTargetWriters() && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(Math.min(25L, Math.max(1L, deadline - System.currentTimeMillis())));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return !hasActiveTargetWriters();
    }

    public List<TaskThrottleTelemetrySample> snapshotAndRollTelemetry() {
        long nowNanos = clock.nanoTime();
        inputMeter.getCdcSampleCache().markLowTrafficWindowCovered(nowNanos);
        outputMeter.getCdcSampleCache().markLowTrafficWindowCovered(nowNanos);
        pendingCriticalTelemetryFlush.set(false);
        return aggregator.snapshotAndRollWindow();
    }

    public static void attachLeaseInfo(TapdataEvent tapdataEvent, String leaseId, String sourceNodeId, long batchSeq) {
        if (tapdataEvent == null || leaseId == null) {
            return;
        }
        Map<String, Object> info = new HashMap<>(4);
        info.put(INFO_KEY_LEASE_ID, leaseId);
        if (sourceNodeId != null) {
            info.put(INFO_KEY_SOURCE_NODE_ID, sourceNodeId);
        }
        info.put(INFO_KEY_BATCH_SEQ, batchSeq);
        tapdataEvent.addInfos(info);
    }

    public static ThrottlePhase resolvePhaseFromSyncStage(SyncStage syncStage, ThrottlePhase fallback) {
        if (syncStage == SyncStage.CDC) {
            return ThrottlePhase.CDC;
        }
        if (syncStage == SyncStage.INITIAL_SYNC) {
            return ThrottlePhase.FULL;
        }
        return fallback != null ? fallback : ThrottlePhase.FULL;
    }

    private BatchMeteringResult meterBatch(
            ContinuousBatchMeter meter,
            ThrottlePhase phase,
            String endpointId,
            List<? extends TapEvent> events,
            Function<TapEvent, String> tableNormalizer,
            boolean rateWaiting,
            boolean advanceCdcGeneration) {
        if (phase == ThrottlePhase.CDC) {
            return meter.meterCdcBatch(endpointId, events, tableNormalizer, rateWaiting, advanceCdcGeneration);
        }
        return meter.meterFullBatch(endpointId, events, tableNormalizer);
    }

    private MeteredAcquireResult acquireQuotaWithSampleRetry(
            ThrottlePhase phase,
            ThrottleDirection direction,
            boolean splittable,
            BatchMeteringResult initialMeter,
            Supplier<BatchMeteringResult> remeterSupplier,
            BooleanSupplier cancelled,
            TaskThrottleController.WaitStateObserver observer) {
        BatchMeteringResult currentMeter = initialMeter;
        TaskThrottleController.PhaseRule rule = controller.currentSnapshot().phases().get(phase);
        boolean bytesOn = rule != null && rule.bytesEnabled();

        if (bytesOn && currentMeter.getEstimatedBytes() == null) {
            if (phase == ThrottlePhase.CDC) {
                for (int attempt = 0; attempt < MAX_SAMPLE_UNKNOWN_RETRIES; attempt++) {
                    if (fenced || closed) {
                        return new MeteredAcquireResult(
                                TaskThrottleController.AcquireResult.stopped(controller.getAppliedVersion()), currentMeter);
                    }
                    if (cancelled != null && cancelled.getAsBoolean()) {
                        return new MeteredAcquireResult(
                                TaskThrottleController.AcquireResult.cancelled(controller.getAppliedVersion()), currentMeter);
                    }
                    if (observer != null) {
                        observer.onWaiting(TaskThrottleController.AcquireResult.waitForUnknownSample(
                                controller.getAppliedVersion(), EnumSet.of(ThrottleDimension.BYTES)));
                    }
                    sleepSampleRetryStep(SAMPLE_UNKNOWN_RETRY_SLEEP_MS);
                    if (fenced || closed) {
                        return new MeteredAcquireResult(
                                TaskThrottleController.AcquireResult.stopped(controller.getAppliedVersion()), currentMeter);
                    }
                    if (cancelled != null && cancelled.getAsBoolean()) {
                        return new MeteredAcquireResult(
                                TaskThrottleController.AcquireResult.cancelled(controller.getAppliedVersion()), currentMeter);
                    }
                    currentMeter = remeterSupplier.get();
                    if (currentMeter.getEstimatedBytes() != null) {
                        break;
                    }
                }
            }
            if (currentMeter.getEstimatedBytes() == null) {
                logger.warn("Degrading unknown byte metering to conservative fallback bytes ({}B/record) for task={} phase={} dir={}",
                        FALLBACK_UNKNOWN_RECORD_BYTES, runKey, phase, direction);
            }
        }

        // Known null bytes after bounded CDC retries or FULL unmeterables use a conservative per-record fallback
        // instead of 0 bytes so bytes-only throttled tasks cannot bypass bandwidth caps while avoiding spin deadlocks.
        long eventsCost = currentMeter.getDmlCount();
        long bytesCost;
        if (currentMeter.getEstimatedBytes() != null) {
            bytesCost = Math.max(0L, currentMeter.getEstimatedBytes());
        } else if (bytesOn && eventsCost > 0L) {
            bytesCost = safeMultiply(eventsCost, FALLBACK_UNKNOWN_RECORD_BYTES);
        } else {
            bytesCost = 0L;
        }
        BooleanSupplier stopSignal = () -> fenced || closed || (cancelled != null && cancelled.getAsBoolean());
        TaskThrottleController.AcquireResult acq = controller.acquireBlocking(
                Collections.singletonList(new TaskThrottleController.SlotDemand(
                        phase, direction, bytesCost, eventsCost, splittable, true, false)),
                stopSignal,
                observer
        );
        if (acq.outcome() == TaskThrottleController.Outcome.EXCEEDS_ATOMIC_LIMIT && !splittable) {
            logger.warn("Indivisible unit exceeds 5s atomic limit on {} (task={}, phase={}, dir={}, cost={}, limit={}); admitting via bounded-wait overdraft debt",
                    acq.exceededDimension(), runKey, phase, direction, acq.requestedCost(), acq.limitCost());
            acq = controller.acquireBlocking(
                    Collections.singletonList(new TaskThrottleController.SlotDemand(
                            phase, direction, bytesCost, eventsCost, false, true, true)),
                    stopSignal,
                    observer
            );
        }
        return new MeteredAcquireResult(acq, currentMeter);
    }

    private static void sleepSampleRetryStep(long sleepMillis) {
        if (sleepMillis <= 0L) {
            return;
        }
        try {
            Thread.sleep(sleepMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private <T extends TapEvent> SubSlice<T> nextBoundedSlice(
            List<T> events,
            int offset,
            int targetCount,
            ContinuousBatchMeter meter,
            ThrottlePhase phase,
            String endpointId,
            Function<TapEvent, String> tableNormalizer,
            long chunkMaxEvents,
            long chunkMaxBytes,
            BatchMeteringResult fullBatchProbe,
            boolean rateWaiting,
            boolean enforceBudgetFit) {
        int curCount = Math.max(1, Math.min(targetCount, events.size() - offset));
        boolean bytesLimitActive = chunkMaxBytes > 0L && chunkMaxBytes < Long.MAX_VALUE;
        while (true) {
            int end = Math.min(events.size(), offset + curCount);
            List<T> subEvents = (offset == 0 && end == events.size()) ? events : new ArrayList<>(events.subList(offset, end));
            BatchMeteringResult sliceMeter = (offset == 0 && end == events.size())
                    ? fullBatchProbe
                    : meterBatch(meter, phase, endpointId, subEvents, tableNormalizer, rateWaiting, false);
            Long effectiveSliceBytes = effectiveEstimatedBytesForSlicing(sliceMeter, bytesLimitActive);
            boolean overBytes = bytesLimitActive
                    && effectiveSliceBytes != null
                    && effectiveSliceBytes > chunkMaxBytes;
            boolean overEvents = chunkMaxEvents > 0L && chunkMaxEvents < Long.MAX_VALUE
                    && sliceMeter.getDmlCount() > chunkMaxEvents;
            boolean overBudget = enforceBudgetFit
                    && !inFlightBudget.canEverFit(
                    estimateConservativeMemoryBytes(sliceMeter, subEvents.size()),
                    subEvents.size(),
                    1L);
            if (subEvents.size() <= 1 || (!overBytes && !overEvents && !overBudget)) {
                return new SubSlice<>(subEvents, end, sliceMeter);
            }
            curCount = Math.max(1, subEvents.size() / 2);
        }
    }

    private record MeteredAcquireResult(TaskThrottleController.AcquireResult acquire, BatchMeteringResult meter) {
    }

    private record SubSlice<T extends TapEvent>(List<T> events, int nextOffset, BatchMeteringResult meter) {
    }

    private int computeSliceRecordCount(int totalSize, BatchMeteringResult probe, long maxEvents, long maxBytes) {
        int limit = totalSize;
        if (maxEvents > 0L && maxEvents < limit) {
            limit = (int) Math.max(1L, maxEvents);
        }
        boolean bytesLimitActive = maxBytes > 0L && maxBytes < Long.MAX_VALUE;
        Long effectiveProbeBytes = effectiveEstimatedBytesForSlicing(probe, bytesLimitActive);
        long dmlCount = probe != null ? probe.getDmlCount() : 0L;
        if (bytesLimitActive && effectiveProbeBytes != null && dmlCount > 0L) {
            double rawAvg = (double) effectiveProbeBytes / dmlCount;
            double avgBytesPerEvent = rawAvg >= 1.0d ? rawAvg : 1.0d;
            if (avgBytesPerEvent > 0.0d) {
                int byteCapCount = (int) Math.max(1L, (long) Math.floor(maxBytes / avgBytesPerEvent));
                if (byteCapCount < limit) {
                    limit = byteCapCount;
                }
            }
        }
        return Math.max(1, limit);
    }

    private static Long effectiveEstimatedBytesForSlicing(BatchMeteringResult meter, boolean bytesLimitActive) {
        if (meter == null) {
            return null;
        }
        if (meter.getEstimatedBytes() != null) {
            return Math.max(0L, meter.getEstimatedBytes());
        }
        if (bytesLimitActive && meter.getDmlCount() > 0L) {
            return safeMultiply(meter.getDmlCount(), FALLBACK_UNKNOWN_RECORD_BYTES);
        }
        return null;
    }

    private long estimateConservativeMemoryBytes(BatchMeteringResult meter, int recordCount) {
        long minFloor = Math.max(1L, recordCount) * MIN_FALLBACK_RECORD_MEM_BYTES;
        if (meter == null || meter.getEstimatedBytes() == null) {
            return minFloor;
        }
        try {
            return Math.max(minFloor, Math.multiplyExact(meter.getEstimatedBytes(), 2L));
        } catch (ArithmeticException ex) {
            return Math.max(minFloor, meter.getEstimatedBytes());
        }
    }

    private static long safeMultiply(long a, long b) {
        try {
            return Math.multiplyExact(a, b);
        } catch (ArithmeticException ex) {
            return Long.MAX_VALUE;
        }
    }

    public enum AdmitOutcome {
        ADMITTED,
        CANCELLED,
        FENCED_OR_STOPPED
    }

    public record AdmittedSourceSlice<T extends TapEvent>(
            List<T> events,
            CapacityLease lease,
            String sourceNodeId,
            long batchSeq,
            boolean finalSlice) {
    }

    @FunctionalInterface
    public interface ChunkWriter<E extends TapEvent> {
        void write(List<E> chunk) throws Exception;
    }

    public static final class ThrottleWriteCancelledException extends java.util.concurrent.CancellationException {
        public ThrottleWriteCancelledException(String message) {
            super(message);
        }

        public static boolean isCleanCancellation(Throwable error) {
            Set<Throwable> visited = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            Throwable current = error;
            while (current != null && visited.add(current)) {
                if (current instanceof ThrottleWriteCancelledException) {
                    return current.getSuppressed().length == 0;
                }
                current = current.getCause();
            }
            return false;
        }
    }
}
