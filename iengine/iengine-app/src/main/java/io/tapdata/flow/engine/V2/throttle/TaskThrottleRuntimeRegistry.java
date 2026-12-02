package io.tapdata.flow.engine.V2.throttle;

import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.TaskThrottleApplyReceipt;
import com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import io.tapdata.observable.metric.throttle.MonotonicClock;
import io.tapdata.observable.metric.throttle.ThrottleAggregatorRegistry;
import org.springframework.stereotype.Component;

import java.security.KeyPair;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Process-level registry holding active {@link TaskThrottleRuntime} instances,
 * the shared {@link AgentMemoryBudgetPool}, pending policy apply receipts,
 * and pending graceful stop evidences awaiting control-plane acknowledgement.
 */
@Component
public class TaskThrottleRuntimeRegistry {

    private static final AtomicReference<TaskThrottleRuntimeRegistry> INSTANCE =
            new AtomicReference<>(new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM));

    private final MonotonicClock clock;
    private final AgentMemoryBudgetPool agentMemoryPool;
    private final KeyPair agentKeyPair = AgentThrottleSignature.generateKeyPair();
    private final String agentPublicKeyBase64 = AgentThrottleSignature.encodePublicKey(agentKeyPair.getPublic());
    private final ConcurrentHashMap<String, TaskThrottleRuntime> activeRuntimes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RunningTaskMeta> runningTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> maxSampleSeqByTaskEpoch = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<TaskThrottleApplyReceipt> pendingReceipts = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<TaskThrottleStopEvidenceDto> pendingStopEvidences = new ConcurrentLinkedQueue<>();
    private final Object telemetryQueueLock = new Object();
    private final Map<String, ArrayDeque<TaskThrottleTelemetrySample>> pendingTelemetryByTask = new LinkedHashMap<>();

    private record RunningTaskMeta(String tenantId, String taskKind, String taskId, Map<String, Set<String>> sourceToTargets) {
    }

    private static final int MAX_PENDING_RECEIPTS = 500;
    public static final int MAX_PENDING_STOP_EVIDENCES = 500;
    public static final int MAX_PENDING_TELEMETRY_SAMPLES_PER_TASK = 60;
    public static final int MAX_PENDING_TELEMETRY_TASKS = 500;

    private volatile String agentId = "unknown-agent";
    private volatile long cdcSampleConfigVersion = 0L;
    private volatile int cdcSampleRefreshIntervalSeconds = ThrottleConstants.DEFAULT_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS;
    private volatile long lastDeltaCursor = 0L;

    public TaskThrottleRuntimeRegistry() {
        this(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM);
        INSTANCE.set(this);
    }

    public TaskThrottleRuntimeRegistry(AgentMemoryBudgetPool agentMemoryPool, MonotonicClock clock) {
        this.agentMemoryPool = agentMemoryPool == null ? new AgentMemoryBudgetPool() : agentMemoryPool;
        this.clock = clock == null ? MonotonicClock.SYSTEM : clock;
    }

    public static TaskThrottleRuntimeRegistry getInstance() {
        return INSTANCE.get();
    }

    public static void setInstanceForTest(TaskThrottleRuntimeRegistry custom) {
        INSTANCE.set(custom == null
                ? new TaskThrottleRuntimeRegistry(new AgentMemoryBudgetPool(), MonotonicClock.SYSTEM)
                : custom);
    }

    public void resetForTest() {
        for (TaskThrottleRuntime rt : activeRuntimes.values()) {
            rt.shutdownAndBuildStopEvidence(agentId, false, "test reset");
        }
        activeRuntimes.clear();
        runningTasks.clear();
        maxSampleSeqByTaskEpoch.clear();
        pendingReceipts.clear();
        pendingStopEvidences.clear();
        synchronized (telemetryQueueLock) {
            pendingTelemetryByTask.clear();
        }
        cdcSampleConfigVersion = 0L;
        cdcSampleRefreshIntervalSeconds = ThrottleConstants.DEFAULT_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS;
        lastDeltaCursor = 0L;
        ThrottleAggregatorRegistry.clearForTest();
    }

    public void registerRunningTask(String taskId, String tenantId, String taskKind) {
        registerRunningTask(taskId, tenantId, taskKind, null);
    }

    public void registerRunningTask(String taskId, String tenantId, String taskKind, Map<String, Set<String>> sourceToTargets) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        String normalizedTaskId = taskId.trim();
        Map<String, Set<String>> topologyCopy = null;
        if (sourceToTargets != null && !sourceToTargets.isEmpty()) {
            topologyCopy = new java.util.HashMap<>(sourceToTargets.size());
            for (Map.Entry<String, Set<String>> e : sourceToTargets.entrySet()) {
                if (e.getKey() != null && e.getValue() != null && !e.getValue().isEmpty()) {
                    topologyCopy.put(e.getKey(), Set.copyOf(e.getValue()));
                }
            }
            topologyCopy = java.util.Collections.unmodifiableMap(topologyCopy);
        }
        runningTasks.put(normalizedTaskId, new RunningTaskMeta(
                tenantId != null ? tenantId : "",
                taskKind != null && !taskKind.isBlank() ? taskKind : "sync",
                normalizedTaskId,
                topologyCopy
        ));
    }

    public void unregisterRunningTask(String taskId) {
        if (taskId != null && !taskId.isBlank()) {
            runningTasks.remove(taskId.trim());
        }
    }

    public AgentMemoryBudgetPool getAgentMemoryPool() {
        return agentMemoryPool;
    }

    public String getAgentId() {
        return agentId;
    }

    public void setAgentId(String agentId) {
        if (agentId != null && !agentId.isBlank()) {
            this.agentId = agentId.trim();
        }
    }

    public long getCdcSampleConfigVersion() {
        return cdcSampleConfigVersion;
    }

    public int getCdcSampleRefreshIntervalSeconds() {
        return cdcSampleRefreshIntervalSeconds;
    }

    public long getLastDeltaCursor() {
        return lastDeltaCursor;
    }

    /**
     * Opens or replaces the runtime for {@code runKey}. Any prior epoch runtime for the same taskId
     * is synchronously fenced and drained so old leases never leak across restarts.
     */
    public TaskThrottleRuntime openRuntime(TaskRunKey runKey, TaskThrottlePolicyDto initialPolicy, boolean protectedRun) {
        String taskId = runKey.getTaskId();
        long runEpoch = runKey.getRunEpoch();
        TaskThrottleRuntime current = activeRuntimes.get(taskId);
        if (current != null) {
            recordSampleSeqHighWater(taskId, current.getRunKey().getRunEpoch(), current.getAggregator().getCurrentSampleSeq());
        }
        long initialSeq = allocateInitialSampleSeq(taskId, runEpoch);
        TaskThrottleRuntime created = new TaskThrottleRuntime(runKey, agentMemoryPool, clock, protectedRun, initialSeq);
        created.setAgentId(agentId);
        created.updateCdcSampleInterval(cdcSampleRefreshIntervalSeconds, cdcSampleConfigVersion);
        if (initialPolicy != null) {
            TaskThrottleApplyReceipt receipt = created.applyPolicy(initialPolicy, agentId, null);
            pendingReceipts.offer(receipt);
        }
        TaskThrottleRuntime previous = activeRuntimes.put(taskId, created);
        ThrottleAggregatorRegistry.register(taskId, created.getAggregator());
        if (previous != null && previous != created) {
            ThrottleAggregatorRegistry.unregister(taskId, previous.getAggregator());
            previous.markFenced("Replaced by newer runEpoch " + runEpoch);
            previous.shutdownAndBuildStopEvidence(agentId, false, "Replaced locally by newer runEpoch");
            long prevEpoch = previous.getRunKey().getRunEpoch();
            long prevFinalSeq = previous.getAggregator().getCurrentSampleSeq();
            recordSampleSeqHighWater(taskId, prevEpoch, prevFinalSeq);
            if (prevEpoch == runEpoch) {
                created.getAggregator().advanceSampleSeqAtLeast(prevFinalSeq);
            } else if (runEpoch > prevEpoch) {
                pruneOlderSampleSeqEntries(taskId, runEpoch);
            }
        }
        return created;
    }

    private static String taskEpochSeqKey(String taskId, long runEpoch) {
        return taskId + ":" + runEpoch;
    }

    private long allocateInitialSampleSeq(String taskId, long runEpoch) {
        long nowMs = Math.max(0L, clock.currentTimeMillis());
        long timeBase;
        try {
            timeBase = Math.multiplyExact(nowMs, 1_000L);
        } catch (ArithmeticException ex) {
            timeBase = nowMs;
        }
        String key = taskEpochSeqKey(taskId, runEpoch);
        long recorded = maxSampleSeqByTaskEpoch.getOrDefault(key, 0L);
        long chosen = Math.max(recorded, timeBase);
        maxSampleSeqByTaskEpoch.merge(key, chosen, Math::max);
        return chosen;
    }

    private void recordSampleSeqHighWater(String taskId, long runEpoch, long seq) {
        if (taskId == null || seq <= 0L) {
            return;
        }
        maxSampleSeqByTaskEpoch.merge(taskEpochSeqKey(taskId, runEpoch), seq, Math::max);
    }

    private void pruneOlderSampleSeqEntries(String taskId, long activeEpoch) {
        String prefix = taskId + ":";
        maxSampleSeqByTaskEpoch.keySet().removeIf(k -> {
            if (!k.startsWith(prefix)) {
                return false;
            }
            try {
                long ep = Long.parseLong(k.substring(prefix.length()));
                return ep < activeEpoch;
            } catch (NumberFormatException ignored) {
                return false;
            }
        });
    }

    public TaskThrottleRuntime getActive(String taskId) {
        if (taskId == null) {
            return null;
        }
        TaskThrottleRuntime rt = activeRuntimes.get(taskId);
        return (rt != null && (!rt.isClosed() || rt.isFenced())) ? rt : null;
    }

    public static TaskThrottleRuntime resolve(com.tapdata.entity.task.context.DataProcessorContext dataProcessorContext) {
        com.tapdata.tm.commons.task.dto.TaskDto taskDto = dataProcessorContext != null ? dataProcessorContext.getTaskDto() : null;
        var taskOid = taskDto != null ? taskDto.getId() : null;
        String taskId = taskOid != null ? taskOid.toHexString() : null;
        return taskId == null ? null : getInstance().getActive(taskId);
    }

    public static String resolveEndpointId(
            com.tapdata.entity.task.context.DataProcessorContext dataProcessorContext,
            com.tapdata.tm.commons.dag.Node<?> node) {
        var conn = dataProcessorContext != null ? dataProcessorContext.getConnections() : null;
        var connId = conn != null ? conn.getId() : null;
        if (connId != null) {
            return String.valueOf(connId);
        }
        String nodeId = node != null ? node.getId() : null;
        return nodeId != null ? nodeId : "";
    }

    /**
     * Fences the current runtime in place without removing it from {@code activeRuntimes} and
     * without emitting a write-settled stop evidence. Any surviving node that resolves the runtime
     * will observe {@code isFenced() == true} and abort cleanly instead of falling back to
     * unthrottled writes.
     */
    public void fenceRuntime(String taskId, String reason) {
        if (taskId == null) {
            return;
        }
        TaskThrottleRuntime rt = activeRuntimes.get(taskId);
        if (rt != null) {
            rt.markFenced(reason);
        }
    }

    private TaskThrottleRuntime migratePlaceholderRuntime(
            TaskThrottleRuntime placeholder,
            TaskRunKey newRunKey,
            TaskThrottlePolicyDto policy,
            boolean protectedRun) {
        long initialSeq = allocateInitialSampleSeq(newRunKey.getTaskId(), newRunKey.getRunEpoch());
        TaskThrottleRuntime migrated = new TaskThrottleRuntime(newRunKey, agentMemoryPool, clock, protectedRun, initialSeq);
        migrated.setAgentId(agentId);
        migrated.updateCdcSampleInterval(cdcSampleRefreshIntervalSeconds, cdcSampleConfigVersion);
        Map<String, Set<String>> prevTopology = placeholder.getSourceToTargetsSnapshot();
        if (!prevTopology.isEmpty()) {
            migrated.registerTopology(prevTopology);
        }
        RunningTaskMeta meta = runningTasks.get(newRunKey.getTaskId());
        Map<String, Set<String>> metaTopology = meta != null ? meta.sourceToTargets() : null;
        if (metaTopology != null && !metaTopology.isEmpty()) {
            migrated.registerTopology(metaTopology);
        }
        if (policy != null) {
            TaskThrottleApplyReceipt receipt = migrated.applyPolicy(policy, agentId, null);
            pendingReceipts.offer(receipt);
        }
        placeholder.retirePlaceholderTo(migrated);
        activeRuntimes.put(newRunKey.getTaskId(), migrated);
        ThrottleAggregatorRegistry.register(newRunKey.getTaskId(), migrated.getAggregator());
        ThrottleAggregatorRegistry.unregister(newRunKey.getTaskId(), placeholder.getAggregator());
        return migrated;
    }

    public String getAgentPublicKeyBase64() {
        return agentPublicKeyBase64;
    }

    public TaskThrottleStopEvidenceDto signStopEvidence(TaskThrottleStopEvidenceDto evidence) {
        if (evidence == null) {
            return null;
        }
        String payload = AgentThrottleSignature.stopEvidencePayload(evidence);
        evidence.setAgentSignature(AgentThrottleSignature.sign(agentKeyPair.getPrivate(), payload));
        return evidence;
    }

    public TaskThrottleStopEvidenceDto closeRuntime(String taskId, boolean writesSettled, String note) {
        if (taskId == null) {
            return null;
        }
        TaskThrottleRuntime removed = activeRuntimes.remove(taskId);
        if (removed == null) {
            return null;
        }
        if (!removed.isFenced() && removed.hasPendingCriticalTelemetry()) {
            List<TaskThrottleTelemetrySample> finalTelemetry = removed.snapshotAndRollTelemetry();
            if (finalTelemetry != null && !finalTelemetry.isEmpty()) {
                requeueTelemetry(Map.of(taskId, finalTelemetry));
            }
        }
        ThrottleAggregatorRegistry.unregister(taskId, removed.getAggregator());
        TaskThrottleStopEvidenceDto evidence = signStopEvidence(
                removed.shutdownAndBuildStopEvidence(agentId, writesSettled, note));
        recordSampleSeqHighWater(taskId, removed.getRunKey().getRunEpoch(), removed.getAggregator().getCurrentSampleSeq());
        if (removed.isProtectedRun()) {
            pendingStopEvidences.offer(evidence);
        }
        return evidence;
    }

    private static final org.slf4j.Logger logger = org.slf4j.LoggerFactory.getLogger(TaskThrottleRuntimeRegistry.class);

    /**
     * Applies an incremental delta from TM:
     * 1. Updates agent-wide CDC sample interval when config version advances.
     * 2. Fences stale local runEpochs or applies policy hot-updates cleanly with receipts.
     * Advances {@code lastDeltaCursor} only after all directives apply without error.
     */
    public void applyDelta(AgentThrottleDeltaResponse delta) {
        if (delta == null) {
            return;
        }
        if (delta.getSampleConfigVersion() > this.cdcSampleConfigVersion
                && delta.getCdcSampleRefreshIntervalSeconds() >= ThrottleConstants.MIN_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS
                && delta.getCdcSampleRefreshIntervalSeconds() <= ThrottleConstants.MAX_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS) {
            this.cdcSampleConfigVersion = delta.getSampleConfigVersion();
            this.cdcSampleRefreshIntervalSeconds = delta.getCdcSampleRefreshIntervalSeconds();
            for (TaskThrottleRuntime runtime : activeRuntimes.values()) {
                runtime.updateCdcSampleInterval(cdcSampleRefreshIntervalSeconds, cdcSampleConfigVersion);
            }
        }
        boolean allApplied = true;
        if (delta.getDirectives() != null && !delta.getDirectives().isEmpty()) {
            for (AgentThrottleDeltaResponse.TaskDirective directive : delta.getDirectives()) {
                if (directive == null || directive.getTaskId() == null) {
                    continue;
                }
                try {
                    applySingleDirective(directive);
                } catch (RuntimeException ex) {
                    allApplied = false;
                    logger.warn("Failed to apply throttle delta directive for task {} (holding cursor at {}): {}",
                            directive.getTaskId(), this.lastDeltaCursor, ex.getMessage());
                }
            }
        }
        if (allApplied && delta.getCursor() > this.lastDeltaCursor) {
            this.lastDeltaCursor = delta.getCursor();
        }
    }

    private void applySingleDirective(AgentThrottleDeltaResponse.TaskDirective directive) {
        TaskThrottleRuntime runtime = activeRuntimes.get(directive.getTaskId());
        if (runtime == null || runtime.isClosed()) {
            TaskThrottlePolicyDto incomingPolicy = directive.getPolicy();
            if (!directive.isFenced()
                    && incomingPolicy != null
                    && (directive.isProtectedRun() || hasEnabledPhase(incomingPolicy))) {
                RunningTaskMeta meta = runningTasks.get(directive.getTaskId());
                if (meta != null) {
                    String tenantId = directive.getTenantId() != null ? directive.getTenantId() : meta.tenantId();
                    String taskKind = directive.getTaskKind() != null ? directive.getTaskKind() : meta.taskKind();
                    TaskThrottleRuntime opened = openRuntime(
                            new TaskRunKey(tenantId, taskKind, directive.getTaskId(), Math.max(0L, directive.getAuthorizedRunEpoch())),
                            incomingPolicy,
                            directive.isProtectedRun()
                    );
                    if (meta.sourceToTargets() != null && !meta.sourceToTargets().isEmpty()) {
                        opened.registerTopology(meta.sourceToTargets());
                    }
                }
            }
            return;
        }
        long localEpoch = runtime.getRunKey().getRunEpoch();
        long directiveEpoch = directive.getAuthorizedRunEpoch();
        if (localEpoch > 0L && directiveEpoch > 0L && directiveEpoch < localEpoch) {
            return;
        }
        if (!directive.isFenced()
                && localEpoch == 0L
                && directiveEpoch > 0L) {
            TaskRunKey currentKey = runtime.getRunKey();
            String tenantId = directive.getTenantId() != null ? directive.getTenantId() : currentKey.getTenantId();
            String taskKind = directive.getTaskKind() != null ? directive.getTaskKind() : currentKey.getTaskKind();
            TaskRunKey upgradedKey = new TaskRunKey(
                    tenantId,
                    taskKind,
                    directive.getTaskId(),
                    directiveEpoch
            );
            migratePlaceholderRuntime(runtime, upgradedKey, directive.getPolicy(), directive.isProtectedRun());
            return;
        }
        if (directive.isFenced()
                || (directiveEpoch > 0L && directiveEpoch != localEpoch)) {
            runtime.markFenced("TM directive fenced local runEpoch " + localEpoch
                    + " (authorizedRunEpoch=" + directiveEpoch + ")");
            return;
        }
        if (directive.isProtectedRun()) {
            runtime.setProtectedRun(true);
        }
        TaskThrottlePolicyDto directivePolicy = directive.getPolicy();
        if (directivePolicy != null) {
            if (directivePolicy.getDesiredVersion() > 0L
                    && directivePolicy.getDesiredVersion() <= runtime.getController().getAppliedVersion()) {
                return;
            }
            TaskThrottleApplyReceipt receipt = runtime.applyPolicy(directivePolicy, agentId, null);
            pendingReceipts.offer(receipt);
        }
    }

    private static boolean hasEnabledPhase(TaskThrottlePolicyDto policy) {
        var phases = policy != null ? policy.getPhases() : null;
        if (phases == null || phases.isEmpty()) {
            return false;
        }
        for (ThrottlePhaseLimit limit : phases.values()) {
            if (limit != null && limit.isEnabled()) {
                return true;
            }
        }
        return false;
    }

    public List<TaskThrottleApplyReceipt> drainPendingReceipts() {
        List<TaskThrottleApplyReceipt> list = new ArrayList<>();
        TaskThrottleApplyReceipt item;
        while ((item = pendingReceipts.poll()) != null) {
            list.add(item);
        }
        return list;
    }

    public void requeueReceipts(List<TaskThrottleApplyReceipt> receipts) {
        if (receipts == null || receipts.isEmpty()) {
            return;
        }
        for (TaskThrottleApplyReceipt receipt : receipts) {
            if (receipt == null) {
                continue;
            }
            if (pendingReceipts.size() >= MAX_PENDING_RECEIPTS) {
                break;
            }
            boolean duplicate = false;
            for (TaskThrottleApplyReceipt existing : pendingReceipts) {
                if (sameReceipt(existing, receipt)) {
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) {
                pendingReceipts.offer(receipt);
            }
        }
    }

    private static boolean sameReceipt(TaskThrottleApplyReceipt a, TaskThrottleApplyReceipt b) {
        if (a == b) {
            return true;
        }
        return java.util.Objects.equals(a.getTaskKey(), b.getTaskKey())
                && a.getRunEpoch() == b.getRunEpoch()
                && a.getPolicyVersion() == b.getPolicyVersion();
    }

    public List<TaskThrottleStopEvidenceDto> drainPendingStopEvidences() {
        List<TaskThrottleStopEvidenceDto> list = new ArrayList<>();
        TaskThrottleStopEvidenceDto item;
        while ((item = pendingStopEvidences.poll()) != null) {
            list.add(item);
        }
        return list;
    }

    public void requeueStopEvidence(TaskThrottleStopEvidenceDto evidence) {
        if (evidence == null) {
            return;
        }
        String ref = evidence.getEvidenceRef();
        String taskId = evidence.getTaskId();
        for (TaskThrottleStopEvidenceDto existing : pendingStopEvidences) {
            if (existing == evidence || (ref != null && ref.equals(existing.getEvidenceRef()))) {
                return;
            }
        }
        if (taskId != null && !taskId.isBlank()) {
            for (TaskThrottleStopEvidenceDto existing : pendingStopEvidences) {
                if (taskId.equals(existing.getTaskId()) && existing.getOldRunEpoch() > evidence.getOldRunEpoch()) {
                    return;
                }
            }
            // Keep only the latest stop evidence per taskId/runEpoch so stale ones cannot crowd the bounded queue.
            pendingStopEvidences.removeIf(item ->
                    taskId.equals(item.getTaskId()) && item.getOldRunEpoch() <= evidence.getOldRunEpoch());
        }
        while (pendingStopEvidences.size() >= MAX_PENDING_STOP_EVIDENCES) {
            if (pendingStopEvidences.poll() == null) {
                break;
            }
        }
        pendingStopEvidences.offer(evidence);
    }

    public void removeStopEvidence(TaskThrottleStopEvidenceDto evidence) {
        if (evidence == null) {
            return;
        }
        pendingStopEvidences.remove(evidence);
        String ref = evidence.getEvidenceRef();
        if (ref != null) {
            pendingStopEvidences.removeIf(item -> ref.equals(item.getEvidenceRef()));
        }
    }

    public void requeueTelemetry(Map<String, List<TaskThrottleTelemetrySample>> failedTelemetry) {
        if (failedTelemetry == null || failedTelemetry.isEmpty()) {
            return;
        }
        synchronized (telemetryQueueLock) {
            for (Map.Entry<String, List<TaskThrottleTelemetrySample>> entry : failedTelemetry.entrySet()) {
                String taskId = entry.getKey();
                List<TaskThrottleTelemetrySample> samples = entry.getValue();
                if (taskId == null || taskId.isBlank() || samples == null || samples.isEmpty()) {
                    continue;
                }
                ArrayDeque<TaskThrottleTelemetrySample> queue = pendingTelemetryByTask.get(taskId);
                if (queue == null) {
                    if (pendingTelemetryByTask.size() >= MAX_PENDING_TELEMETRY_TASKS) {
                        continue;
                    }
                    queue = new ArrayDeque<>();
                    pendingTelemetryByTask.put(taskId, queue);
                }
                mergeTelemetrySamplesLocked(queue, samples);
                if (queue.isEmpty()) {
                    pendingTelemetryByTask.remove(taskId);
                }
            }
        }
    }

    public Map<String, List<TaskThrottleTelemetrySample>> snapshotTelemetryAll() {
        Map<String, ArrayDeque<TaskThrottleTelemetrySample>> merged = new LinkedHashMap<>();
        synchronized (telemetryQueueLock) {
            for (Map.Entry<String, ArrayDeque<TaskThrottleTelemetrySample>> entry : pendingTelemetryByTask.entrySet()) {
                if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                    merged.put(entry.getKey(), new ArrayDeque<>(entry.getValue()));
                }
            }
            pendingTelemetryByTask.clear();
        }
        for (Map.Entry<String, TaskThrottleRuntime> entry : activeRuntimes.entrySet()) {
            TaskThrottleRuntime rt = entry.getValue();
            if (!rt.isClosed()) {
                List<TaskThrottleTelemetrySample> samples = rt.snapshotAndRollTelemetry();
                if (!samples.isEmpty()) {
                    ArrayDeque<TaskThrottleTelemetrySample> queue = merged.computeIfAbsent(entry.getKey(), k -> new ArrayDeque<>());
                    mergeTelemetrySamplesLocked(queue, samples);
                }
            }
        }
        Map<String, List<TaskThrottleTelemetrySample>> result = new LinkedHashMap<>(merged.size());
        for (Map.Entry<String, ArrayDeque<TaskThrottleTelemetrySample>> entry : merged.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                result.put(entry.getKey(), new ArrayList<>(entry.getValue()));
            }
        }
        return result;
    }

    private static void mergeTelemetrySamplesLocked(
            ArrayDeque<TaskThrottleTelemetrySample> queue,
            List<TaskThrottleTelemetrySample> incoming) {
        for (TaskThrottleTelemetrySample sample : incoming) {
            if (sample == null) {
                continue;
            }
            queue.removeIf(existing -> sameTelemetrySample(existing, sample));
            while (queue.size() >= MAX_PENDING_TELEMETRY_SAMPLES_PER_TASK) {
                queue.pollFirst();
            }
            queue.offerLast(sample);
        }
    }

    private static boolean sameTelemetrySample(TaskThrottleTelemetrySample a, TaskThrottleTelemetrySample b) {
        if (a == b) {
            return true;
        }
        return a.getRunEpoch() == b.getRunEpoch()
                && a.getSampleSeq() == b.getSampleSeq()
                && a.getPhase() == b.getPhase()
                && a.getDirection() == b.getDirection();
    }

    public AgentThrottleCapabilities buildCapabilities() {
        long reportedAt = Math.max(1L, clock.currentTimeMillis());
        String regSig = AgentThrottleSignature.sign(
                agentKeyPair.getPrivate(),
                AgentThrottleSignature.capabilityPayload(agentId, reportedAt, agentPublicKeyBase64));
        return AgentThrottleCapabilities.builder()
                .schemaVersion(1)
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .supportedPaths(Set.of("pdk-direct", "pdk-partition", "pdk-share-cdc"))
                .supportedDimensions(EnumSet.of(ThrottleDimension.BYTES, ThrottleDimension.QPS))
                .cdcSampleConfigVersion(cdcSampleConfigVersion)
                .cdcSampleRefreshIntervalSeconds(cdcSampleRefreshIntervalSeconds)
                .reportedAt(reportedAt)
                .publicKey(agentPublicKeyBase64)
                .registrationSignature(regSig)
                .build();
    }
}
