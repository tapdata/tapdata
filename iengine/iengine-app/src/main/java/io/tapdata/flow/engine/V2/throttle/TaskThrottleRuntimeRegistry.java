package io.tapdata.flow.engine.V2.throttle;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest;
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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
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

    private static final ObjectMapper PERSIST_MAPPER = new ObjectMapper();
    private static final TypeReference<List<TaskThrottleStopEvidenceDto>> STOP_EVIDENCE_LIST_TYPE = new TypeReference<>() {
    };
    private static final String IDENTITY_FILE_NAME = "agent-identity.properties";
    private static final String PENDING_STOP_EVIDENCE_FILE_NAME = "pending-stop-evidences.json";

    private record KeyIdentityState(
            KeyPair keyPair,
            String publicKeyBase64,
            String previousPublicKeyBase64,
            String pendingRotationSignature) {
        static KeyIdentityState fresh() {
            KeyPair kp = AgentThrottleSignature.generateKeyPair();
            return new KeyIdentityState(kp, AgentThrottleSignature.encodePublicKey(kp.getPublic()), null, null);
        }
    }

    private final MonotonicClock clock;
    private final AgentMemoryBudgetPool agentMemoryPool;
    private final String processSessionId = java.util.UUID.randomUUID().toString();
    private final AtomicReference<KeyIdentityState> identityState = new AtomicReference<>(KeyIdentityState.fresh());
    private final AtomicReference<Path> persistenceDir = new AtomicReference<>();
    private final Object persistenceLock = new Object();
    private final ConcurrentHashMap<String, TaskThrottleRuntime> activeRuntimes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RunningTaskMeta> runningTasks = new ConcurrentHashMap<>();
    private final Set<String> stoppingTaskIds = ConcurrentHashMap.newKeySet();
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
    public static final int MAX_TRACKED_TASK_EPOCH_SEQS = 4_096;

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
        stoppingTaskIds.clear();
        maxSampleSeqByTaskEpoch.clear();
        pendingReceipts.clear();
        pendingStopEvidences.clear();
        synchronized (telemetryQueueLock) {
            pendingTelemetryByTask.clear();
        }
        persistenceDir.set(null);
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
        stoppingTaskIds.remove(normalizedTaskId);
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

    public Map<String, Set<String>> getRunningTaskTopology(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            return java.util.Collections.emptyMap();
        }
        RunningTaskMeta meta = runningTasks.get(taskId.trim());
        if (meta == null || meta.sourceToTargets() == null || meta.sourceToTargets().isEmpty()) {
            return java.util.Collections.emptyMap();
        }
        return meta.sourceToTargets();
    }

    public void markTaskStopping(String taskId) {
        if (taskId != null && !taskId.isBlank()) {
            stoppingTaskIds.add(taskId.trim());
        }
    }

    public void clearTaskStopping(String taskId) {
        if (taskId != null && !taskId.isBlank()) {
            stoppingTaskIds.remove(taskId.trim());
        }
    }

    public boolean isTaskStopping(String taskId) {
        return taskId != null && !taskId.isBlank() && stoppingTaskIds.contains(taskId.trim());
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
        stoppingTaskIds.remove(taskId);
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
        evictInactiveSampleSeqEntriesIfOverCap();
        return chosen;
    }

    private void recordSampleSeqHighWater(String taskId, long runEpoch, long seq) {
        if (taskId == null || seq <= 0L) {
            return;
        }
        maxSampleSeqByTaskEpoch.merge(taskEpochSeqKey(taskId, runEpoch), seq, Math::max);
        evictInactiveSampleSeqEntriesIfOverCap();
    }

    public void clearSampleSeqEntriesForTask(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            return;
        }
        String prefix = taskId.trim() + ":";
        maxSampleSeqByTaskEpoch.keySet().removeIf(k -> k.startsWith(prefix));
    }

    private void evictInactiveSampleSeqEntriesIfOverCap() {
        if (maxSampleSeqByTaskEpoch.size() <= MAX_TRACKED_TASK_EPOCH_SEQS) {
            return;
        }
        maxSampleSeqByTaskEpoch.keySet().removeIf(k -> {
            int sep = k.lastIndexOf(':');
            if (sep <= 0) {
                return true;
            }
            String tid = k.substring(0, sep);
            return !activeRuntimes.containsKey(tid) && !runningTasks.containsKey(tid);
        });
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
        migrated.advanceBatchSeqAtLeast(placeholder.currentBatchSeq());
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
        placeholder.copyCompletedFullStageStateTo(migrated);
        placeholder.retirePlaceholderTo(migrated);
        activeRuntimes.put(newRunKey.getTaskId(), migrated);
        ThrottleAggregatorRegistry.register(newRunKey.getTaskId(), migrated.getAggregator());
        ThrottleAggregatorRegistry.unregister(newRunKey.getTaskId(), placeholder.getAggregator());
        return migrated;
    }

    public MonotonicClock getClock() {
        return clock;
    }

    public String getAgentPublicKeyBase64() {
        return identityState.get().publicKeyBase64();
    }

    public String getProcessSessionId() {
        return processSessionId;
    }

    public List<String> getActiveTaskIds() {
        return new ArrayList<>(activeRuntimes.keySet());
    }

    /**
     * Binds local state persistence under {@code <workDir>/.tapdata-throttle/<agentId>/}:
     * reuses persisted Ed25519 identity across JVM restarts (preventing key-mismatch lockouts when
     * {@code singletonLock} is static) and reloads any offline graceful stop evidences queued before exit.
     */
    public void configurePersistence(String configuredAgentId, Path workDir) {
        if (configuredAgentId != null && !configuredAgentId.isBlank()) {
            this.agentId = configuredAgentId.trim();
        }
        if (workDir == null) {
            return;
        }
        Path stateDir = workDir.resolve(".tapdata-throttle").resolve(sanitizePathSegment(this.agentId));
        synchronized (persistenceLock) {
            try {
                Files.createDirectories(stateDir);
                persistenceDir.set(stateDir);
                loadOrPersistIdentityLocked(stateDir);
                loadPersistedStopEvidencesLocked(stateDir);
            } catch (IOException | RuntimeException ex) {
                logger.warn("Failed to initialize throttle local persistence at {}: {}", stateDir, ex.getMessage());
            }
        }
    }

    /**
     * Explicitly rotates the Agent's Ed25519 key pair, signing the key-rotation payload with the previous
     * private key so TM accepts the replacement while {@code singletonLock} remains active.
     */
    public String rotateKeyPair() {
        synchronized (persistenceLock) {
            KeyIdentityState prev = identityState.get();
            KeyPair nextKp = AgentThrottleSignature.generateKeyPair();
            String nextPub = AgentThrottleSignature.encodePublicKey(nextKp.getPublic());
            String rotSig = AgentThrottleSignature.sign(
                    prev.keyPair().getPrivate(),
                    AgentThrottleSignature.keyRotationPayload(this.agentId, prev.publicKeyBase64(), nextPub));
            KeyIdentityState rotated = new KeyIdentityState(nextKp, nextPub, prev.publicKeyBase64(), rotSig);
            identityState.set(rotated);
            Path dir = persistenceDir.get();
            if (dir != null) {
                persistIdentityLocked(dir, rotated);
            }
            return nextPub;
        }
    }

    public void acknowledgeCapabilitiesRegistered(String registeredPublicKey) {
        if (registeredPublicKey == null || registeredPublicKey.isBlank()) {
            return;
        }
        synchronized (persistenceLock) {
            KeyIdentityState cur = identityState.get();
            if (registeredPublicKey.equals(cur.publicKeyBase64()) && cur.pendingRotationSignature() != null) {
                KeyIdentityState settled = new KeyIdentityState(cur.keyPair(), cur.publicKeyBase64(), null, null);
                identityState.set(settled);
                Path dir = persistenceDir.get();
                if (dir != null) {
                    persistIdentityLocked(dir, settled);
                }
            }
        }
    }

    public static final long DEFAULT_WRITER_SETTLE_TIMEOUT_MILLIS = 5_000L;

    /**
     * Gracefully drains and closes all active runtimes on JVM/Spring shutdown, queuing signed
     * {@code AGENT_GRACEFUL_STOP} evidences and persisting them to disk if configured.
     */
    public List<TaskThrottleStopEvidenceDto> shutdownAllActiveRuntimes(long settleTimeoutMillis, String note) {
        List<TaskThrottleStopEvidenceDto> generated = new ArrayList<>();
        String effectiveNote = (note == null || note.isBlank()) ? "Agent graceful shutdown" : note;
        for (String taskId : new ArrayList<>(activeRuntimes.keySet())) {
            TaskThrottleRuntime runtime = activeRuntimes.get(taskId);
            if (runtime == null) {
                continue;
            }
            unregisterRunningTask(taskId);
            TaskThrottleStopEvidenceDto ev = closeRuntime(taskId, true, settleTimeoutMillis, effectiveNote);
            if (ev != null && runtime.isProtectedRun()) {
                generated.add(ev);
            }
        }
        persistPendingStopEvidences();
        return generated;
    }

    public TaskThrottleStopEvidenceDto signStopEvidence(TaskThrottleStopEvidenceDto evidence) {
        if (evidence == null) {
            return null;
        }
        String payload = AgentThrottleSignature.stopEvidencePayload(evidence);
        evidence.setAgentSignature(AgentThrottleSignature.sign(identityState.get().keyPair().getPrivate(), payload));
        return evidence;
    }

    public TaskThrottleStopEvidenceDto closeRuntime(String taskId, boolean writesSettled, String note) {
        return closeRuntime(taskId, writesSettled, DEFAULT_WRITER_SETTLE_TIMEOUT_MILLIS, note);
    }

    public TaskThrottleStopEvidenceDto closeRuntime(
            String taskId,
            boolean writesSettled,
            long settleTimeoutMillis,
            String note) {
        if (taskId == null) {
            return null;
        }
        TaskThrottleRuntime removed = activeRuntimes.remove(taskId);
        if (removed == null) {
            return null;
        }
        boolean protectedRun = removed.isProtectedRun();
        boolean effectiveSettled = writesSettled;
        String effectiveNote = note;
        if (protectedRun) {
            long clampedTimeout = Math.max(0L, settleTimeoutMillis);
            effectiveSettled = writesSettled && removed.awaitActiveWritersSettled(clampedTimeout);
            if (writesSettled && !effectiveSettled) {
                effectiveNote = (note == null || note.isBlank())
                        ? "Active target writes did not settle within " + clampedTimeout + "ms"
                        : note + " (active target writes did not settle within " + clampedTimeout + "ms)";
            }
        }
        if (!removed.isFenced() && removed.hasPendingCriticalTelemetry()) {
            List<TaskThrottleTelemetrySample> finalTelemetry = removed.snapshotAndRollTelemetry();
            if (finalTelemetry != null && !finalTelemetry.isEmpty()) {
                requeueTelemetry(Map.of(taskId, finalTelemetry));
            }
        }
        ThrottleAggregatorRegistry.unregister(taskId, removed.getAggregator());
        TaskThrottleStopEvidenceDto rawEvidence = removed.shutdownAndBuildStopEvidence(agentId, effectiveSettled, effectiveNote);
        recordSampleSeqHighWater(taskId, removed.getRunKey().getRunEpoch(), removed.getAggregator().getCurrentSampleSeq());
        if (!protectedRun) {
            return null;
        }
        TaskThrottleStopEvidenceDto evidence = signStopEvidence(rawEvidence);
        requeueStopEvidence(evidence);
        return evidence;
    }

    private static final org.slf4j.Logger logger = org.slf4j.LoggerFactory.getLogger(TaskThrottleRuntimeRegistry.class);

    /**
     * Applies an incremental or full-reconcile delta from TM:
     * 1. Updates agent-wide CDC sample interval when config version advances.
     * 2. Fences stale local runEpochs or applies policy hot-updates cleanly with receipts.
     * 3. On a clean {@code fullSync} response, fences any protected local runtime ({@code runEpoch > 0})
     *    created strictly before {@code pullStartedMonoNanos} that is absent from TM's active directives
     *    (covering multi-hop handoffs A->B->C where {@code previousAgentId} was overwritten).
     * Advances {@code lastDeltaCursor} only after all directives apply without error.
     */
    public void applyDelta(AgentThrottleDeltaResponse delta) {
        applyDelta(delta, Long.MAX_VALUE);
    }

    public void applyDelta(AgentThrottleDeltaResponse delta, long pullStartedMonoNanos) {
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
        List<AgentThrottleDeltaResponse.TaskDirective> directives = delta.getDirectives();
        Set<String> activeTaskIdsInFullSync = delta.isFullSync() && directives != null ? new HashSet<>() : null;
        if (directives != null && !directives.isEmpty()) {
            for (AgentThrottleDeltaResponse.TaskDirective directive : directives) {
                if (directive == null || directive.getTaskId() == null) {
                    continue;
                }
                if (activeTaskIdsInFullSync != null && !directive.isFenced()) {
                    activeTaskIdsInFullSync.add(directive.getTaskId());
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
        if (allApplied && activeTaskIdsInFullSync != null) {
            reconcileMissingProtectedRuntimesOnFullSync(activeTaskIdsInFullSync, pullStartedMonoNanos);
        }
        if (allApplied && delta.getCursor() > this.lastDeltaCursor) {
            this.lastDeltaCursor = delta.getCursor();
        }
    }

    private void reconcileMissingProtectedRuntimesOnFullSync(Set<String> activeTaskIds, long pullStartedMonoNanos) {
        for (Map.Entry<String, TaskThrottleRuntime> entry : activeRuntimes.entrySet()) {
            String taskId = entry.getKey();
            TaskThrottleRuntime runtime = entry.getValue();
            if (runtime == null || runtime.isClosed() || runtime.isFenced()) {
                continue;
            }
            long localEpoch = runtime.getRunKey().getRunEpoch();
            if (!runtime.isProtectedRun() || localEpoch <= 0L) {
                continue;
            }
            if (runtime.getCreatedMonoNanos() >= pullStartedMonoNanos) {
                continue;
            }
            if (!activeTaskIds.contains(taskId)) {
                runtime.markFenced("Full-sync reconciliation fenced orphaned local runEpoch "
                        + localEpoch + " (no longer assigned to agent " + agentId + ")");
                clearSampleSeqEntriesForTask(taskId);
            }
        }
    }

    private void applySingleDirective(AgentThrottleDeltaResponse.TaskDirective directive) {
        TaskThrottleRuntime runtime = activeRuntimes.get(directive.getTaskId());
        if (runtime == null || runtime.isClosed()) {
            if (directive.isFenced()) {
                clearSampleSeqEntriesForTask(directive.getTaskId());
                return;
            }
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
        if (localEpoch == 0L) {
            if (directive.isFenced() && !runtime.isProtectedRun()) {
                clearSampleSeqEntriesForTask(directive.getTaskId());
                return;
            }
            if (!directive.isFenced() && directiveEpoch > 0L) {
                if (!runtime.isProtectedRun()
                        && !directive.isProtectedRun()
                        && !hasEnabledPhase(directive.getPolicy())) {
                    return;
                }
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
        }
        if (directive.isFenced()
                || (directiveEpoch > 0L && directiveEpoch != localEpoch)) {
            runtime.markFenced("TM directive fenced local runEpoch " + localEpoch
                    + " (authorizedRunEpoch=" + directiveEpoch + ")");
            if (directive.isFenced()) {
                clearSampleSeqEntriesForTask(directive.getTaskId());
            }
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

    public List<TaskThrottleStopEvidenceDto> snapshotPendingStopEvidences() {
        return new ArrayList<>(pendingStopEvidences);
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
        requeueStopEvidenceInMemory(evidence);
        persistPendingStopEvidences();
    }

    private void requeueStopEvidenceInMemory(TaskThrottleStopEvidenceDto evidence) {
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
        persistPendingStopEvidences();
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
        KeyIdentityState keyState = identityState.get();
        String regSig = AgentThrottleSignature.sign(
                keyState.keyPair().getPrivate(),
                AgentThrottleSignature.capabilityPayload(
                        agentId, reportedAt, keyState.publicKeyBase64(), processSessionId));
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
                .publicKey(keyState.publicKeyBase64())
                .processSessionId(processSessionId)
                .registrationSignature(regSig)
                .previousKeyRotationSignature(keyState.pendingRotationSignature())
                .build();
    }

    public AgentThrottleResumeAuthorizeRequest buildResumeAuthorizeRequest(
            String taskId,
            long expectedRunEpoch,
            String singletonLock) {
        long requestedAt = Math.max(1L, clock.currentTimeMillis());
        KeyIdentityState keyState = identityState.get();
        String payload = AgentThrottleSignature.resumeAuthorizePayload(
                agentId, taskId, expectedRunEpoch, singletonLock, processSessionId, requestedAt);
        String sig = AgentThrottleSignature.sign(keyState.keyPair().getPrivate(), payload);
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

    public void persistPendingStopEvidences() {
        Path dir = persistenceDir.get();
        if (dir == null) {
            return;
        }
        synchronized (persistenceLock) {
            Path currentDir = persistenceDir.get();
            if (currentDir == null) {
                return;
            }
            Path target = currentDir.resolve(PENDING_STOP_EVIDENCE_FILE_NAME);
            List<TaskThrottleStopEvidenceDto> snapshot = new ArrayList<>(pendingStopEvidences);
            try {
                if (snapshot.isEmpty()) {
                    Files.deleteIfExists(target);
                    return;
                }
                Files.createDirectories(currentDir);
                Path tmp = currentDir.resolve(PENDING_STOP_EVIDENCE_FILE_NAME + ".tmp");
                byte[] bytes = PERSIST_MAPPER.writeValueAsBytes(snapshot);
                Files.write(tmp, bytes);
                restrictOwnerOnlyPermissions(tmp);
                atomicMoveWithFallback(tmp, target);
            } catch (IOException | RuntimeException ex) {
                logger.warn("Failed to persist pending throttle stop evidences to {}: {}", target, ex.getMessage());
            }
        }
    }

    private void loadOrPersistIdentityLocked(Path stateDir) throws IOException {
        Path idFile = stateDir.resolve(IDENTITY_FILE_NAME);
        if (Files.isRegularFile(idFile)) {
            Properties props = new Properties();
            try (InputStream in = Files.newInputStream(idFile)) {
                props.load(in);
            }
            String pub = props.getProperty("publicKey");
            String priv = props.getProperty("privateKey");
            KeyPair restored = AgentThrottleSignature.restoreKeyPair(pub, priv);
            if (restored != null) {
                String prevPub = blankToNull(props.getProperty("previousPublicKey"));
                String rotSig = blankToNull(props.getProperty("pendingRotationSignature"));
                identityState.set(new KeyIdentityState(
                        restored,
                        AgentThrottleSignature.encodePublicKey(restored.getPublic()),
                        prevPub,
                        rotSig));
                return;
            }
            logger.warn("Corrupted throttle agent identity file at {}, regenerating new key pair", idFile);
        }
        persistIdentityLocked(stateDir, identityState.get());
    }

    private void persistIdentityLocked(Path stateDir, KeyIdentityState state) {
        Path target = stateDir.resolve(IDENTITY_FILE_NAME);
        try {
            Files.createDirectories(stateDir);
            Properties props = new Properties();
            props.setProperty("publicKey", state.publicKeyBase64());
            props.setProperty("privateKey", AgentThrottleSignature.encodePrivateKey(state.keyPair().getPrivate()));
            if (state.previousPublicKeyBase64() != null) {
                props.setProperty("previousPublicKey", state.previousPublicKeyBase64());
            }
            if (state.pendingRotationSignature() != null) {
                props.setProperty("pendingRotationSignature", state.pendingRotationSignature());
            }
            Path tmp = stateDir.resolve(IDENTITY_FILE_NAME + ".tmp");
            try (OutputStream out = Files.newOutputStream(tmp)) {
                props.store(out, "TapData Agent Throttle Ed25519 Identity");
            }
            restrictOwnerOnlyPermissions(tmp);
            atomicMoveWithFallback(tmp, target);
        } catch (IOException | RuntimeException ex) {
            logger.warn("Failed to persist throttle agent identity to {}: {}", target, ex.getMessage());
        }
    }

    private void loadPersistedStopEvidencesLocked(Path stateDir) {
        Path file = stateDir.resolve(PENDING_STOP_EVIDENCE_FILE_NAME);
        if (!Files.isRegularFile(file)) {
            return;
        }
        try {
            List<TaskThrottleStopEvidenceDto> loaded = PERSIST_MAPPER.readValue(file.toFile(), STOP_EVIDENCE_LIST_TYPE);
            if (loaded != null) {
                for (TaskThrottleStopEvidenceDto ev : loaded) {
                    if (ev != null) {
                        requeueStopEvidenceInMemory(ev);
                    }
                }
            }
        } catch (IOException | RuntimeException ex) {
            logger.warn("Failed to load persisted throttle stop evidences from {}: {}", file, ex.getMessage());
        }
    }

    private static void restrictOwnerOnlyPermissions(Path path) {
        try {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException | IOException ignored) {
            // Non-POSIX filesystem (e.g., Windows)
        }
    }

    private static void atomicMoveWithFallback(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static String sanitizePathSegment(String raw) {
        if (raw == null || raw.isBlank()) {
            return "unknown-agent";
        }
        return raw.trim().replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    private static String blankToNull(String val) {
        return (val == null || val.isBlank()) ? null : val.trim();
    }
}
