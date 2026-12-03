package io.tapdata.flow.engine.V2.throttle;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleDeltaResponse;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeRequest;
import com.tapdata.tm.commons.throttle.AgentThrottleResumeAuthorizeResponse;
import com.tapdata.tm.commons.throttle.TaskThrottleApplyReceipt;
import com.tapdata.tm.commons.throttle.TaskThrottleStopEvidenceDto;
import com.tapdata.tm.commons.throttle.TaskThrottleTelemetrySample;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Control-plane synchronization client between Agent {@link TaskThrottleRuntimeRegistry} and TM:
 * - registers Agent metering/throttling capabilities,
 * - pulls incremental policy/runEpoch/sample-config deltas every 5 seconds,
 * - uploads apply receipts, 5s telemetry windows, and graceful stop evidences.
 * Control-plane transient failures never interrupt already-authorized running tasks.
 */
@Component
public class AgentThrottleSyncClient {

    private static final Logger logger = LoggerFactory.getLogger(AgentThrottleSyncClient.class);

    public static final String RESOURCE_CAPABILITIES = "agent-throttle/capabilities";
    public static final String RESOURCE_DELTA = "agent-throttle/delta";
    public static final String RESOURCE_RECEIPTS = "agent-throttle/receipts";
    public static final String RESOURCE_TELEMETRY = "agent-throttle/telemetry";
    public static final String RESOURCE_STOP_EVIDENCE = "agent-throttle/stop-evidence";
    public static final String RESOURCE_RESUME_AUTHORIZE = "agent-throttle/resume-authorize";
    public static final long CAPABILITY_REFRESH_INTERVAL_MS = 60_000L;
    public static final int MAX_STOP_EVIDENCE_RETRIES = 5;
    private static final String UNKNOWN_AGENT_ID = "unknown-agent";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {
    };

    @Autowired(required = false)
    private ClientMongoOperator clientMongoOperator;
    @Autowired(required = false)
    private TaskThrottleRuntimeRegistry registry = TaskThrottleRuntimeRegistry.getInstance();
    private final ConcurrentHashMap<String, AtomicInteger> stopEvidenceFailures = new ConcurrentHashMap<>();
    private volatile long lastCapabilityRegisteredAtMs = 0L;

    public AgentThrottleSyncClient() {
    }

    public AgentThrottleSyncClient(
            ClientMongoOperator clientMongoOperator,
            TaskThrottleRuntimeRegistry registry) {
        this.clientMongoOperator = clientMongoOperator;
        this.registry = registry != null ? registry : TaskThrottleRuntimeRegistry.getInstance();
    }

    @Scheduled(fixedDelay = 5000L, initialDelay = 3000L)
    public void scheduledSyncCycle() {
        ensureCapabilitiesRegistered(false);
        pullDeltaAndApply();
        flushPendingReceipts();
        flushTelemetrySamples();
        flushPendingStopEvidences();
    }

    public boolean ensureCapabilitiesRegistered(boolean force) {
        if (!hasValidAgentId()) {
            return false;
        }
        long now = System.currentTimeMillis();
        if (!force && lastCapabilityRegisteredAtMs > 0L && (now - lastCapabilityRegisteredAtMs) < CAPABILITY_REFRESH_INTERVAL_MS) {
            return true;
        }
        return registerCapabilities();
    }

    public boolean registerCapabilities() {
        return tryRegisterCapabilities() == null;
    }

    private Throwable tryRegisterCapabilities() {
        if (!hasValidAgentId()) {
            return new IllegalStateException("Agent control-plane client not yet initialized");
        }
        try {
            AgentThrottleCapabilities capabilities = registry.buildCapabilities();
            Map<String, Object> payload = OBJECT_MAPPER.convertValue(capabilities, MAP_TYPE);
            clientMongoOperator.postOne(payload, RESOURCE_CAPABILITIES, Object.class);
            registry.acknowledgeCapabilitiesRegistered(capabilities.getPublicKey());
            lastCapabilityRegisteredAtMs = System.currentTimeMillis();
            return null;
        } catch (Exception e) {
            logger.warn("Register agent throttle capabilities failed: {}", e.getMessage());
            return e;
        }
    }

    private boolean hasValidAgentId() {
        if (clientMongoOperator == null || registry == null) {
            return false;
        }
        String agentId = registry.getAgentId();
        return agentId != null && !agentId.isBlank() && !UNKNOWN_AGENT_ID.equals(agentId);
    }

    private static final long FULL_SYNC_RECONCILE_INTERVAL_MS = 30_000L;
    private volatile long lastFullSyncAtMs = 0L;

    public boolean pullDeltaAndApply() {
        if (clientMongoOperator == null) {
            return false;
        }
        try {
            long nowMs = System.currentTimeMillis();
            boolean fullReconcile = lastFullSyncAtMs <= 0L
                    || (nowMs - lastFullSyncAtMs) >= FULL_SYNC_RECONCILE_INTERVAL_MS;
            Map<String, Object> params = new HashMap<>(4);
            params.put("agentId", registry.getAgentId());
            params.put("cursor", fullReconcile ? 0L : registry.getLastDeltaCursor());
            long pullStartedMonoNanos = registry.getClock().nanoTime();
            long beforeSampleVer = registry.getCdcSampleConfigVersion();
            AgentThrottleDeltaResponse delta = clientMongoOperator.findOne(params, RESOURCE_DELTA, AgentThrottleDeltaResponse.class);
            if (delta != null) {
                registry.applyDelta(delta, pullStartedMonoNanos);
                if (fullReconcile) {
                    lastFullSyncAtMs = nowMs;
                }
                if (registry.getCdcSampleConfigVersion() != beforeSampleVer) {
                    ensureCapabilitiesRegistered(true);
                }
            }
            return true;
        } catch (Exception e) {
            logger.warn("Pull agent throttle delta failed (keeping last applied snapshot): {}", e.getMessage());
            return false;
        }
    }

    public boolean flushPendingReceipts() {
        if (clientMongoOperator == null) {
            return false;
        }
        List<TaskThrottleApplyReceipt> receipts = registry.drainPendingReceipts();
        if (receipts.isEmpty()) {
            return true;
        }
        try {
            Map<String, Object> payload = new HashMap<>(4);
            payload.put("agentId", registry.getAgentId());
            payload.put("receipts", OBJECT_MAPPER.convertValue(receipts, Object.class));
            clientMongoOperator.postOne(payload, RESOURCE_RECEIPTS, Object.class);
            return true;
        } catch (Exception e) {
            if (isNonRetryableTelemetryError(e)) {
                logger.warn("Dropping permanently rejected throttle apply receipts ({} items): {}",
                        receipts.size(), e.getMessage());
                return false;
            }
            registry.requeueReceipts(receipts);
            logger.warn("Upload throttle apply receipts failed (requeued {} items): {}", receipts.size(), e.getMessage());
            return false;
        }
    }

    public boolean flushTelemetrySamples() {
        if (clientMongoOperator == null) {
            return false;
        }
        Map<String, List<TaskThrottleTelemetrySample>> telemetry = registry.snapshotTelemetryAll();
        if (telemetry.isEmpty()) {
            return true;
        }
        try {
            Map<String, Object> payload = new HashMap<>(4);
            payload.put("agentId", registry.getAgentId());
            payload.put("samplesByTask", OBJECT_MAPPER.convertValue(telemetry, Object.class));
            clientMongoOperator.postOne(payload, RESOURCE_TELEMETRY, Object.class);
            return true;
        } catch (Exception e) {
            if (isNonRetryableTelemetryError(e)) {
                logger.warn("Dropping permanently rejected throttle telemetry batch ({} tasks): {}",
                        telemetry.size(), e.getMessage());
                return false;
            }
            registry.requeueTelemetry(telemetry);
            logger.warn("Upload throttle telemetry samples failed (requeued {} tasks): {}", telemetry.size(), e.getMessage());
            return false;
        }
    }

    private static boolean isNonRetryableTelemetryError(Throwable error) {
        Throwable cur = error;
        for (int depth = 0; cur != null && depth < 8; depth++, cur = cur.getCause()) {
            String msg = cur.getMessage();
            if (msg != null && (msg.contains("NotAuthorized")
                    || msg.contains(ThrottleConstants.ERR_STALE_RUN_EPOCH))) {
                return true;
            }
        }
        return false;
    }

    public boolean reportStopEvidence(TaskThrottleStopEvidenceDto evidence) {
        if (evidence == null) {
            return true;
        }
        if (clientMongoOperator == null) {
            registry.requeueStopEvidence(evidence);
            return false;
        }
        String key = stopEvidenceKey(evidence);
        try {
            Map<String, Object> payload = OBJECT_MAPPER.convertValue(evidence, MAP_TYPE);
            clientMongoOperator.postOne(payload, RESOURCE_STOP_EVIDENCE, Object.class);
            stopEvidenceFailures.remove(key);
            registry.removeStopEvidence(evidence);
            return true;
        } catch (Exception e) {
            int failures = stopEvidenceFailures.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();
            if (isNonRetryableStopEvidenceError(e)) {
                logger.warn("Dropping permanently rejected throttle stop evidence for task {} (failures={}): {}",
                        evidence.getTaskId(), failures, e.getMessage());
                stopEvidenceFailures.remove(key);
                registry.removeStopEvidence(evidence);
                return false;
            }
            if (failures <= MAX_STOP_EVIDENCE_RETRIES || failures % MAX_STOP_EVIDENCE_RETRIES == 0) {
                logger.warn("Report throttle stop evidence failed for task {} (attempt {}, keeping in retry queue): {}",
                        evidence.getTaskId(), failures, e.getMessage());
            }
            registry.requeueStopEvidence(evidence);
            return false;
        }
    }

    private static String stopEvidenceKey(TaskThrottleStopEvidenceDto evidence) {
        String ref = evidence.getEvidenceRef();
        if (ref != null && !ref.isBlank()) {
            return ref;
        }
        return String.valueOf(evidence.getTaskId()) + ":" + evidence.getOldRunEpoch();
    }

    private static boolean isNonRetryableStopEvidenceError(Throwable error) {
        Throwable cur = error;
        for (int depth = 0; cur != null && depth < 8; depth++, cur = cur.getCause()) {
            String msg = cur.getMessage();
            if (msg != null && (msg.contains(ThrottleConstants.ERR_STALE_RUN_EPOCH)
                    || msg.contains(ThrottleConstants.ERR_STOP_EVIDENCE_REQUIRED)
                    || msg.contains(ThrottleConstants.ERR_STOP_EVIDENCE_UNAUTHORIZED)
                    || msg.contains("NotAuthorized")
                    || msg.contains("No protected throttle run"))) {
                return true;
            }
        }
        return false;
    }

    public void flushPendingStopEvidences() {
        if (clientMongoOperator == null || registry == null) {
            return;
        }
        List<TaskThrottleStopEvidenceDto> list = registry.snapshotPendingStopEvidences();
        for (TaskThrottleStopEvidenceDto evidence : list) {
            reportStopEvidence(evidence);
        }
    }

    /**
     * Re-authorizes a {@code RUNNING} throttle-protected task on engine startup:
     * 1) ensures this JVM's capability & {@code processSessionId} are registered on TM,
     * 2) flushes any pending prior-epoch stop evidences first,
     * 3) requests TM to atomically advance {@code runEpoch} from {@code expectedRunEpoch} via signed {@code resume-authorize}.
     * Transient network/control-plane failures return {@code retryable=true} so the scheduler retries.
     */
    public AgentThrottleResumeAuthorizeResponse authorizeStartupResume(
            String taskId,
            long expectedRunEpoch,
            String singletonLock) {
        if (taskId == null || taskId.isBlank()) {
            return AgentThrottleResumeAuthorizeResponse.builder()
                    .allowed(false).retryable(false).reason("taskId must not be blank").build();
        }
        if (expectedRunEpoch <= 0L) {
            return AgentThrottleResumeAuthorizeResponse.builder()
                    .allowed(false).retryable(false).reason("expectedRunEpoch must be positive for protected startup resume").build();
        }
        if (!hasValidAgentId()) {
            return AgentThrottleResumeAuthorizeResponse.builder()
                    .allowed(false).retryable(true).reason("Agent control-plane client not yet initialized").build();
        }
        if (lastCapabilityRegisteredAtMs <= 0L) {
            Throwable capErr = tryRegisterCapabilities();
            if (capErr != null) {
                boolean nonRetryableCap = isNonRetryableResumeError(capErr);
                return AgentThrottleResumeAuthorizeResponse.builder()
                        .allowed(false)
                        .retryable(!nonRetryableCap)
                        .reason("Capability registration failed: " + capErr.getMessage())
                        .build();
            }
        }
        flushPendingStopEvidences();
        try {
            AgentThrottleResumeAuthorizeRequest req = registry.buildResumeAuthorizeRequest(
                    taskId.trim(), expectedRunEpoch, singletonLock);
            Map<String, Object> payload = OBJECT_MAPPER.convertValue(req, MAP_TYPE);
            AgentThrottleResumeAuthorizeResponse resp = clientMongoOperator.postOne(
                    payload, RESOURCE_RESUME_AUTHORIZE, AgentThrottleResumeAuthorizeResponse.class);
            if (resp == null) {
                return AgentThrottleResumeAuthorizeResponse.builder()
                        .allowed(false).retryable(true).reason("Empty response from TM resume-authorize").build();
            }
            return resp;
        } catch (Exception e) {
            if (isNonRetryableResumeError(e)) {
                logger.warn("Startup resume permanently rejected for task {}: {}", taskId, e.getMessage());
                return AgentThrottleResumeAuthorizeResponse.builder()
                        .allowed(false).retryable(false).reason(e.getMessage()).build();
            }
            logger.warn("Startup resume authorization temporarily unreachable for task {} (will retry): {}",
                    taskId, e.getMessage());
            return AgentThrottleResumeAuthorizeResponse.builder()
                    .allowed(false).retryable(true).reason(e.getMessage()).build();
        }
    }

    private static boolean isNonRetryableResumeError(Throwable error) {
        if (isNonRetryableStopEvidenceError(error)) {
            return true;
        }
        Throwable cur = error;
        for (int depth = 0; cur != null && depth < 8; depth++, cur = cur.getCause()) {
            String msg = cur.getMessage();
            if (msg != null && (msg.contains("Task.NotFound")
                    || msg.contains(ThrottleConstants.ERR_UNSUPPORTED_PATH)
                    || msg.contains("Worker session lock changed")
                    || msg.contains("signature verification failed"))) {
                return true;
            }
        }
        return false;
    }

    @PreDestroy
    public void shutdownGracefully() {
        if (registry == null) {
            return;
        }
        registry.shutdownAllActiveRuntimes(2_000L, "Agent graceful shutdown");
        if (clientMongoOperator != null) {
            flushPendingReceipts();
            flushTelemetrySamples();
            flushPendingStopEvidences();
        }
        registry.persistPendingStopEvidences();
    }
}
