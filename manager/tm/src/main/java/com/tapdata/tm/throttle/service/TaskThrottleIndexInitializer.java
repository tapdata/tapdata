package com.tapdata.tm.throttle.service;

import com.tapdata.tm.throttle.entity.TaskThrottleChangeLogEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleLiveStatusEntity;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleStopEvidenceEntity;
import com.tapdata.tm.throttle.entity.TaskThrottleTelemetryEntity;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.data.mongodb.core.index.IndexDefinition;
import org.springframework.data.mongodb.core.index.IndexOperations;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Ensures MongoDB indexes for throttle telemetry retention (TTL), audit deduplication, and hot-path queries.
 */
@Component
@Slf4j
public class TaskThrottleIndexInitializer implements ApplicationListener<ApplicationReadyEvent> {

    static final String IDX_TELEMETRY_EXPIRE_AT_TTL = "idx_throttle_telemetry_expire_at_ttl";
    static final String IDX_TELEMETRY_TASK_PHASE_DIR_END = "idx_throttle_telemetry_task_phase_dir_end";
    static final String IDX_POLICY_TASK_ID = "idx_throttle_policy_task_id";
    static final String IDX_POLICY_DELTA_SEQ = "idx_throttle_policy_delta_seq";
    static final String IDX_CHANGELOG_DEDUP_KEY = "idx_throttle_changelog_dedup_key";
    static final String IDX_CHANGELOG_TASK_ID_OCCURRED_AT = "idx_throttle_changelog_task_id_occurred_at";
    static final String IDX_STOP_EVIDENCE_TASK_EPOCH_CONSUMED = "idx_throttle_stop_evidence_task_epoch_consumed";
    static final String IDX_LIVE_STATUS_EXPIRE_AT_TTL = "idx_throttle_live_status_expire_at_ttl";
    static final String IDX_LIVE_STATUS_ACTIVE_RECEIVED = "idx_throttle_live_status_active_received";
    static final String IDX_LIVE_STATUS_LAST_RECEIVED = "idx_throttle_live_status_last_received";

    private final MongoOperations mongo;

    @Autowired
    public TaskThrottleIndexInitializer(MongoOperations mongo) {
        this.mongo = mongo;
    }

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        ensureIndexes();
        try {
            TaskThrottleExecutionGuardService.ensureDeltaSeqSeededFromExistingPolicies(mongo);
        } catch (RuntimeException ex) {
            log.warn("Unable to seed throttle deltaSeq counter on startup: {}", ex.getMessage());
        }
    }

    public void ensureIndexes() {
        if (mongo == null) {
            return;
        }
        ensureSingleIndex(
                TaskThrottleTelemetryEntity.class,
                IDX_TELEMETRY_EXPIRE_AT_TTL,
                new Index().on("expireAt", Sort.Direction.ASC)
                        .named(IDX_TELEMETRY_EXPIRE_AT_TTL)
                        .expire(TaskThrottleTelemetryEntity.TELEMETRY_TTL_SECONDS, TimeUnit.SECONDS)
                        .background());
        ensureSingleIndex(
                TaskThrottleTelemetryEntity.class,
                IDX_TELEMETRY_TASK_PHASE_DIR_END,
                new Index().on("taskId", Sort.Direction.ASC)
                        .on("phase", Sort.Direction.ASC)
                        .on("direction", Sort.Direction.ASC)
                        .on("windowEndUtc", Sort.Direction.DESC)
                        .named(IDX_TELEMETRY_TASK_PHASE_DIR_END)
                        .background());
        ensureSingleIndex(
                TaskThrottlePolicyEntity.class,
                IDX_POLICY_TASK_ID,
                new Index().on("taskId", Sort.Direction.ASC)
                        .named(IDX_POLICY_TASK_ID)
                        .background());
        ensureSingleIndex(
                TaskThrottlePolicyEntity.class,
                IDX_POLICY_DELTA_SEQ,
                new Index().on("deltaSeq", Sort.Direction.DESC)
                        .named(IDX_POLICY_DELTA_SEQ)
                        .background());
        ensureSingleIndex(
                TaskThrottleChangeLogEntity.class,
                IDX_CHANGELOG_DEDUP_KEY,
                new Index().on("dedupKey", Sort.Direction.ASC)
                        .unique()
                        .named(IDX_CHANGELOG_DEDUP_KEY)
                        .background());
        ensureSingleIndex(
                TaskThrottleChangeLogEntity.class,
                IDX_CHANGELOG_TASK_ID_OCCURRED_AT,
                new Index().on("taskId", Sort.Direction.ASC)
                        .on("occurredAt", Sort.Direction.DESC)
                        .named(IDX_CHANGELOG_TASK_ID_OCCURRED_AT)
                        .background());
        ensureSingleIndex(
                TaskThrottleStopEvidenceEntity.class,
                IDX_STOP_EVIDENCE_TASK_EPOCH_CONSUMED,
                new Index().on("taskId", Sort.Direction.ASC)
                        .on("oldRunEpoch", Sort.Direction.ASC)
                        .on("consumed", Sort.Direction.ASC)
                        .named(IDX_STOP_EVIDENCE_TASK_EPOCH_CONSUMED)
                        .background());
        ensureSingleIndex(
                TaskThrottleLiveStatusEntity.class,
                IDX_LIVE_STATUS_EXPIRE_AT_TTL,
                new Index().on("expireAt", Sort.Direction.ASC)
                        .named(IDX_LIVE_STATUS_EXPIRE_AT_TTL)
                        .expire(0L, TimeUnit.SECONDS)
                        .background());
        ensureSingleIndex(
                TaskThrottleLiveStatusEntity.class,
                IDX_LIVE_STATUS_ACTIVE_RECEIVED,
                new Index().on("throttlingActive", Sort.Direction.ASC)
                        .on("lastReceivedAtUtc", Sort.Direction.DESC)
                        .named(IDX_LIVE_STATUS_ACTIVE_RECEIVED)
                        .background());
        ensureSingleIndex(
                TaskThrottleLiveStatusEntity.class,
                IDX_LIVE_STATUS_LAST_RECEIVED,
                new Index().on("lastReceivedAtUtc", Sort.Direction.ASC)
                        .named(IDX_LIVE_STATUS_LAST_RECEIVED)
                        .background());
    }

    private void ensureSingleIndex(Class<?> entityClass, String indexName, IndexDefinition index) {
        try {
            IndexOperations indexOps = mongo.indexOps(entityClass);
            if (indexOps == null) {
                return;
            }
            indexOps.ensureIndex(index);
        } catch (RuntimeException ex) {
            log.warn("Unable to ensure throttle index {} on {}: {}",
                    indexName, entityClass.getSimpleName(), ex.getMessage());
        }
    }
}
