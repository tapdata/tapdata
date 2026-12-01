package com.tapdata.tm.throttle.service;

import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.throttle.dto.TaskThrottleSampleConfigView;
import com.tapdata.tm.throttle.entity.AgentThrottleCapabilityEntity;
import lombok.extern.slf4j.Slf4j;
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
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages global system setting {@code cdcSampleRefreshIntervalSeconds} (5-300s, default 30s),
 * increments sampleConfigVersion on valid updates, and summarizes rollout statuses per Agent.
 */
@Service
@Slf4j
public class TaskThrottleSampleConfigService {

    private final MongoOperations mongo;
    private final Clock clock;
    private final AtomicLong configVersion = new AtomicLong(1L);
    private volatile int cachedIntervalSeconds = ThrottleConstants.DEFAULT_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS;
    private volatile long lastUpdatedAt;

    @Autowired
    public TaskThrottleSampleConfigService(MongoOperations mongo) {
        this(mongo, Clock.systemUTC());
    }

    public TaskThrottleSampleConfigService(MongoOperations mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.lastUpdatedAt = this.clock.millis();
    }

    /**
     * Validates an integer refresh interval within [5, 300] seconds. Rejects null, decimals, non-numbers, or out-of-range inputs.
     */
    public int validateIntervalValue(Object rawValue) {
        if (rawValue == null) {
            throw new BizException(ThrottleConstants.ERR_INVALID_RATE, "cdcSampleRefreshIntervalSeconds must not be null");
        }
        int parsed;
        if (rawValue instanceof Integer i) {
            parsed = i;
        } else if (rawValue instanceof Long l) {
            if (l < Integer.MIN_VALUE || l > Integer.MAX_VALUE) {
                throw new BizException(ThrottleConstants.ERR_INVALID_RATE, "cdcSampleRefreshIntervalSeconds out of range");
            }
            parsed = l.intValue();
        } else if (rawValue instanceof Number n) {
            double d = n.doubleValue();
            if (!Double.isFinite(d) || d != Math.rint(d)) {
                throw new BizException(ThrottleConstants.ERR_INVALID_RATE, "cdcSampleRefreshIntervalSeconds must be an integer");
            }
            parsed = (int) d;
        } else {
            String str = String.valueOf(rawValue).trim();
            if (str.isEmpty() || str.contains(".")) {
                throw new BizException(ThrottleConstants.ERR_INVALID_RATE, "cdcSampleRefreshIntervalSeconds must be an integer");
            }
            try {
                parsed = Integer.parseInt(str);
            } catch (NumberFormatException ex) {
                throw new BizException(ThrottleConstants.ERR_INVALID_RATE, "cdcSampleRefreshIntervalSeconds must be an integer");
            }
        }
        if (parsed < ThrottleConstants.MIN_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS
                || parsed > ThrottleConstants.MAX_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS) {
            throw new BizException(
                    ThrottleConstants.ERR_INVALID_RATE,
                    "cdcSampleRefreshIntervalSeconds must be between "
                            + ThrottleConstants.MIN_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS
                            + " and " + ThrottleConstants.MAX_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS);
        }
        return parsed;
    }

    public ConfigSnapshot getCurrentConfig() {
        Settings settings = mongo == null ? null : mongo.findOne(
                Query.query(Criteria.where("key").is(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL)),
                Settings.class);
        if (settings != null) {
            Object raw = settings.getValue() != null ? settings.getValue() : settings.getDefault_value();
            if (raw != null && !String.valueOf(raw).isBlank()) {
                try {
                    cachedIntervalSeconds = validateIntervalValue(raw);
                } catch (Exception ignored) {
                    // Fallback cleanly to last valid or default 30s
                }
            }
            if (settings.getThrottle_config_version() != null && settings.getThrottle_config_version() > 0L) {
                configVersion.accumulateAndGet(settings.getThrottle_config_version(), Math::max);
            }
            if (settings.getLast_update() != null && settings.getLast_update() > 0) {
                lastUpdatedAt = settings.getLast_update().longValue() * 1000L;
            }
        }
        return new ConfigSnapshot(cachedIntervalSeconds, configVersion.get(), lastUpdatedAt);
    }

    public TaskThrottleSampleConfigView updateInterval(Object rawInterval) {
        int validSeconds = validateIntervalValue(rawInterval);
        long now = clock.millis();
        long effectiveVersion = persistIntervalAtomically(validSeconds, now, true);
        configVersion.accumulateAndGet(effectiveVersion, Math::max);
        this.cachedIntervalSeconds = validSeconds;
        this.lastUpdatedAt = now;
        return buildConfigView(validSeconds, effectiveVersion, now);
    }

    /**
     * Hook invoked when legacy Settings endpoints update {@code cdcSampleRefreshIntervalSeconds}.
     */
    public void validateAndAdvanceVersion(Object rawValue) {
        int valid = validateIntervalValue(rawValue);
        long now = clock.millis();
        long effectiveVersion = persistIntervalAtomically(valid, now, false);
        configVersion.accumulateAndGet(effectiveVersion, Math::max);
        cachedIntervalSeconds = valid;
        lastUpdatedAt = now;
    }

    /**
     * Atomically advances {@code throttle_config_version} via MongoDB {@code $inc} so concurrent
     * updates across multiple TM instances never write duplicate config versions.
     * On first initialization (when no document or no persisted version exists yet, default baseline is v1),
     * atomically initializes to v2 so the first explicit update advances monotonically past the default v1.
     */
    private long persistIntervalAtomically(int validSeconds, long now, boolean includeFullMetadata) {
        if (mongo == null) {
            return configVersion.incrementAndGet();
        }
        int lastUpdateSec = (int) (now / 1000L);
        for (int attempt = 0; attempt < 3; attempt++) {
            Query incQuery = Query.query(Criteria.where("key")
                    .is(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL)
                    .and("throttle_config_version").gte(1L));
            Update incUpdate = buildIntervalUpdate(validSeconds, lastUpdateSec, includeFullMetadata)
                    .inc("throttle_config_version", 1L);
            Settings incremented = mongo.findAndModify(
                    incQuery, incUpdate, FindAndModifyOptions.options().returnNew(true), Settings.class);
            Long incrementedVersion = incremented != null ? incremented.getThrottle_config_version() : null;
            if (incrementedVersion != null) {
                return incrementedVersion;
            }

            // Document exists without valid positive throttle_config_version (legacy seed or 0): initialize atomically to v2
            Query legacyNullQuery = Query.query(Criteria.where("key")
                    .is(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL)
                    .and("throttle_config_version").is(null));
            Update initUpdate = buildIntervalUpdate(validSeconds, lastUpdateSec, includeFullMetadata)
                    .set("throttle_config_version", 2L);
            Settings initialized = mongo.findAndModify(
                    legacyNullQuery, initUpdate, FindAndModifyOptions.options().returnNew(true), Settings.class);
            Long initializedVersion = initialized != null ? initialized.getThrottle_config_version() : null;
            if (initializedVersion != null) {
                return initializedVersion;
            }

            Query legacyZeroQuery = Query.query(Criteria.where("key")
                    .is(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL)
                    .and("throttle_config_version").lte(0L));
            Settings repaired = mongo.findAndModify(
                    legacyZeroQuery, initUpdate, FindAndModifyOptions.options().returnNew(true), Settings.class);
            Long repairedVersion = repaired != null ? repaired.getThrottle_config_version() : null;
            if (repairedVersion != null) {
                return repairedVersion;
            }

            // No document yet: create initial persisted document at v2 (if another TM races, retry via $inc)
            Settings created = new Settings();
            created.setId(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL);
            created.setKey(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL);
            created.setCategory("Job");
            created.setCategory_sort(20);
            created.setSort(30);
            created.setScope("global");
            created.setKey_label("Incremental data size sampling interval");
            created.setDocumentation("Sampling refresh interval (seconds) for CDC table x DML sizing");
            created.setDefault_value(String.valueOf(ThrottleConstants.DEFAULT_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS));
            created.setValue(String.valueOf(validSeconds));
            created.setHot_reloading(true);
            created.setUser_visible(true);
            created.setMin(ThrottleConstants.MIN_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS);
            created.setMax(ThrottleConstants.MAX_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS);
            created.setThrottle_config_version(2L);
            created.setLast_update(lastUpdateSec);
            try {
                mongo.insert(created);
                return 2L;
            } catch (DuplicateKeyException ignored) {
                // Another TM instance created the setting concurrently; retry with atomic $inc
            }
        }
        throw new IllegalStateException("Failed to persist cdcSampleRefreshIntervalSeconds config atomically to MongoDB");
    }

    private static Update buildIntervalUpdate(int validSeconds, int lastUpdateSec, boolean includeFullMetadata) {
        Update update = new Update()
                .set("key", ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL)
                .set("value", String.valueOf(validSeconds))
                .set("last_update", lastUpdateSec);
        if (includeFullMetadata) {
            update.set("category", "Job")
                    .set("category_sort", 20)
                    .set("sort", 30)
                    .set("scope", "global")
                    .set("key_label", "Incremental data size sampling interval")
                    .set("documentation", "Sampling refresh interval (seconds) for CDC table x DML sizing")
                    .set("default_value", String.valueOf(ThrottleConstants.DEFAULT_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS))
                    .set("hot_reloading", true)
                    .set("user_visible", true)
                    .set("min", ThrottleConstants.MIN_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS)
                    .set("max", ThrottleConstants.MAX_CDC_SAMPLE_REFRESH_INTERVAL_SECONDS);
        }
        return update;
    }

    public TaskThrottleSampleConfigView getConfigView() {
        ConfigSnapshot snap = getCurrentConfig();
        return buildConfigView(snap.intervalSeconds(), snap.configVersion(), snap.updatedAt());
    }

    private TaskThrottleSampleConfigView buildConfigView(int intervalSeconds, long version, long updatedAt) {
        List<TaskThrottleSampleConfigView.AgentSampleStatus> agentStatuses = new ArrayList<>();
        if (mongo != null) {
            List<AgentThrottleCapabilityEntity> caps = mongo.findAll(AgentThrottleCapabilityEntity.class);
            if (caps != null) {
                for (AgentThrottleCapabilityEntity cap : caps) {
                    if (cap == null) {
                        continue;
                    }
                    String status;
                    String reason = null;
                    if (!cap.isThrottleSupported() || !ThrottleConstants.METER_VERSION.equals(cap.getMeterVersion())) {
                        status = TaskThrottleSampleConfigView.STATUS_UNSUPPORTED_LEGACY;
                        reason = "Agent does not report compatible meterVersion " + ThrottleConstants.METER_VERSION;
                    } else if (cap.getCdcSampleConfigVersion() >= version
                            && cap.getCdcSampleRefreshIntervalSeconds() == intervalSeconds) {
                        status = TaskThrottleSampleConfigView.STATUS_APPLIED;
                    } else {
                        status = TaskThrottleSampleConfigView.STATUS_APPLYING;
                        reason = "Pending delta rollout (current=" + cap.getCdcSampleRefreshIntervalSeconds()
                                + "s, v" + cap.getCdcSampleConfigVersion() + ")";
                    }
                    agentStatuses.add(TaskThrottleSampleConfigView.AgentSampleStatus.builder()
                            .agentId(cap.getAgentId())
                            .appliedIntervalSeconds(cap.getCdcSampleRefreshIntervalSeconds())
                            .appliedConfigVersion(cap.getCdcSampleConfigVersion())
                            .status(status)
                            .reason(reason)
                            .build());
                }
            }
        }
        return TaskThrottleSampleConfigView.builder()
                .key(ThrottleConstants.SETTING_KEY_CDC_SAMPLE_REFRESH_INTERVAL)
                .intervalSeconds(intervalSeconds)
                .configVersion(version)
                .updatedAt(updatedAt)
                .agentStatuses(agentStatuses)
                .build();
    }

    public record ConfigSnapshot(int intervalSeconds, long configVersion, long updatedAt) {
    }
}
