package com.tapdata.tm.throttle.entity;

import com.tapdata.tm.commons.throttle.LogPositionStatus;
import com.tapdata.tm.commons.throttle.ThrottleDimension;
import com.tapdata.tm.commons.throttle.ThrottleDirection;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.WaitReason;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.util.Date;
import java.util.Map;
import java.util.Set;

/**
 * Shared MongoDB document storing per-task real-time throttling status across TM instances,
 * with TTL expiration so stale tasks are automatically reclaimed.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document("TaskThrottleLiveStatus")
public class TaskThrottleLiveStatusEntity {

    public static final long LIVE_STATUS_TTL_SECONDS = 3600L;

    @Id
    private String id;

    private String taskId;
    private long docVersion;
    private long runEpoch;
    private boolean throttlingActive;
    private long lastReceivedAtUtc;
    private Date expireAt;
    private Map<String, SlotState> slots;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SlotState {
        private ThrottlePhase phase;
        private ThrottleDirection direction;
        private long sampleSeq;
        private WaitReason waitReason;
        private Set<ThrottleDimension> waitingDimensions;
        private long appliedVersion;
        private double bufferWatermark;
        private LogPositionStatus logPositionStatus;
        private long receivedAtUtc;
    }
}
