package com.tapdata.tm.commons.throttle;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Control-plane response for {@link AgentThrottleResumeAuthorizeRequest}.
 * Distinguishes definitive rejections ({@code allowed=false, retryable=false}) from transient
 * control-plane unavailability ({@code allowed=false, retryable=true}).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class AgentThrottleResumeAuthorizeResponse implements Serializable {
    private static final long serialVersionUID = 1L;

    private boolean allowed;
    private boolean retryable;
    private boolean protectedRun;
    private long runEpoch;
    private String reason;
    private TaskThrottlePolicyDto policy;
}
