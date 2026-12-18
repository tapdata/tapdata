package com.tapdata.tm.commons.throttle;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * Signed control-plane request sent by an Agent before locally resuming a {@code RUNNING}
 * throttle-protected task on engine startup ({@code runTaskIfNeedWhenEngineStart}).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class AgentThrottleResumeAuthorizeRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    private String agentId;
    private String taskId;
    private long expectedRunEpoch;
    private String singletonLock;
    private String processSessionId;
    private long requestedAt;
    private String signature;
}
