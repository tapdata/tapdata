package com.tapdata.tm.inspect.service;

import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectResultDto;

/** Resolve an independent inspection's requested node separately from its actual runner. */
public interface InspectAgentResolver {
    void requireAvailable(String processId, UserDetail user);
    String resolveGroup(String groupId, String priorityProcessId, UserDetail user);
    void snapshot(InspectResultDto result);
}
