package com.tapdata.tm.inspect.service;

import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectResultDto;

import java.util.List;

/** Resolve an independent inspection's requested node separately from its actual runner. */
public interface InspectAgentResolver {
    void requireAvailable(String processId, UserDetail user);
    void requireVisible(String processId, UserDetail user);
    /** Configured members in the user's scope, independent of current worker availability. */
    List<String> groupMembers(String groupId, UserDetail user);
    List<String> resolveGroup(String groupId, String priorityProcessId, UserDetail user);
    void snapshot(InspectResultDto result);
}
