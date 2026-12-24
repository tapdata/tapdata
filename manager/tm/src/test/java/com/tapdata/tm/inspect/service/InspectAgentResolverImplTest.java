package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.dto.SystemInfo;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InspectAgentResolverImplTest {
    private final ClusterStateService clusters = mock(ClusterStateService.class);
    private final InspectAgentResolverImpl resolver = new InspectAgentResolverImpl(clusters);
    private final UserDetail user = mock(UserDetail.class);

    @Test
    void onlyVisibleRunningMembersCanBeSelected() {
        AccessNodeInfo group = new AccessNodeInfo();
        AccessNodeInfo member = new AccessNodeInfo("A", "host", "A", "running");
        group.setAccessNodes(List.of(member));
        when(clusters.findAccessNodeInfo(user, List.of("A"))).thenReturn(List.of(group));
        resolver.requireAvailable("A", user);
        member.setStatus("stopped");
        assertThrows(BizException.class, () -> resolver.requireAvailable("A", user));
        when(clusters.findAccessNodeInfo(user, List.of("A"))).thenReturn(List.of());
        assertThrows(BizException.class, () -> resolver.requireAvailable("A", user));
    }

    @Test
    void eachResultKeepsTheActualRunnerAtExecutionTime() {
        ClusterStateDto state = new ClusterStateDto();
        SystemInfo system = mock(SystemInfo.class);
        when(system.getIp()).thenReturn("10.0.0.1", "10.0.0.2");
        state.setSystemInfo(system);
        state.setAgentName("first");
        when(clusters.findOne(any(Query.class))).thenReturn(state);
        InspectResultDto first = new InspectResultDto();
        first.setAgentId("A");
        resolver.snapshot(first);
        state.setAgentName("second");
        InspectResultDto second = new InspectResultDto();
        second.setAgentId("B");
        resolver.snapshot(second);
        assertEquals("first", first.getAgentName());
        assertEquals("10.0.0.1", first.getAgentIp());
        assertEquals("second", second.getAgentName());
        assertEquals("10.0.0.2", second.getAgentIp());
    }
}
