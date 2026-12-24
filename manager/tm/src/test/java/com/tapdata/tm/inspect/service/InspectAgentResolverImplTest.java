package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.dto.SystemInfo;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class InspectAgentResolverImplTest {
    private final ClusterStateService clusters = mock(ClusterStateService.class);
    private final WorkerService workers = mock(WorkerService.class);
    private final InspectAgentResolverImpl resolver = new InspectAgentResolverImpl(clusters, workers);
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
    void resolvesOnlyRunningGroupMembersOnEachAttempt() {
        AccessNodeInfo tag = new AccessNodeInfo();
        tag.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
        tag.setProcessId("tag");
        AccessNodeInfo a = new AccessNodeInfo("A", "a", "a", "running");
        AccessNodeInfo b = new AccessNodeInfo("B", "b", "b", "running");
        tag.setAccessNodes(List.of(a, b));
        Worker first = mock(Worker.class);
        Worker second = mock(Worker.class);
        when(first.getProcessId()).thenReturn("A");
        when(second.getProcessId()).thenReturn("B");
        when(workers.findAvailableAgentByAccessNode(eq(user), anyList())).thenReturn(List.of(first, second));
        when(clusters.findAccessNodeInfo(user)).thenReturn(List.of(tag, a, b));
        assertEquals("A", resolver.resolveGroup("tag", null, user));
        assertEquals("B", resolver.resolveGroup("tag", "B", user));
        when(workers.findAvailableAgentByAccessNode(user, List.of("A", "B"))).thenReturn(List.of(first));
        assertEquals("A", resolver.resolveGroup("tag", "B", user));
        b.setStatus("stopped");
        assertEquals("A", resolver.resolveGroup("tag", "B", user));
        tag.setAccessNodes(List.of(b));
        assertThrows(BizException.class, () -> resolver.resolveGroup("tag", "A", user));
        b.setStatus("running");
        assertEquals("B", resolver.resolveGroup("tag", "A", user));
        tag.setAccessNodes(List.of());
        assertThrows(BizException.class, () -> resolver.resolveGroup("tag", null, user));
        when(clusters.findAccessNodeInfo(user)).thenReturn(List.of(a, b));
        assertThrows(BizException.class, () -> resolver.resolveGroup("tag", "A", user));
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
