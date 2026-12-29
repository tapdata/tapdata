package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.agent.service.AgentGroupService;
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
    private final AgentGroupService groups = mock(AgentGroupService.class);
    private final InspectAgentResolverImpl resolver = new InspectAgentResolverImpl(clusters, workers, groups);
    private final UserDetail user = mock(UserDetail.class);

    @Test
    void onlyVisibleRunningMembersCanBeSelected() {
        AccessNodeInfo group = new AccessNodeInfo();
        AccessNodeInfo member = new AccessNodeInfo("A", "host", "A", "running");
        group.setAccessNodes(List.of(member));
        when(clusters.findAccessNodeInfo(user, List.of("A"))).thenReturn(List.of(group));
        resolver.requireAvailable("A", user);
        member.setStatus("stopped");
        resolver.requireVisible("A", user);
        assertThrows(BizException.class, () -> resolver.requireAvailable("A", user));
        when(clusters.findAccessNodeInfo(user, List.of("A"))).thenReturn(List.of());
        assertThrows(BizException.class, () -> resolver.requireAvailable("A", user));
    }

    @Test
    void groupMembershipDoesNotRequireAnOnlineWorker() {
        when(groups.getProcessNodeListByGroupId(List.of("tag"), user)).thenReturn(List.of("offline"));
        assertEquals(List.of("offline"), resolver.groupMembers("tag", user));
        for (String code : List.of("group.not.fund", "group.agent.not.available")) {
            when(groups.getProcessNodeListByGroupId(List.of(code), user)).thenThrow(new BizException(code, new Object[0]));
            assertTrue(resolver.groupMembers(code, user).isEmpty());
            assertThrows(BizException.class, () -> resolver.resolveGroup(code, null, user));
        }
        BizException failure = new BizException("SystemError", new Object[0]);
        when(groups.getProcessNodeListByGroupId(List.of("broken"), user)).thenThrow(failure);
        assertSame(failure, assertThrows(BizException.class, () -> resolver.groupMembers("broken", user)));
        verifyNoInteractions(clusters, workers);
    }

    @Test
    void resolvesOnlyRunningGroupMembersOnEachAttempt() {
        AccessNodeInfo a = new AccessNodeInfo("A", "a", "a", "running");
        AccessNodeInfo b = new AccessNodeInfo("B", "b", "b", "running");
        when(groups.getProcessNodeListByGroupId(List.of("tag"), user)).thenReturn(List.of("A", "B"));
        Worker first = mock(Worker.class);
        Worker second = mock(Worker.class);
        when(first.getProcessId()).thenReturn("A");
        when(second.getProcessId()).thenReturn("B");
        when(workers.findAvailableAgentByAccessNode(eq(user), anyList())).thenReturn(List.of(first, second));
        when(clusters.findAccessNodeInfo(eq(user), anyList())).thenReturn(List.of(a, b));
        assertEquals("A", resolver.resolveGroup("tag", null, user).get(0));
        assertEquals("B", resolver.resolveGroup("tag", "B", user).get(0));
        when(workers.findAvailableAgentByAccessNode(user, List.of("A", "B"))).thenReturn(List.of(first));
        assertEquals("A", resolver.resolveGroup("tag", "B", user).get(0));
        b.setStatus("stopped");
        assertEquals("A", resolver.resolveGroup("tag", "B", user).get(0));
        when(groups.getProcessNodeListByGroupId(List.of("tag"), user)).thenReturn(List.of("B"));
        assertThrows(BizException.class, () -> resolver.resolveGroup("tag", "A", user));
        b.setStatus("running");
        assertEquals("B", resolver.resolveGroup("tag", "A", user).get(0));
        when(groups.getProcessNodeListByGroupId(List.of("tag"), user)).thenReturn(List.of());
        assertThrows(BizException.class, () -> resolver.resolveGroup("tag", null, user).get(0));
        when(groups.getProcessNodeListByGroupId(List.of("tag"), user)).thenThrow(new BizException("group.agent.not.available", "tag"));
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
