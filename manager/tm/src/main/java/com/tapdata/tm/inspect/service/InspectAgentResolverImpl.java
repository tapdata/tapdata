package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.agent.util.AgentGroupTag;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import org.apache.commons.lang3.StringUtils;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.stream.Stream;

@Service
public class InspectAgentResolverImpl implements InspectAgentResolver {
    private final ClusterStateService clusters;

    private final WorkerService workers;
    private final AgentGroupService groups;

    public InspectAgentResolverImpl(@Lazy ClusterStateService clusters, @Lazy WorkerService workers,
                                    @Lazy AgentGroupService groups) {
        this.groups = groups;
        this.workers = workers;
        this.clusters = clusters;
    }

    @Override
    public void requireVisible(String processId, UserDetail user) {
        visibleNode(processId, user);
    }

    private AccessNodeInfo visibleNode(String processId, UserDetail user) {
        // Apply the same visibility and deletion rules as the node picker, including grouped nodes.
        return clusters.findAccessNodeInfo(user, List.of(processId)).stream()
                .flatMap(item -> item.getAccessNodes() == null ? Stream.of(item) : item.getAccessNodes().stream())
                .filter(item -> processId.equals(item.getProcessId()))
                .findFirst().orElseThrow(() -> new BizException("Inspect.AgentForbidden"));
    }

    @Override
    public void requireAvailable(String processId, UserDetail user) {
        if (!"running".equals(visibleNode(processId, user).getStatus())) {
            throw new BizException("Inspect.AgentOffline");
        }
    }

    @Override
    public List<String> groupMembers(String groupId, UserDetail user) {
        try {
            List<String> ids = groups.getProcessNodeListByGroupId(List.of(groupId), user);
            return ids == null ? List.of() : ids;
        } catch (BizException failure) {
            if (AgentGroupTag.GROUP_NOT_FUND.equals(failure.getErrorCode())
                    || "group.agent.not.available".equals(failure.getErrorCode())) {
                return List.of();
            }
            throw failure;
        }
    }

    @Override
    public List<String> resolveGroup(String groupId, String priorityProcessId, UserDetail user) {
        List<String> ids = groupMembers(groupId, user);
        if (ids.isEmpty()) {
            throw new BizException("Inspect.AgentGroupUnavailable");
        }
        List<String> members = clusters.findAccessNodeInfo(user, ids).stream()
                .flatMap(node -> node.getAccessNodes() == null ? Stream.of(node) : node.getAccessNodes().stream())
                .filter(node -> "running".equals(node.getStatus()))
                .map(AccessNodeInfo::getProcessId)
                .filter(StringUtils::isNotBlank)
                .filter(ids::contains)
                .distinct()
                .toList();
        // WorkerService treats an empty filter as unrestricted. Fail closed before querying.
        if (members.isEmpty()) {
            throw new BizException("Inspect.AgentGroupUnavailable");
        }
        List<String> available = workers.findAvailableAgentByAccessNode(user, members).stream()
                .map(Worker::getProcessId)
                .filter(members::contains)
                .distinct()
                .sorted(java.util.Comparator.comparing(id -> !id.equals(priorityProcessId)))
                .toList();
        if (available.isEmpty()) {
            throw new BizException("Inspect.AgentGroupUnavailable");
        }
        return available;
    }

    @Override
    public void snapshot(InspectResultDto result) {
        ClusterStateDto state = clusters.findOne(Query.query(
                Criteria.where("systemInfo.process_id").is(result.getAgentId())));
        if (state != null && state.getSystemInfo() != null) {
            result.setAgentName(StringUtils.defaultIfBlank(state.getAgentName(), state.getSystemInfo().getHostname()));
            result.setAgentIp(state.getSystemInfo().getIp());
        }
    }
}
