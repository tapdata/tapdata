package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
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

    public InspectAgentResolverImpl(@Lazy ClusterStateService clusters, @Lazy WorkerService workers) {
        this.workers = workers;
        this.clusters = clusters;
    }

    @Override
    public void requireAvailable(String processId, UserDetail user) {
        // Apply the same visibility and deletion rules as the node picker, including grouped nodes.
        AccessNodeInfo node = clusters.findAccessNodeInfo(user, List.of(processId)).stream()
                .flatMap(item -> item.getAccessNodes() == null ? Stream.of(item) : item.getAccessNodes().stream())
                .filter(item -> processId.equals(item.getProcessId()))
                .findFirst().orElseThrow(() -> new BizException("Inspect.AgentForbidden"));
        if (!"running".equals(node.getStatus())) {
            throw new BizException("Inspect.AgentOffline");
        }
    }

    @Override
    public String resolveGroup(String groupId, String priorityProcessId, UserDetail user) {
        // Resolve the current visible membership, never a cached list or the previous runner.
        AccessNodeInfo group = clusters.findAccessNodeInfo(user).stream()
                .filter(node -> AccessNodeTypeEnum.isGroupManually(node.getAccessNodeType()))
                .filter(node -> groupId.equals(node.getProcessId()))
                .findFirst().orElseThrow(() -> new BizException("Inspect.AgentGroupUnavailable"));
        List<String> members = group.getAccessNodes() == null ? List.of() : group.getAccessNodes().stream()
                .filter(node -> "running".equals(node.getStatus()))
                .map(AccessNodeInfo::getProcessId)
                .filter(StringUtils::isNotBlank)
                .toList();
        // WorkerService treats an empty filter as unrestricted. Fail closed before querying.
        if (members.isEmpty()) {
            throw new BizException("Inspect.AgentGroupUnavailable");
        }
        List<String> available = workers.findAvailableAgentByAccessNode(user, members).stream()
                .map(Worker::getProcessId)
                .filter(members::contains)
                .toList();
        if (available.isEmpty()) {
            throw new BizException("Inspect.AgentGroupUnavailable");
        }
        return available.contains(priorityProcessId) ? priorityProcessId : available.get(0);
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
