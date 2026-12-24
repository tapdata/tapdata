package com.tapdata.tm.inspect.service;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.cluster.dto.ClusterStateDto;
import com.tapdata.tm.cluster.service.ClusterStateService;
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

    public InspectAgentResolverImpl(@Lazy ClusterStateService clusters) {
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
    public void snapshot(InspectResultDto result) {
        ClusterStateDto state = clusters.findOne(Query.query(
                Criteria.where("systemInfo.process_id").is(result.getAgentId())));
        if (state != null && state.getSystemInfo() != null) {
            result.setAgentName(StringUtils.defaultIfBlank(state.getAgentName(), state.getSystemInfo().getHostname()));
            result.setAgentIp(state.getSystemInfo().getIp());
        }
    }
}
