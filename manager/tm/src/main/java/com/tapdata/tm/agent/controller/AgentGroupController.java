package com.tapdata.tm.agent.controller;

import com.tapdata.tm.audit.Audited;

import com.tapdata.tm.audit.AuditAction;

import com.tapdata.tm.Permission.service.PermissionService;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.agent.dto.AgentGroupDto;
import com.tapdata.tm.agent.dto.AgentRemoveFromGroupDto;
import com.tapdata.tm.agent.dto.AgentToGroupDto;
import com.tapdata.tm.agent.dto.AgentWithGroupBaseDto;
import com.tapdata.tm.agent.dto.GroupDto;
import com.tapdata.tm.agent.dto.GroupUsedDto;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.agent.util.AgentGroupTag;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * @author XiaoGavin
 * @Date: 2021/10/15
 * @Description: Agent分组
 */
@Tag(name = "AgentGroupController", description = "Agent分组相关接口")
@RestController
@Slf4j
@RequestMapping(value = {"/api/agent-group"})
public class AgentGroupController extends BaseController {
    @Autowired
    AgentGroupService agentGroupService;
    @Autowired
    private SettingsService settingsService;
    @Autowired
    private PermissionService permissionService;

    private UserDetail requireClusterView() {
        UserDetail user = getLoginUser();
        if (settingsService != null && settingsService.isCloud()) {
            return user;
        }
        if (user != null && user.isRoot()) {
            return user;
        }
        if (user == null || permissionService == null
                || (!Boolean.TRUE.equals(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT, user.getUserId()))
                && !Boolean.TRUE.equals(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_DASHBOARD, user.getUserId())))) {
            throw new BizException("NotAuthorized");
        }
        return user;
    }

    private UserDetail requireClusterOperation() {
        UserDetail user = getLoginUser();
        if (settingsService != null && settingsService.isCloud()) {
            return user;
        }
        if (user != null && user.isRoot()) {
            return user;
        }
        if (user == null || permissionService == null
                || !Boolean.TRUE.equals(permissionService.checkCurrentUserHasPermission(DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION, user.getUserId()))) {
            throw new BizException("NotAuthorized");
        }
        return user;
    }

    /**
     * 分页返回 agent group with agents
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find all agents which grouped of the model matched by filter from the data source")
    @GetMapping
    public ResponseMessage<Page<AgentGroupDto>> groupAllAgent(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"fields\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson,
            @RequestParam(value = "containWorker", required = false) Boolean containWorker) {
        UserDetail user = requireClusterView();
        return success(agentGroupService.groupAllAgent(parseFilter(filterJson), containWorker, user));
    }

    /**
     * create a agent group
     * @param groupDto
     * @return
     */
    @Operation(summary = "Find all agent of the model matched by filter from the data source")
    @PostMapping("/create-group")
    @Audited(AuditAction.AGENT_GROUP_UPDATE)
    public ResponseMessage<AgentGroupDto> createAgentGroup(@RequestBody GroupDto groupDto) {
        UserDetail user = requireClusterOperation();
        return success(agentGroupService.createGroup(groupDto, user));
    }

    /**
     * add a agent to agent group
     * @param agentDto
     * @return
     */
    @Operation(summary = "Find all agent of the model matched by filter from the data source")
    @PostMapping("/add-agent")
    @Audited(AuditAction.AGENT_GROUP_UPDATE)
    public ResponseMessage<AgentGroupDto> addAgentToGroup(@RequestBody AgentWithGroupBaseDto agentDto) {
        UserDetail user = requireClusterOperation();
        return success(agentGroupService.addAgentToGroup(agentDto, user));
    }

    /**
     * add a agent to agent group
     * @param agentDto
     * @return
     */
    @Operation(summary = "Find all agent of the model matched by filter from the data source")
    @PostMapping("/batch-modify")
    @Audited(AuditAction.AGENT_GROUP_UPDATE)
    public ResponseMessage<List<AgentGroupDto>> batch(@RequestBody AgentToGroupDto agentDto) {
        UserDetail user = requireClusterOperation();
        return success(agentGroupService.batchOperator(agentDto, user));
    }


    /**
     * remove a agent from agent group
     * @param removeDto
     * @return
     */
    @Operation(summary = "Find all agent of the model matched by filter from the data source")
    @PostMapping("/remove-agent")
    @Audited(AuditAction.AGENT_GROUP_UPDATE)
    public ResponseMessage<AgentGroupDto> removeAgentFromGroup(@RequestBody AgentRemoveFromGroupDto removeDto) {
        UserDetail user = requireClusterOperation();
        return success(agentGroupService.removeAgentFromGroup(removeDto, user));
    }


    /**
     * delete a agent group
     * @param groupId
     * @return
     */
    @Operation(summary = "Find all agent of the model matched by filter from the data source")
    @DeleteMapping("{groupId}")
    @Audited(value = AuditAction.AGENT_GROUP_DELETE, objectId = "#groupId")
    public ResponseMessage<GroupUsedDto> deleteGroup(@PathVariable("groupId") String groupId) {
        UserDetail user = requireClusterOperation();
        return success(agentGroupService.deleteGroup(groupId, user));
    }


    /**
     * Find first instance of the model matched by filter from the data source.
     *
     * @param filterJson
     * @return
     */
    @Operation(summary = "Find first instance of the model matched by filter from the data source.")
    @GetMapping("findOne")
    public ResponseMessage<List<AgentGroupDto>> findOne(
            @Parameter(in = ParameterIn.QUERY,
                    description = "Filter defining fields, where, sort, skip, and limit - must be a JSON-encoded string (`{\"where\":{\"something\":\"value\"},\"field\":{\"something\":true|false},\"sort\": [\"name desc\"],\"page\":1,\"size\":20}`)."
            )
            @RequestParam(value = "filter", required = false) String filterJson) {
        UserDetail user = requireClusterView();
        Filter filter = parseFilter(filterJson);
        return success(agentGroupService.findAgentGroupInfo(filter, user));
    }

    /**
     * Update instances of the model matched by {{where}} from the data source
     *
     * @return
     */
    @Operation(summary = "Update instances of the model matched by {{where}} from the data source")
    @PostMapping("update-group")
    @Audited(AuditAction.AGENT_GROUP_UPDATE)
    public ResponseMessage<AgentGroupDto> updateByWhere(@RequestBody GroupDto dto) {
        UserDetail user = requireClusterOperation();
        return success(agentGroupService.updateBaseInfo(dto, user));
    }

}
