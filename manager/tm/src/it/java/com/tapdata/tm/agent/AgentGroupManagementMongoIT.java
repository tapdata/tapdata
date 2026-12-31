package com.tapdata.tm.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.agent.util.AgentGroupTag;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.cluster.dto.AccessNodeInfo;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.permissions.constants.DataPermissionEnumsName;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.ws.Stage8ATm05Support.COLL_AGENT_GROUP;
import static com.tapdata.tm.ws.Stage8ATm05Support.browserHeaders;
import static com.tapdata.tm.ws.Stage8ATm05Support.encodeQueryParam;
import static com.tapdata.tm.ws.Stage8ATm05Support.parseJson;
import static com.tapdata.tm.ws.Stage8ATm05Support.seedAgentGroup;
import static com.tapdata.tm.ws.Stage8ATm05Support.toJson;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tm-l1")
@DisplayName("TM-05.5 引擎组（AgentGroup）CRUD、成员批量管理与引用保护 L1 IT")
class AgentGroupManagementMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private com.tapdata.tm.agent.controller.AgentGroupController agentGroupController;

    @Autowired
    private AgentGroupService agentGroupService;

    private final List<String> cleanupGroupNames = new ArrayList<>();

    @AfterEach
    void cleanupGroups() {
        for (String name : cleanupGroupNames) {
            mongoTemplate.getCollection(COLL_AGENT_GROUP).deleteMany(new Document("name", name));
        }
        cleanupGroupNames.clear();
    }

    private String uniqueGroupName(String tag) {
        String name = "grp-s8a-" + tag + "-" + System.nanoTime();
        cleanupGroupNames.add(name);
        return name;
    }

    @Test
    @DisplayName("TM-05.5-01 创建引擎组落库、未删除重名拦截与已删除同名重建")
    void shouldCreateGroupRejectDuplicateAndAllowRecreateAfterDelete() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05501-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String name = uniqueGroupName("01");

        JsonNode created = parseJson(httpPostJson("/api/agent-group/create-group",
                toJson(Map.of("name", name)), browserHeaders(tok)).body());
        assertEquals("ok", created.path("code").asText(), created.toString());
        String groupId = created.path("data").path("groupId").asText();
        assertTrue(ObjectId.isValid(groupId));

        Document saved = mongoTemplate.getCollection(COLL_AGENT_GROUP).find(new Document("groupId", groupId)).first();
        assertNotNull(saved);
        assertEquals(false, saved.getBoolean("is_delete"));

        JsonNode dup = parseJson(httpPostJson("/api/agent-group/create-group",
                toJson(Map.of("name", name)), browserHeaders(tok)).body());
        assertEquals("group.repeat", dup.path("code").asText());
        assertEquals(1L, mongoTemplate.getCollection(COLL_AGENT_GROUP).countDocuments(new Document("name", name)));

        // 原记录软删后允许同名重建
        mongoTemplate.getCollection(COLL_AGENT_GROUP).updateOne(
                new Document("groupId", groupId),
                new Document("$set", new Document("is_delete", true))
        );
        JsonNode recreated = parseJson(httpPostJson("/api/agent-group/create-group",
                toJson(Map.of("name", name)), browserHeaders(tok)).body());
        assertEquals("ok", recreated.path("code").asText(), recreated.toString());
    }

    @Test
    @DisplayName("TM-05.5-02 更新引擎组名称参数校验、60 字符超长拦截与重名拒收")
    void shouldValidateUpdateGroupNameAndRejectTooLongOrDuplicate() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05502-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String name1 = uniqueGroupName("02a");
        String name2 = uniqueGroupName("02b");
        String newName = uniqueGroupName("02new");
        ObjectId g1 = seedAgentGroup(seed, mongoTemplate, name1, List.of(), false, admin.getUserId(), admin.getCustomerId());
        seedAgentGroup(seed, mongoTemplate, name2, List.of(), false, admin.getUserId(), admin.getCustomerId());

        assertEquals("group.id.empty", parseJson(httpPostJson("/api/agent-group/update-group",
                toJson(Map.of("groupId", "", "name", newName)), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.new.name.empty", parseJson(httpPostJson("/api/agent-group/update-group",
                toJson(Map.of("groupId", g1.toHexString(), "name", "  ")), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.new.name.too.long", parseJson(httpPostJson("/api/agent-group/update-group",
                toJson(Map.of("groupId", g1.toHexString(), "name", "a".repeat(AgentGroupTag.MAX_AGENT_GROUP_NAME_LENGTH + 1))),
                browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.repeat", parseJson(httpPostJson("/api/agent-group/update-group",
                toJson(Map.of("groupId", g1.toHexString(), "name", name2)), browserHeaders(tok)).body()).path("code").asText());

        // 负例均未改写原名
        assertEquals(name1, seed.findDocById(COLL_AGENT_GROUP, g1).getString("name"));

        JsonNode ok = parseJson(httpPostJson("/api/agent-group/update-group",
                toJson(Map.of("groupId", g1.toHexString(), "name", newName)), browserHeaders(tok)).body());
        assertEquals("ok", ok.path("code").asText());
        assertEquals(newName, seed.findDocById(COLL_AGENT_GROUP, g1).getString("name"));
    }

    @Test
    @DisplayName("TM-05.5-03 添加单个引擎、重复添加幂等与缺失引擎/组拦截")
    void shouldAddAgentIdempotentlyAndRejectMissingAgentOrGroup() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05503-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String agentId = "eng-s8a-05503-" + System.nanoTime();
        seed.seedOnlineWorker(agentId, admin);
        ObjectId g1 = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("03"), List.of(), false, admin.getUserId(), admin.getCustomerId());

        assertEquals("group.agent.not.fund", parseJson(httpPostJson("/api/agent-group/add-agent",
                toJson(Map.of("groupId", g1.toHexString(), "agentId", "no-such-agent")), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.not.fund", parseJson(httpPostJson("/api/agent-group/add-agent",
                toJson(Map.of("groupId", new ObjectId().toHexString(), "agentId", agentId)), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.id.empty", parseJson(httpPostJson("/api/agent-group/add-agent",
                toJson(Map.of("groupId", "", "agentId", agentId)), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.agent.id.empty", parseJson(httpPostJson("/api/agent-group/add-agent",
                toJson(Map.of("groupId", g1.toHexString(), "agentId", "")), browserHeaders(tok)).body()).path("code").asText());

        JsonNode added1 = parseJson(httpPostJson("/api/agent-group/add-agent",
                toJson(Map.of("groupId", g1.toHexString(), "agentId", agentId)), browserHeaders(tok)).body());
        JsonNode added2 = parseJson(httpPostJson("/api/agent-group/add-agent",
                toJson(Map.of("groupId", g1.toHexString(), "agentId", agentId)), browserHeaders(tok)).body());
        assertEquals("ok", added1.path("code").asText());
        assertEquals("ok", added2.path("code").asText());
        assertEquals(List.of(agentId), seed.findDocById(COLL_AGENT_GROUP, g1).getList("agentIds", String.class));
    }

    @Test
    @DisplayName("TM-05.5-04 移除单个成员与不在组内成员失败校验")
    void shouldRemoveMemberAndRejectAbsentMemberOrGroup() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05504-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        ObjectId g1 = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("04"), List.of("a1", "a2"), false, admin.getUserId(), admin.getCustomerId());

        assertEquals("group.agent.remove.failed", parseJson(httpPostJson("/api/agent-group/remove-agent",
                toJson(Map.of("groupId", g1.toHexString(), "agentId", "a-absent")), browserHeaders(tok)).body()).path("code").asText());
        assertEquals("group.not.fund", parseJson(httpPostJson("/api/agent-group/remove-agent",
                toJson(Map.of("groupId", new ObjectId().toHexString(), "agentId", "a1")), browserHeaders(tok)).body()).path("code").asText());

        JsonNode ok = parseJson(httpPostJson("/api/agent-group/remove-agent",
                toJson(Map.of("groupId", g1.toHexString(), "agentId", "a1")), browserHeaders(tok)).body());
        assertEquals("ok", ok.path("code").asText());
        assertEquals(List.of("a2"), seed.findDocById(COLL_AGENT_GROUP, g1).getList("agentIds", String.class));
    }

    @Test
    @DisplayName("TM-05.5-05 批量修改引擎组成员四象限路由")
    void shouldHandleAllFourBatchModifyQuadrants() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05505-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String a1 = "eng-05505-1-" + System.nanoTime();
        String a2 = "eng-05505-2-" + System.nanoTime();
        ObjectId g1 = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("05a"), List.of(a1, a2), false, admin.getUserId(), admin.getCustomerId());
        ObjectId g2 = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("05b"), List.of(), false, admin.getUserId(), admin.getCustomerId());

        // 1. 跨组迁移（agentId + groupId 均非空）
        httpPostJson("/api/agent-group/batch-modify",
                toJson(Map.of("agentId", List.of(a1), "groupId", List.of(g2.toHexString()))), browserHeaders(tok));
        assertEquals(List.of(a2), seed.findDocById(COLL_AGENT_GROUP, g1).getList("agentIds", String.class));
        assertEquals(List.of(a1), seed.findDocById(COLL_AGENT_GROUP, g2).getList("agentIds", String.class));

        // 2. 仅传 groupId -> 清空目标组
        httpPostJson("/api/agent-group/batch-modify",
                toJson(Map.of("groupId", List.of(g1.toHexString()))), browserHeaders(tok));
        assertTrue(seed.findDocById(COLL_AGENT_GROUP, g1).getList("agentIds", String.class).isEmpty());
        assertEquals(List.of(a1), seed.findDocById(COLL_AGENT_GROUP, g2).getList("agentIds", String.class));

        // 3. 仅传 agentId -> 从所有含该引擎的组移除
        httpPostJson("/api/agent-group/batch-modify",
                toJson(Map.of("agentId", List.of(a1))), browserHeaders(tok));
        assertTrue(seed.findDocById(COLL_AGENT_GROUP, g2).getList("agentIds", String.class).isEmpty());

        // 4. 两者均空 -> 清空全部未删除组
        mongoTemplate.getCollection(COLL_AGENT_GROUP).updateOne(
                new Document("_id", g1), new Document("$set", new Document("agentIds", List.of("z1"))));
        httpPostJson("/api/agent-group/batch-modify", "{}", browserHeaders(tok));
        assertTrue(seed.findDocById(COLL_AGENT_GROUP, g1).getList("agentIds", String.class).isEmpty());
    }

    @Test
    @DisplayName("TM-05.5-06 分页查询关联 Worker 与重复 process_id 优选策略")
    void shouldSelectPreferredWorkerWhenQueryingGroupWithWorkers() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05506-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        String pid = "eng-05506-" + System.nanoTime();
        long now = System.currentTimeMillis();

        ObjectId deleted = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", deleted), new Document("$set", new Document("isDeleted", true).append("hostname", "del")));
        ObjectId offline = seed.seedOfflineWorker(pid, admin, now - 120_000L);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", offline), new Document("$set", new Document("hostname", "off")));
        ObjectId best = seed.seedOnlineWorker(pid, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", best), new Document("$set", new Document("hostname", "best").append("ping_time", now)));

        String gName = uniqueGroupName("06");
        seedAgentGroup(seed, mongoTemplate, gName, List.of(pid), false, admin.getUserId(), admin.getCustomerId());
        String filter = encodeQueryParam(toJson(Map.of("where", Map.of("name", gName))));

        JsonNode withWorkers = parseJson(httpGet("/api/agent-group?containWorker=true&filter=" + filter,
                browserHeaders(tok)).body());
        assertEquals("best", withWorkers.path("data").path("items").get(0).path("agents").get(0).path("hostname").asText());

        JsonNode withoutWorkers = parseJson(httpGet("/api/agent-group?containWorker=false&filter=" + filter,
                browserHeaders(tok)).body());
        assertTrue(withoutWorkers.path("data").path("items").get(0).path("agents").isMissingNode()
                || withoutWorkers.path("data").path("items").get(0).path("agents").isNull());

        JsonNode findOne = parseJson(httpGet("/api/agent-group/findOne?filter=" + filter, browserHeaders(tok)).body());
        assertEquals(gName, findOne.path("data").get(0).path("name").asText());
    }

    @Test
    @DisplayName("TM-05.5-07 删除引擎组受连接/任务引用保护及解绑后物理删除")
    void shouldProtectGroupInUseAndPhysicallyDeleteAfterUnbind() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05507-" + System.nanoTime());
        String tok = seed.seedAccessToken(admin);
        ObjectId g1 = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("07"), List.of(), false, admin.getUserId(), admin.getCustomerId());
        String gid = g1.toHexString();

        ObjectId connId = seed.seedConnection(seed.uniqueName("gc"), "Mysql", "mysql", Map.of(), admin);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                        .append("accessNodeProcessIdList", List.of(gid))
                        .append("is_delete", false))
        );
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("gt"), TaskDto.STATUS_WAIT_RUN, connId, "t1", connId, "t2", admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                        .append("accessNodeProcessIdList", List.of(gid))
                        .append("is_delete", false))
        );

        JsonNode blocked = parseJson(httpRequest("DELETE", "/api/agent-group/" + gid, null, browserHeaders(tok)).body());
        assertEquals(false, blocked.path("data").path("deleted").asBoolean());
        assertEquals(1, blocked.path("data").path("usedInConnection").size());
        assertEquals(1, blocked.path("data").path("usedInTask").size());
        assertNotNull(seed.findDocById(COLL_AGENT_GROUP, g1));

        // 解除引用后物理删除
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", connId),
                new Document("$set", new Document("accessNodeProcessIdList", List.of())));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(new Document("_id", taskId),
                new Document("$set", new Document("accessNodeProcessIdList", List.of())));

        JsonNode deleted = parseJson(httpRequest("DELETE", "/api/agent-group/" + gid, null, browserHeaders(tok)).body());
        assertEquals(true, deleted.path("data").path("deleted").asBoolean());
        assertNull(seed.findDocById(COLL_AGENT_GROUP, g1));
    }

    @Test
    @DisplayName("TM-05.5-08 组内有效引擎进程解析、空组/缺失组异常与非组模式透传")
    void shouldResolveGroupProcessNodesAndRejectEmptyOrMissingGroup() {
        UserDetail admin = seed.seedAdminUser("ext-s8a-05508-" + System.nanoTime());
        ObjectId gPop = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("08p"), List.of("e1", "e2"), false, admin.getUserId(), admin.getCustomerId());
        ObjectId gEmpty = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("08e"), List.of(), false, admin.getUserId(), admin.getCustomerId());

        TaskDto task = new TaskDto();
        task.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
        task.setAccessNodeProcessId(gPop.toHexString());
        List<String> resolved = agentGroupService.getProcessNodeListWithGroup(task, admin);
        assertEquals(2, resolved.size());
        assertTrue(resolved.containsAll(List.of("e1", "e2")));
        assertEquals(resolved, org.springframework.test.util.ReflectionTestUtils.getField(task, "accessNodeProcessIdList"));

        assertEquals("group.agent.not.invalid", assertThrows(BizException.class,
                () -> agentGroupService.getProcessNodeListByGroupId(List.of(), admin)).getErrorCode());
        assertEquals("group.not.fund", assertThrows(BizException.class,
                () -> agentGroupService.getProcessNodeListByGroupId(List.of(new ObjectId().toHexString()), admin)).getErrorCode());
        assertEquals("group.agent.not.available", assertThrows(BizException.class,
                () -> agentGroupService.getProcessNodeListByGroupId(List.of(gEmpty.toHexString()), admin)).getErrorCode());

        // 非组模式透传
        assertEquals(List.of("raw-id"), agentGroupService.getProcessNodeListByGroupId(
                List.of("raw-id"), AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(), admin));
    }

    @Test
    @DisplayName("TM-05.5-09 filterGroupList 降序前置拼接与云模式租户隔离")
    void shouldSortGroupAccessNodesDescendingAndIsolateTenantsInCloud() {
        UserDetail tenantA = seed.seedRegularUser("ext-s8a-05509-a-" + System.nanoTime());
        UserDetail tenantB = seed.seedRegularUser("ext-s8a-05509-b-" + System.nanoTime());
        ObjectId gSmall = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("09s"), List.of("p1"), false, tenantA.getUserId(), tenantA.getCustomerId());
        ObjectId gBig = seedAgentGroup(seed, mongoTemplate, uniqueGroupName("09b"), List.of("p1", "p2"), false, tenantA.getUserId(), tenantA.getCustomerId());

        seed.forceBuildProfile("DAAS");
        AccessNodeInfo n1 = new AccessNodeInfo("p1", "h1", "p1", "running");
        AccessNodeInfo n2 = new AccessNodeInfo("p2", "h2", "p2", "running");
        List<AccessNodeInfo> merged = agentGroupService.filterGroupList(new ArrayList<>(List.of(n1, n2)), tenantA);
        int idxBig = -1;
        int idxSmall = -1;
        for (int i = 0; i < merged.size(); i++) {
            if (gBig.toHexString().equals(merged.get(i).getProcessId())) idxBig = i;
            if (gSmall.toHexString().equals(merged.get(i).getProcessId())) idxSmall = i;
        }
        assertTrue(idxBig >= 0 && idxSmall >= 0 && idxBig < idxSmall, "引擎数多的分组应排在前面");

        // 云模式不拼接分组且隔离跨租户查询
        seed.forceBuildProfile("CLOUD");
        assertEquals(2, agentGroupService.filterGroupList(new ArrayList<>(List.of(n1, n2)), tenantA).size());
        assertEquals("group.not.fund", assertThrows(BizException.class,
                () -> agentGroupService.getProcessNodeListByGroupId(List.of(gBig.toHexString()), tenantB)).getErrorCode());
    }

    @Test
    @DisplayName("TM-05.5-10 引擎组端点集群查看与运维权限矩阵拦截")
    void shouldEnforceClusterViewAndOperationPermissionsOnAgentGroup() {
        seed.forceBuildProfile("DAAS");
        UserDetail noPerm = seed.seedRegularUser("ext-s8a-05510-n-" + System.nanoTime());
        UserDetail viewer = seed.seedRegularUser("ext-s8a-05510-v-" + System.nanoTime());
        UserDetail operator = seed.seedRegularUser("ext-s8a-05510-o-" + System.nanoTime());
        seed.seedUserPermissions(viewer, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT);
        seed.seedUserPermissions(operator, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT, DataPermissionEnumsName.V2_CLUSTER_MANAGEMENT_OPERATION);

        String noneTok = seed.seedAccessToken(noPerm);
        String viewTok = seed.seedAccessToken(viewer);
        String opTok = seed.seedAccessToken(operator);

        com.tapdata.tm.ws.Stage8ATm05Support.withPermissionService(agentGroupController,
                com.tapdata.tm.ws.Stage8ATm05Support.roleAwarePermissionService(mongoTemplate), () -> {
                    assertEquals("NotAuthorized", parseJson(httpGet("/api/agent-group", browserHeaders(noneTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpGet("/api/agent-group/findOne", browserHeaders(noneTok)).body()).path("code").asText());

                    assertEquals("ok", parseJson(httpGet("/api/agent-group", browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/agent-group/create-group",
                            toJson(Map.of("name", "denied")), browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/agent-group/update-group",
                            toJson(Map.of("groupId", "x", "name", "y")), browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/agent-group/add-agent",
                            toJson(Map.of("groupId", "x", "agentId", "y")), browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/agent-group/remove-agent",
                            toJson(Map.of("groupId", "x", "agentId", "y")), browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpPostJson("/api/agent-group/batch-modify", "{}", browserHeaders(viewTok)).body()).path("code").asText());
                    assertEquals("NotAuthorized", parseJson(httpRequest("DELETE", "/api/agent-group/" + new ObjectId().toHexString(), null, browserHeaders(viewTok)).body()).path("code").asText());

                    String opGroup = uniqueGroupName("10op");
                    JsonNode created = parseJson(httpPostJson("/api/agent-group/create-group",
                            toJson(Map.of("name", opGroup)), browserHeaders(opTok)).body());
                    assertEquals("ok", created.path("code").asText());
                });
    }
}
