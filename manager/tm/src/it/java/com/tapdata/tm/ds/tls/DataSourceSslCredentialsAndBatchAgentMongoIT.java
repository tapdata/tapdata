package com.tapdata.tm.ds.tls;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.agent.dto.AgentGroupDto;
import com.tapdata.tm.agent.dto.AgentToGroupDto;
import com.tapdata.tm.agent.dto.GroupDto;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.externalStorage.ExternalStorageType;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentCheckRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentConflictReport;
import com.tapdata.tm.ds.dto.ConnectionTaskAgentRequest;
import com.tapdata.tm.ds.dto.ConnectionTaskAgentResult;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.ds.service.impl.ConnectionAgentConflictService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.group.handler.ResourceHandler;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.userLog.constant.Operation;
import io.tapdata.testsupport.crypto.TestTlsMaterials;
import io.tapdata.testsupport.stub.InProcessHttpMockServer;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

/**
 * TM-06.6（tapdata/tapdata-baseit#36，PR 改动触发，L1 真 Mongo）：
 * 批量设置连接 Agent/Network Tag 落库与审计、参数/权限边界、任务/校验冲突检测与任务策略批量修复（含 CAS revision）、
 * 数据源 SSL 私钥加密落库/浏览器脱敏/ACCESS_CODE 豁免、编辑与 upsert 保留 SSL 防掩码污染、
 * 工程包导出剥离/覆盖导入保留（含 Vault/Secrets 注入）以及外部存储 SSL 掩码还原。
 */
@Tag("tm-l1")
@DisplayName("TM-06.6 数据源 SSL 凭据安全、外部存储掩码与批量 Agent/Network Tag（L1 真 Mongo）")
class DataSourceSslCredentialsAndBatchAgentMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private DataSourceService dataSourceService;

    @Autowired
    private DataSourceRepository dataSourceRepository;

    @Autowired
    private AgentGroupService agentGroupService;

    @Autowired
    private ConnectionAgentConflictService conflictService;

    @Autowired
    private ExternalStorageService externalStorageService;

    @Autowired
    private com.tapdata.tm.userLog.aop.DatasourceAop datasourceAop;

    private final List<ObjectId> cleanupAgentGroups = new ArrayList<>();
    private final List<String> cleanupUserLogParam1 = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
    }

    @AfterEach
    void tearDownExtras() {
        for (ObjectId gid : cleanupAgentGroups) {
            mongoTemplate.getCollection("AgentGroup").deleteMany(new Document("_id", gid));
        }
        cleanupAgentGroups.clear();
        for (String p1 : cleanupUserLogParam1) {
            mongoTemplate.getCollection("UserLogs").deleteMany(new Document("parameter1", p1));
        }
        cleanupUserLogParam1.clear();
    }

    @Test
    @DisplayName("TM-06.6-01 批量设置数据源 Agent/Network 配置落库、状态重置与 UserLog BATCH_UPDATE/UPDATE 审计（TAP-12827）")
    void tm06_6_01_shouldBatchUpdateAgentSettingsResetStatusAndRecordAopUserLog() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls01-" + tag);
        String agent1 = "ag-b01-1-" + tag;
        String agent2 = "ag-b01-2-" + tag;
        seed.seedOnlineWorker(agent1, admin.user());
        seed.seedOnlineWorker(agent2, admin.user());
        String groupId = seedAgentGroup("grp-01-" + tag, List.of(agent1, agent2), admin.user());

        ObjectId c1 = seedConnectionWithTestState("c01-a-" + tag, admin.user());
        ObjectId c2 = seedConnectionWithTestState("c01-b-" + tag, admin.user());
        String pairParam1 = c1.toHexString() + "," + c2.toHexString();
        cleanupUserLogParam1.add(pairParam1);
        cleanupUserLogParam1.add(c1.toHexString());

        // 1. 批量 2 个连接切换为引擎组 + priorityProcessId -> 原子落库、status=invalid、unset testTime/errorMsg、记 BATCH_UPDATE
        String groupReq = MAPPER.writeValueAsString(Map.of(
                "requestId", "req-grp-" + tag,
                "connectionIds", List.of(c1.toHexString(), c2.toHexString()),
                "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name(),
                        "accessNodeProcessId", groupId,
                        "priorityProcessId", agent1
                )
        ));
        HttpResponse<String> respGroup = httpPatchJson("/api/Connections/batch-agent-settings", groupReq, admin.bearerHeaders());
        assertEquals(200, respGroup.statusCode(), respGroup.body());
        JsonNode grpData = MAPPER.readTree(respGroup.body()).path("data");
        assertEquals(2L, grpData.path("updatedCount").asLong(), respGroup.body());

        for (ObjectId cid : List.of(c1, c2)) {
            Document doc = seed.findDocById(TmTestData.COLL_CONNECTIONS, cid);
            assertAll("引擎组批量落库与状态重置",
                    () -> assertEquals(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name(), doc.getString("accessNodeType")),
                    () -> assertEquals(groupId, doc.getString("accessNodeProcessId")),
                    () -> assertEquals(agent1, doc.getString("priorityProcessId")),
                    () -> assertEquals(DataSourceEntity.STATUS_INVALID, doc.getString("status")),
                    () -> assertFalse(doc.containsKey("testTime"), "testTime 必须被 $unset"),
                    () -> assertFalse(doc.containsKey("errorMsg"), "errorMsg 必须被 $unset")
            );
        }
        // 验证统一审计切面 @Audited(DATASOURCE_UPDATE_AGENT) 已将批量更新落盘至真 MongoDB UserLogs
        Document auditBatch = mongoTemplate.getCollection("UserLogs")
                .find(new Document("action", "datasource.update_agent").append("user_id", admin.user().getUserId()))
                .sort(new Document("_id", -1)).first();
        assertNotNull(auditBatch, "PATCH /api/Connections/batch-agent-settings 必须落盘 datasource.update_agent 审计记录");

        // 直接验证 DatasourceAop#afterBatchUpdateAgentSettings 在 updatedCount > 1 记 BATCH_UPDATE、== 1 记 UPDATE
        com.tapdata.tm.userLog.service.UserLogService capturingLogSvc =
                org.mockito.Mockito.mock(com.tapdata.tm.userLog.service.UserLogService.class);
        List<Operation> recordedOps = new ArrayList<>();
        org.mockito.Mockito.doAnswer(inv -> {
            recordedOps.add(inv.getArgument(1));
            return null;
        }).when(capturingLogSvc).addUserLog(any(), any(), any(UserDetail.class), any(), any());
        com.tapdata.tm.userLog.aop.DatasourceAop aopProbe = new com.tapdata.tm.userLog.aop.DatasourceAop();
        ReflectionTestUtils.setField(aopProbe, "userLogService", capturingLogSvc);
        ReflectionTestUtils.setField(aopProbe, "dataSourceService", dataSourceService);
        org.springframework.mock.web.MockHttpServletRequest browserReq = new org.springframework.mock.web.MockHttpServletRequest();
        browserReq.addHeader("User-Agent", DEFAULT_BROWSER_USER_AGENT);
        org.springframework.web.context.request.RequestContextHolder.setRequestAttributes(
                new org.springframework.web.context.request.ServletRequestAttributes(browserReq));
        try {
            org.aspectj.lang.JoinPoint jpMulti = org.mockito.Mockito.mock(org.aspectj.lang.JoinPoint.class);
            BatchUpdateAgentSettingsRequest rMulti = new BatchUpdateAgentSettingsRequest();
            rMulti.setRequestId("aop-multi-" + tag);
            org.mockito.Mockito.when(jpMulti.getArgs()).thenReturn(new Object[]{rMulti, admin.user()});
            com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse resMulti = new com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse();
            resMulti.setUpdatedCount(2L);
            resMulti.setUpdatedConnectionIds(List.of(c1.toHexString(), c2.toHexString()));
            aopProbe.afterBatchUpdateAgentSettings(jpMulti, resMulti);

            com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse resSingle = new com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse();
            resSingle.setUpdatedCount(1L);
            resSingle.setUpdatedConnectionIds(List.of(c1.toHexString()));
            aopProbe.afterBatchUpdateAgentSettings(jpMulti, resSingle);
        } finally {
            org.springframework.web.context.request.RequestContextHolder.resetRequestAttributes();
        }
        assertEquals(List.of(Operation.BATCH_UPDATE, Operation.UPDATE), recordedOps,
                "DatasourceAop 必须在 updatedCount>1 记 BATCH_UPDATE、==1 记 UPDATE");

        // 2. 单个连接切换为指定单引擎 -> 落库并再切为自动分配
        String singleReq = MAPPER.writeValueAsString(Map.of(
                "requestId", "req-single-" + tag,
                "connectionIds", List.of(c1.toHexString()),
                "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(),
                        "accessNodeProcessId", agent2
                )
        ));
        HttpResponse<String> respSingle = httpPatchJson("/api/Connections/batch-agent-settings", singleReq, admin.bearerHeaders());
        assertEquals(1L, MAPPER.readTree(respSingle.body()).path("data").path("updatedCount").asLong(), respSingle.body());
        Document singleDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, c1);
        assertEquals(agent2, singleDoc.getString("accessNodeProcessId"));
        assertEquals(List.of(agent2), singleDoc.getList("accessNodeProcessIdList", String.class));

        // 3. 切回 AUTOMATIC_PLATFORM_ALLOCATION
        String autoReq = MAPPER.writeValueAsString(Map.of(
                "requestId", "req-auto-" + tag,
                "connectionIds", List.of(c1.toHexString()),
                "settings", Map.of("accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())
        ));
        assertEquals("ok", MAPPER.readTree(httpPatchJson("/api/Connections/batch-agent-settings", autoReq, admin.bearerHeaders()).body())
                .path("code").asText());
        assertNull(seed.findDocById(TmTestData.COLL_CONNECTIONS, c1).getString("accessNodeProcessId"));
    }

    @Test
    @DisplayName("TM-06.6-02 批量 Agent 设置参数边界、单引擎误传 priorityProcessId 与跨租户连接拦截（TAP-12827）")
    void tm06_6_02_shouldRejectInvalidBatchAgentParamsPriorityMismatchAndCrossTenantConnections() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        MultiTenantAuthFixture.Identity userA = tenants.tenantA();
        MultiTenantAuthFixture.Identity userB = tenants.tenantB();

        String agentInGroup = "ag-b02-in-" + tag;
        String agentOutside = "ag-b02-out-" + tag;
        seed.seedOnlineWorker(agentInGroup, userA.user());
        seed.seedOnlineWorker(agentOutside, userA.user());
        String groupId = seedAgentGroup("grp-02-" + tag, List.of(agentInGroup), userA.user());

        ObjectId connA = seedConnectionWithTestState("c02-a-" + tag, userA.user());
        ObjectId connB = seedConnectionWithTestState("c02-b-" + tag, userB.user());

        // 1. connectionIds 为空 / 空白 / 重复 / 非法 ObjectId / 超 100 条
        List<String> overLimitIds = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            overLimitIds.add(new ObjectId().toHexString());
        }
        Map<String, Object> autoSettings = Map.of("accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
        List<Map<String, Object>> badPayloads = List.of(
                Map.of("connectionIds", List.of(), "settings", autoSettings),
                Map.of("connectionIds", List.of("   "), "settings", autoSettings),
                Map.of("connectionIds", List.of(connA.toHexString(), connA.toHexString()), "settings", autoSettings),
                Map.of("connectionIds", List.of("not-an-objectid"), "settings", autoSettings),
                Map.of("connectionIds", overLimitIds, "settings", autoSettings),
                Map.of("connectionIds", List.of(connA.toHexString()), "settings", Map.of("accessNodeType", "INVALID_MODE")),
                // 单引擎模式误传 priorityProcessId
                Map.of("connectionIds", List.of(connA.toHexString()), "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(),
                        "accessNodeProcessId", agentInGroup,
                        "priorityProcessId", agentInGroup
                )),
                // 引擎组模式传组外 priorityProcessId
                Map.of("connectionIds", List.of(connA.toHexString()), "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name(),
                        "accessNodeProcessId", groupId,
                        "priorityProcessId", agentOutside
                ))
        );
        for (Map<String, Object> bad : badPayloads) {
            HttpResponse<String> r = httpPatchJson("/api/Connections/batch-agent-settings",
                    MAPPER.writeValueAsString(bad), userA.bearerHeaders());
            assertEquals("IllegalArgument", MAPPER.readTree(r.body()).path("code").asText(),
                    "非法入参必须抛 IllegalArgument: " + r.body());
        }

        // 2. 包含他租户连接 connB -> 抛 Datasource.NotFound 且己方 connA 零更新
        String crossReq = MAPPER.writeValueAsString(Map.of(
                "connectionIds", List.of(connA.toHexString(), connB.toHexString()),
                "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(),
                        "accessNodeProcessId", agentInGroup
                )
        ));
        HttpResponse<String> crossResp = httpPatchJson("/api/Connections/batch-agent-settings", crossReq, userA.bearerHeaders());
        assertEquals("Datasource.NotFound", MAPPER.readTree(crossResp.body()).path("code").asText(), crossResp.body());
        assertEquals("ready", seed.findDocById(TmTestData.COLL_CONNECTIONS, connA).getString("status"),
                "整批拒绝后己方连接不得被部分更新");
    }

    @Test
    @DisplayName("TM-06.6-03 批量修改连接 Agent 前置任务/校验冲突报告、blockedReason 分类与写入阻断（TAP-12827）")
    void tm06_6_03_shouldReportCategorizedConflictsAndBlockBatchAgentUpdate() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls03-" + tag);
        String ag1 = "ag-c03-1-" + tag;
        String ag2 = "ag-c03-2-" + tag;
        seed.seedOnlineWorker(ag1, admin.user());
        seed.seedOnlineWorker(ag2, admin.user());

        ObjectId connSrc = seedConnectionWithTestState("c03-src-" + tag, admin.user());
        ObjectId connTgt = seedConnectionWithTestState("c03-tgt-" + tag, admin.user());
        ObjectId connPinnedAg1 = seedConnectionWithTestState("c03-pin-" + tag, admin.user());
        // connPinnedAg1 锁定到 ag1，当把 connSrc 改为 ag2 时，引用两者的任务将触发 Task.SourceAgentConflict
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", connPinnedAg1),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", ag1)
                        .append("accessNodeProcessIdList", List.of(ag1))));

        // 1. 活跃 running 任务（任务绑定 ag1，与 proposed ag2 冲突 -> blockedReason=task_active）
        ObjectId activeTaskId = seed.seedMigrateTask(seed.uniqueName("c03-active"), TaskDto.STATUS_RUNNING,
                connSrc, connTgt, List.of("t1"), admin.user());
        pinTaskAgent(activeTaskId, ag1);

        // 2. 两源连接互不兼容任务（connSrc->ag2 vs connPinnedAg1->ag1 -> blockedReason=connection_conflict）
        ObjectId connConflictTaskId = seed.seedMigrateTask(seed.uniqueName("c03-connconf"), TaskDto.STATUS_STOP,
                connSrc, connPinnedAg1, List.of("t1"), admin.user());

        // 3. 数据校验任务引用 connSrc 且 connPinnedAg1 -> blockedReason=unsupported_policy
        ObjectId inspectId = seed.seedInspect(seed.uniqueName("c03-insp"), activeTaskId.toHexString(), "manual", "row_count", admin.user());
        mongoTemplate.getCollection(TmTestData.COLL_INSPECT).updateOne(
                new Document("_id", inspectId),
                new Document("$set", new Document("tasks", List.of(new Document()
                        .append("source", new Document("connectionId", connSrc.toHexString()))
                        .append("target", new Document("connectionId", connPinnedAg1.toHexString()))))));

        // 4. POST /api/Connections/agent-settings-conflicts 校验分页报告与 blockedReason 分类
        Map<String, Object> checkPayload = Map.of(
                "connectionIds", List.of(connSrc.toHexString()),
                "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(),
                        "accessNodeProcessId", ag2
                ),
                "skip", 0,
                "limit", 10
        );
        HttpResponse<String> checkResp = httpPostJson("/api/Connections/agent-settings-conflicts",
                MAPPER.writeValueAsString(checkPayload), admin.bearerHeaders());
        assertEquals(200, checkResp.statusCode(), checkResp.body());
        JsonNode report = MAPPER.readTree(checkResp.body()).path("data");
        assertTrue(report.path("hasConflicts").asBoolean(), checkResp.body());
        assertEquals(3L, report.path("total").asLong(), checkResp.body());

        Map<String, JsonNode> itemById = new LinkedHashMap<>();
        for (JsonNode item : report.path("items")) {
            itemById.put(item.path("id").asText(), item);
        }
        assertAll("冲突报告准确区分 task_active / connection_conflict 及 inspect 不可编辑冲突",
                () -> assertEquals("task_active", itemById.get(activeTaskId.toHexString()).path("blockedReason").asText()),
                () -> assertEquals("connection_conflict", itemById.get(connConflictTaskId.toHexString()).path("blockedReason").asText()),
                () -> assertEquals("inspect", itemById.get(inspectId.toHexString()).path("syncType").asText()),
                () -> assertFalse(itemById.get(inspectId.toHexString()).path("editable").asBoolean()),
                () -> assertEquals("connection_conflict", itemById.get(inspectId.toHexString()).path("blockedReason").asText())
        );

        // 分页校验：limit=1, skip=1 只返 1 条且 total=3
        Map<String, Object> pagePayload = new LinkedHashMap<>(checkPayload);
        pagePayload.put("skip", 1);
        pagePayload.put("limit", 1);
        JsonNode pageReport = MAPPER.readTree(httpPostJson("/api/Connections/agent-settings-conflicts",
                MAPPER.writeValueAsString(pagePayload), admin.bearerHeaders()).body()).path("data");
        assertEquals(3L, pageReport.path("total").asLong());
        assertEquals(1, pageReport.path("items").size());

        // 5. 无查看权任务仅累加 hiddenCount 不泄名 & 无编辑权任务标记 no_edit_permission
        Map<String, DataSourceConnectionDto> overrides = Map.of(connSrc.toHexString(), proposedConn(connSrc, ag2));
        ConnectionAgentConflictService noViewConflict = cloneConflictServiceWithOverrides(false, true);
        ConnectionAgentConflictReport hiddenReport = noViewConflict.findConflicts(overrides, admin.user(), 0, 10);
        assertTrue(hiddenReport.isHasConflicts());
        assertEquals(3L, hiddenReport.getHiddenCount());
        assertTrue(hiddenReport.getItems().isEmpty(), "无查看权任务不得泄名到 items");

        ConnectionAgentConflictService noEditConflict = cloneConflictServiceWithOverrides(true, false);
        ConnectionAgentConflictReport noEditReport = noEditConflict.findConflicts(overrides, admin.user(), 0, 10);
        assertTrue(noEditReport.getItems().stream().allMatch(i -> "no_edit_permission".equals(i.getBlockedReason())));

        // 6. 直接调 PATCH /api/Connections/batch-agent-settings 抛 Datasource.AgentTaskConflict 且连接零改动
        HttpResponse<String> blockedPatch = httpPatchJson("/api/Connections/batch-agent-settings",
                MAPPER.writeValueAsString(checkPayload), admin.bearerHeaders());
        assertEquals("Datasource.AgentTaskConflict", MAPPER.readTree(blockedPatch.body()).path("code").asText(), blockedPatch.body());
        assertEquals("ready", seed.findDocById(TmTestData.COLL_CONNECTIONS, connSrc).getString("status"),
                "冲突阻断后连接必须零改动");
    }

    @Test
    @DisplayName("TM-06.6-04 冲突任务 Agent 策略批量修复、乐观锁 revision CAS 与活跃任务保护（TAP-12827）")
    void tm06_6_04_shouldUpdateConflictTaskAgentsWithRevisionCasAndActiveTaskProtection() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls04-" + tag);
        String ag1 = "ag-c04-1-" + tag;
        String ag2 = "ag-c04-2-" + tag;
        seed.seedOnlineWorker(ag1, admin.user());
        seed.seedOnlineWorker(ag2, admin.user());

        ObjectId connSrc = seedConnectionWithTestState("c04-src-" + tag, admin.user());
        ObjectId connTgt = seedConnectionWithTestState("c04-tgt-" + tag, admin.user());
        ObjectId connUnrelated = seedConnectionWithTestState("c04-unrel-" + tag, admin.user());

        // 1. 可编辑停机任务（带 attrs，修复后写 attrs.sourceAgentPolicyInherited=false）
        ObjectId stopTaskId = seed.seedMigrateTask(seed.uniqueName("c04-stop"), TaskDto.STATUS_STOP,
                connSrc, connTgt, List.of("t1"), admin.user());
        pinTaskAgent(stopTaskId, ag1);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", stopTaskId),
                new Document("$set", new Document("attrs", new Document("sourceAgentPolicyInherited", true))));
        long stopRevision = seed.findTaskDoc(stopTaskId).getDate("last_updated").getTime();

        // 2. 活跃运行中任务 -> failures(IllegalArgument)
        ObjectId runningTaskId = seed.seedMigrateTask(seed.uniqueName("c04-run"), TaskDto.STATUS_RUNNING,
                connSrc, connTgt, List.of("t1"), admin.user());
        pinTaskAgent(runningTaskId, ag1);
        long runRevision = seed.findTaskDoc(runningTaskId).getDate("last_updated").getTime();

        // 3. 过期 revision 任务 -> failures(IllegalArgument)
        ObjectId staleRevTaskId = seed.seedMigrateTask(seed.uniqueName("c04-stale"), TaskDto.STATUS_STOP,
                connSrc, connTgt, List.of("t1"), admin.user());
        pinTaskAgent(staleRevTaskId, ag1);

        // 4. 未引用目标连接的任务 -> failures(IllegalArgument)
        ObjectId unrelatedTaskId = seed.seedMigrateTask(seed.uniqueName("c04-unrel"), TaskDto.STATUS_STOP,
                connUnrelated, connTgt, List.of("t1"), admin.user());
        pinTaskAgent(unrelatedTaskId, ag1);
        long unrelRevision = seed.findTaskDoc(unrelatedTaskId).getDate("last_updated").getTime();

        Map<String, Object> req = Map.of(
                "connectionIds", List.of(connSrc.toHexString()),
                "settings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name(),
                        "accessNodeProcessId", ag2
                ),
                "taskSettings", Map.of(
                        "accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name()
                ),
                "taskEdits", List.of(
                        Map.of("id", stopTaskId.toHexString(), "revision", stopRevision),
                        Map.of("id", runningTaskId.toHexString(), "revision", runRevision),
                        Map.of("id", staleRevTaskId.toHexString(), "revision", 123456L),
                        Map.of("id", unrelatedTaskId.toHexString(), "revision", unrelRevision)
                )
        );
        HttpResponse<String> resp = httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                MAPPER.writeValueAsString(req), admin.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        JsonNode data = MAPPER.readTree(resp.body()).path("data");

        assertEquals(1, data.path("updatedTaskIds").size(), resp.body());
        assertEquals(stopTaskId.toHexString(), data.path("updatedTaskIds").get(0).asText());
        assertEquals(3, data.path("failures").size(), resp.body());
        for (JsonNode f : data.path("failures")) {
            assertEquals("IllegalArgument", f.path("code").asText());
        }

        Document updatedStopDoc = seed.findTaskDoc(stopTaskId);
        assertAll("停机任务更新策略成功并置 sourceAgentPolicyInherited=false，其余任务零修改",
                () -> assertEquals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), updatedStopDoc.getString("accessNodeType")),
                () -> assertEquals(Boolean.FALSE, updatedStopDoc.get("attrs", Document.class).getBoolean("sourceAgentPolicyInherited")),
                () -> assertEquals(ag1, seed.findTaskDoc(runningTaskId).getString("accessNodeProcessId")),
                () -> assertEquals(ag1, seed.findTaskDoc(staleRevTaskId).getString("accessNodeProcessId")),
                () -> assertEquals(ag1, seed.findTaskDoc(unrelatedTaskId).getString("accessNodeProcessId"))
        );

        // 5. 重复任务 ID 与超 100 条整体抛 IllegalArgument
        Map<String, Object> dupReq = new LinkedHashMap<>(req);
        dupReq.put("taskEdits", List.of(
                Map.of("id", stopTaskId.toHexString(), "revision", stopRevision),
                Map.of("id", stopTaskId.toHexString(), "revision", stopRevision)
        ));
        assertEquals("IllegalArgument", MAPPER.readTree(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                MAPPER.writeValueAsString(dupReq), admin.bearerHeaders()).body()).path("code").asText());

        List<Map<String, Object>> over100Edits = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            over100Edits.add(Map.of("id", new ObjectId().toHexString(), "revision", 1L));
        }
        Map<String, Object> overReq = new LinkedHashMap<>(req);
        overReq.put("taskEdits", over100Edits);
        assertEquals("IllegalArgument", MAPPER.readTree(httpPostJson("/api/Connections/agent-settings-conflicts/tasks",
                MAPPER.writeValueAsString(overReq), admin.bearerHeaders()).body()).path("code").asText());
    }

    @Test
    @DisplayName("TM-06.6-05 数据源 SSL 私钥/口令加密落库、浏览器响应脱敏掩码与 ACCESS_CODE 会话豁免（TAP-13439）")
    void tm06_6_05_shouldEncryptSslSecretsAtRestMaskForBrowserAndExemptAccessCodeSession() throws Exception {
        String tag = shortTag();
        TestTlsMaterials.TlsBundle pki = TestTlsMaterials.defaultSelfSignedPki();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls05-" + tag);
        String browserToken = seedTokenWithAuthType(admin.user(), AuthType.USERNAME_LOGIN.getValue());
        String accessCodeToken = seedTokenWithAuthType(admin.user(), AuthType.ACCESS_CODE.getValue());
        String dbType = seedSimpleDbDefinition("ItSslDb_" + tag);

        String realKey = pki.clientKeyPem();
        String realPass = "TopSecretSslPass#" + tag;
        String realNestedPass = "NestedKeyPass#" + tag;
        String realCa = pki.caCertPem();

        Map<String, Object> createPayload = new LinkedHashMap<>();
        createPayload.put("name", seed.uniqueName("ssl05"));
        createPayload.put("database_type", dbType);
        createPayload.put("connection_type", "source_and_target");
        createPayload.put("pdkType", "pdk");
        createPayload.put("pdkHash", "hash-" + dbType);
        createPayload.put("sslKey", realKey);
        createPayload.put("sslPass", realPass);
        createPayload.put("config", Map.of(
                "host", "127.0.0.1",
                "sslCA", realCa,
                "sslKey", realKey,
                "sslPass", realPass,
                "nestedTls", Map.of("sslKeyPassword", realNestedPass, "sslCA", realCa)
        ));

        HttpResponse<String> postResp = httpPostJson("/api/Connections", MAPPER.writeValueAsString(createPayload),
                bearerHeaders(browserToken));
        assertEquals(200, postResp.statusCode(), postResp.body());
        JsonNode postData = MAPPER.readTree(postResp.body()).path("data");
        String connIdStr = postData.path("id").asText();
        assertTrue(ObjectId.isValid(connIdStr), postResp.body());
        ObjectId connId = new ObjectId(connIdStr);
        seed.track(TmTestData.COLL_CONNECTIONS, connId);

        // 1. 旁路直查 MongoDB 原始文档：config==null，密文存于 encryptConfig，绝无明文私钥/口令泄露
        Document rawMongo = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        assertAll("Mongo 原始文档密文落库红线",
                () -> assertNull(rawMongo.get("config"), "保存后 Mongo 文档 config 必须为 null"),
                () -> assertNotNull(rawMongo.getString("encryptConfig"), "加密配置必须落入 encryptConfig"),
                () -> ItAssertions.assertNoSecretLeaked(rawMongo.getString("encryptConfig"), realKey, realPass, realNestedPass)
        );

        // 2. 普通浏览器会话（POST / GET /{id} / GET list）返回脱敏 '******'，非敏感 sslCA 原样返回
        HttpResponse<String> getBrowser = httpGet("/api/Connections/" + connIdStr, bearerHeaders(browserToken));
        ItAssertions.assertNoSecretLeaked(postResp.body(), realKey, realPass, realNestedPass);
        ItAssertions.assertNoSecretLeaked(getBrowser.body(), realKey, realPass, realNestedPass);
        JsonNode browserData = MAPPER.readTree(getBrowser.body()).path("data");
        assertAll("浏览器会话脱敏掩码且保留 sslCA",
                () -> assertEquals("******", browserData.path("sslKey").asText()),
                () -> assertEquals("******", browserData.path("sslPass").asText()),
                () -> assertEquals("******", browserData.at("/config/sslKey").asText()),
                () -> assertEquals("******", browserData.at("/config/sslPass").asText()),
                () -> assertEquals("******", browserData.at("/config/nestedTls/sslKeyPassword").asText()),
                () -> assertEquals(realCa, browserData.at("/config/sslCA").asText())
        );

        // 3. ACCESS_CODE 机器会话返回未脱敏真实解密值
        HttpResponse<String> getAccessCode = httpGet("/api/Connections/" + connIdStr, bearerHeaders(accessCodeToken));
        JsonNode acData = MAPPER.readTree(getAccessCode.body()).path("data");
        assertAll("ACCESS_CODE 会话豁免返回真实解密凭据",
                () -> assertEquals(realKey, acData.at("/config/sslKey").asText()),
                () -> assertEquals(realPass, acData.at("/config/sslPass").asText()),
                () -> assertEquals(realNestedPass, acData.at("/config/nestedTls/sslKeyPassword").asText())
        );
    }

    @Test
    @DisplayName("TM-06.6-06 数据源编辑/替换/upsertByWhere 保留既有 SSL 凭据并拦截 '******' 占位污染（TAP-13439）")
    void tm06_6_06_shouldPreserveStoredSslCredentialsOnMaskedEditAndRejectPlaceholderPollution() throws Exception {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls06-" + tag);
        String browserToken = seedTokenWithAuthType(admin.user(), AuthType.USERNAME_LOGIN.getValue());
        String accessCodeToken = seedTokenWithAuthType(admin.user(), AuthType.ACCESS_CODE.getValue());
        String dbType = seedSimpleDbDefinition("ItSslEdit_" + tag);

        String realKey = "-----BEGIN PRIVATE KEY-----\nREAL-KEY-" + tag + "\n-----END PRIVATE KEY-----";
        String realPass = "RealPass-" + tag;
        String realNestedKey = "-----BEGIN PRIVATE KEY-----\nNESTED-KEY-" + tag + "\n-----END PRIVATE KEY-----";
        String connName = seed.uniqueName("ssl06");

        Map<String, Object> createPayload = new LinkedHashMap<>();
        createPayload.put("name", connName);
        createPayload.put("database_type", dbType);
        createPayload.put("connection_type", "source_and_target");
        createPayload.put("pdkType", "pdk");
        createPayload.put("pdkHash", "hash-" + dbType);
        createPayload.put("sslKey", realKey);
        createPayload.put("sslPass", realPass);
        createPayload.put("config", Map.of(
                "host", "10.0.0.1",
                "sslKey", realKey,
                "sslPass", realPass,
                "tlsBlock", Map.of("sslKey", realNestedKey, "sslCA", "CERT-NESTED")
        ));
        String connIdStr = MAPPER.readTree(httpPostJson("/api/Connections", MAPPER.writeValueAsString(createPayload),
                bearerHeaders(browserToken)).body()).path("data").path("id").asText();
        ObjectId connId = new ObjectId(connIdStr);
        seed.track(TmTestData.COLL_CONNECTIONS, connId);

        // 1. PATCH /api/Connections 与 PUT /api/Connections 提交 '******' 并省略 nested tlsBlock -> 自动还原真实凭据，Mongo 绝不落入 '******'
        Map<String, Object> patchPayload = new LinkedHashMap<>();
        patchPayload.put("id", connIdStr);
        patchPayload.put("name", connName);
        patchPayload.put("database_type", dbType);
        patchPayload.put("connection_type", "source_and_target");
        patchPayload.put("pdkType", "pdk");
        patchPayload.put("pdkHash", "hash-" + dbType);
        patchPayload.put("sslKey", "******");
        patchPayload.put("sslPass", "******");
        patchPayload.put("config", Map.of("host", "10.0.0.2", "sslKey", "******", "sslPass", "******"));

        HttpResponse<String> patchResp = httpPatchJson("/api/Connections",
                MAPPER.writeValueAsString(patchPayload), bearerHeaders(browserToken));
        assertEquals("ok", MAPPER.readTree(patchResp.body()).path("code").asText(), patchResp.body());

        DataSourceConnectionDto afterPatch = dataSourceService.findById(connId, admin.user());
        assertNotNull(afterPatch);
        assertAll("PATCH /api/Connections 提交占位符且省略嵌套 TLS 块时完整还原真实凭据",
                () -> assertEquals("10.0.0.2", afterPatch.getConfig().get("host")),
                () -> assertEquals(realKey, afterPatch.getConfig().get("sslKey")),
                () -> assertEquals(realPass, afterPatch.getConfig().get("sslPass")),
                () -> assertEquals(realKey, afterPatch.getSslKey()),
                () -> assertEquals(realPass, afterPatch.getSslPass()),
                () -> assertEquals(realNestedKey, ((Map<?, ?>) afterPatch.getConfig().get("tlsBlock")).get("sslKey"))
        );

        // PUT /api/Connections (replaceBrowserConnection) 同样还原真实 SSL 凭据（携带租户归属避免 replaceSet 置空 customId）
        Map<String, Object> putPayload = new LinkedHashMap<>(patchPayload);
        putPayload.put("customId", admin.user().getCustomerId());
        putPayload.put("user_id", admin.user().getUserId());
        putPayload.put("config", Map.of("host", "10.0.0.3", "sslKey", "******", "sslPass", "******"));
        HttpResponse<String> putRootResp = httpPutJson("/api/Connections",
                MAPPER.writeValueAsString(putPayload), bearerHeaders(browserToken));
        assertEquals("ok", MAPPER.readTree(putRootResp.body()).path("code").asText(), putRootResp.body());
        DataSourceConnectionDto afterPut = dataSourceService.findById(connId, admin.user());
        assertNotNull(afterPut);
        assertAll("PUT /api/Connections (replaceBrowserConnection) 提交占位符完整还原真实凭据",
                () -> assertEquals("10.0.0.3", afterPut.getConfig().get("host")),
                () -> assertEquals(realKey, afterPut.getConfig().get("sslKey")),
                () -> assertEquals(realPass, afterPut.getConfig().get("sslPass")),
                () -> assertEquals(realNestedKey, ((Map<?, ?>) afterPut.getConfig().get("tlsBlock")).get("sslKey"))
        );

        // 2. 新建连接 / 浏览器 upsertWithWhere / 浏览器 $set 提交 '******' -> 抛 Datasource.SslCredentialRequired
        Map<String, Object> maskedNew = new LinkedHashMap<>(createPayload);
        maskedNew.put("name", seed.uniqueName("ssl06-new"));
        maskedNew.put("config", Map.of("host", "10.0.0.3", "sslKey", "******"));
        HttpResponse<String> newMaskedResp = httpPostJson("/api/Connections",
                MAPPER.writeValueAsString(maskedNew), bearerHeaders(browserToken));
        assertEquals("Datasource.SslCredentialRequired",
                MAPPER.readTree(newMaskedResp.body()).path("code").asText(), newMaskedResp.body());

        // 浏览器会话调 upsertWithWhere 与 POST /api/Connections/update 提交 '******'：
        // 业务层确实拒绝写入且库中原私钥完好，但 DatasourceAop#afterUpdateByWherePointcut(L136) 对两者的 3 参数方法均使用 @After 且硬编码 args[3]，
        // 抛 ArrayIndexOutOfBoundsException 将 BizException("Datasource.SslCredentialRequired") 覆盖为 SystemError
        HttpResponse<String> upsertMaskedResp = httpPostJson(
                "/api/Connections/upsertWithWhere?where=" + enc("{\"_id\":\"" + connIdStr + "\"}"),
                MAPPER.writeValueAsString(Map.of("name", connName, "config", Map.of("sslKey", "******"))),
                bearerHeaders(browserToken));
        HttpResponse<String> setMaskedResp = httpPostJson(
                "/api/Connections/update?where=" + enc("{\"_id\":\"" + connIdStr + "\"}"),
                "{\"$set\":{\"config.sslKey\":\"******\"}}",
                bearerHeaders(browserToken));
        assertEquals(realKey, dataSourceService.findById(connId, admin.user()).getConfig().get("sslKey"),
                "被拦截后 MongoDB 中的真实私钥必须完好未受污染");
        String upsertMaskedCode = MAPPER.readTree(upsertMaskedResp.body()).path("code").asText();
        String setMaskedCode = MAPPER.readTree(setMaskedResp.body()).path("code").asText();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#36/TM-DEF-TBD-5B-20",
                "DatasourceAop#afterUpdateByWherePointcut(L136) 对 3 参数 upsertByWhere/updateByWhere 使用 @After 且硬编码 args[3]，抛 ArrayIndexOutOfBoundsException 覆盖 Datasource.SslCredentialRequired",
                "Datasource.SslCredentialRequired",
                () -> {
                    assertEquals("Datasource.SslCredentialRequired", upsertMaskedCode,
                            "浏览器 upsertWithWhere 传掩码必须返回 Datasource.SslCredentialRequired，实际=" + upsertMaskedResp.body());
                    assertEquals("Datasource.SslCredentialRequired", setMaskedCode,
                            "浏览器 POST /api/Connections/update 传掩码必须返回 Datasource.SslCredentialRequired，实际=" + setMaskedResp.body());
                });

        // 3. ACCESS_CODE 局部更新提交含 '******' -> 自动剥离 '******' 保留原值并正常更新其他字段
        HttpResponse<String> acUpdateResp = httpPostJson(
                "/api/Connections/update?where=" + enc("{\"_id\":\"" + connIdStr + "\"}"),
                "{\"$set\":{\"config\":{\"host\":\"10.0.0.9\",\"sslKey\":\"******\",\"sslPass\":\"******\"}}}",
                bearerHeaders(accessCodeToken));
        assertEquals("ok", MAPPER.readTree(acUpdateResp.body()).path("code").asText(), acUpdateResp.body());
        DataSourceConnectionDto afterAc = dataSourceService.findById(connId, admin.user());
        assertEquals("10.0.0.9", afterAc.getConfig().get("host"));
        assertEquals(realKey, afterAc.getConfig().get("sslKey"), "ACCESS_CODE 更新必须剥离 '******' 保留原值");
        assertEquals(realPass, afterAc.getConfig().get("sslPass"));
    }

    @Test
    @DisplayName("TM-06.6-07 工程包导出剥离 SSL 私钥、覆盖导入保留目标凭据与外部 Secrets Manager 注入闭环（TAP-13439 / TAP-13024）")
    void tm06_6_07_shouldStripSslOnExportPreserveOnOverwriteImportAndInjectFromSecretsMock() throws Exception {
        String tag = shortTag();
        TestTlsMaterials.TlsBundle pki = TestTlsMaterials.defaultSelfSignedPki();
        String realKey = pki.clientKeyPem();
        String realPass = "ExportSecretPass#" + tag;
        String realNestedPass = "NestedExportPass#" + tag;

        // 1. 导出侧 maskSensitiveConfigFields -> 彻底剥离 sslKey / sslPass / sslKeyPassword，确保零泄露
        DataSourceEntity exported = new DataSourceEntity();
        exported.setName("EXPORT_PG_" + tag);
        exported.setConfig(new LinkedHashMap<>(Map.of(
                "host", "pg.src",
                "sslCA", pki.caCertPem(),
                "sslKey", realKey,
                "sslPass", realPass,
                "nested", new LinkedHashMap<>(Map.of("sslKeyPassword", realNestedPass, "mode", "verify-ca"))
        )));
        ReflectionTestUtils.invokeMethod(ResourceHandler.class, "maskSensitiveConfigFields", exported, (DataSourceDefinitionDto) null);
        String exportedJson = MAPPER.writeValueAsString(exported.getConfig());
        ItAssertions.assertNoSecretLeaked(exportedJson, realKey, realPass, realNestedPass);
        assertFalse(exported.getConfig().containsKey("sslKey"));
        assertFalse(exported.getConfig().containsKey("sslPass"));
        assertEquals(pki.caCertPem(), exported.getConfig().get("sslCA"), "非敏感 sslCA 应保留");

        // 2. 覆盖导入：导入包缺失 SSL 字段或带 '******' 占位符 -> 完整保留目标库既有 SSL 凭据
        DataSourceConnectionDto existingTarget = new DataSourceConnectionDto();
        existingTarget.setName("TARGET_PG_" + tag);
        existingTarget.setSslKey(realKey);
        existingTarget.setSslPass(realPass);
        existingTarget.setConfig(new LinkedHashMap<>(Map.of(
                "host", "pg.target",
                "sslCA", pki.caCertPem(),
                "sslKey", realKey,
                "sslPass", realPass,
                "nested", new LinkedHashMap<>(Map.of("sslKeyPassword", realNestedPass))
        )));

        DataSourceConnectionDto incomingMasked = new DataSourceConnectionDto();
        incomingMasked.setName("TARGET_PG_" + tag);
        incomingMasked.setSslKey("******");
        incomingMasked.setSslPass("******");
        incomingMasked.setConfig(new LinkedHashMap<>(Map.of(
                "host", "pg.new",
                "sslKey", "******",
                "nested", new LinkedHashMap<>(Map.of("mode", "verify-ca"))
        )));

        List<String> preserved = ReflectionTestUtils.invokeMethod(
                ResourceHandler.class, "restoreMissingSecretsFromExisting",
                incomingMasked, existingTarget, (DataSourceDefinitionDto) null);
        assertAll("覆盖导入完整还原目标环境 SSL 凭据且绝不保留占位符",
                () -> assertNotNull(preserved),
                () -> assertEquals(realKey, incomingMasked.getSslKey()),
                () -> assertEquals(realPass, incomingMasked.getSslPass()),
                () -> assertEquals(realKey, incomingMasked.getConfig().get("sslKey")),
                () -> assertEquals(realPass, incomingMasked.getConfig().get("sslPass")),
                () -> assertEquals(realNestedPass, ((Map<?, ?>) incomingMasked.getConfig().get("nested")).get("sslKeyPassword"))
        );

        // 3. 对接进程内 InProcessHttpMockServer 模拟外部 Secrets Manager HTTP 拉取 Vault 凭据并注入连接
        try (InProcessHttpMockServer secretsServer = InProcessHttpMockServer.startHttp()) {
            String vaultJson = MAPPER.writeValueAsString(Map.of(
                    "TARGET_PG_DSN", "jdbc:postgresql://vaultuser@vault-pg.internal:5432/prod_db",
                    "TARGET_PG_PASSWORD", "VaultRotatedPwd#" + tag
            ));
            secretsServer.whenGet("/v1/secret/data/tapdata",
                    InProcessHttpMockServer.ResponseSpec.json(200, vaultJson));

            HttpResponse<String> vaultResp = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create(secretsServer.url("/v1/secret/data/tapdata")))
                            .header("X-Vault-Token", "it-vault-token").GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, vaultResp.statusCode());
            @SuppressWarnings("unchecked")
            Map<String, String> vaultSecrets = MAPPER.readValue(vaultResp.body(), Map.class);

            DataSourceConnectionDto vaultConn = new DataSourceConnectionDto();
            vaultConn.setName("TARGET_PG");
            vaultConn.setConfig(new LinkedHashMap<>());
            DataSourceDefinitionDto pgDef = buildJdbcDefForVault();
            ResourceHandler.injectVaultSecretsToConnection(vaultConn, vaultSecrets, pgDef);

            assertAll("外部 Secrets Manager 拉取凭据准确注入连接",
                    () -> assertEquals("vault-pg.internal", vaultConn.getConfig().get("host")),
                    () -> assertEquals(5432, vaultConn.getConfig().get("port")),
                    () -> assertEquals("vaultuser", vaultConn.getConfig().get("user")),
                    () -> assertEquals("VaultRotatedPwd#" + tag, vaultConn.getConfig().get("password")),
                    () -> assertEquals("prod_db", vaultConn.getConfig().get("database"))
            );
        }
    }

    @Test
    @DisplayName("TM-06.6-08 ExternalStorage SSL 证书/私钥/口令落库、掩码更新自动还原与不存在目标拒绝（TAP-12619）")
    void tm06_6_08_shouldPersistExternalStorageSslRestoreMaskedUpdatesAndRejectUnknownTarget() {
        String tag = shortTag();
        MultiTenantAuthFixture.Identity admin = auth.admin("tls08-" + tag);
        TestTlsMaterials.TlsBundle pki = TestTlsMaterials.defaultSelfSignedPki();

        String realUri = "mongodb://extuser:RealMongoPwd" + tag + "@127.0.0.1:27017/extdb";
        String realCa = pki.caCertPem();
        String realKey = pki.clientKeyPem();
        String realPass = "ExtSslPass#" + tag;
        String realToken = "ExtAccessTok#" + tag;

        // 1. 播种开启 ssl=true 的 ExternalStorage
        ExternalStorageDto createDto = new ExternalStorageDto();
        createDto.setName(seed.uniqueName("ext-ssl"));
        createDto.setType(ExternalStorageType.mongodb.name());
        createDto.setUri(realUri);
        createDto.setSsl(true);
        createDto.setSslCA(realCa);
        createDto.setSslKey(realKey);
        createDto.setSslPass(realPass);
        createDto.setAccessToken(realToken);
        createDto.setSslValidate(true);
        createDto.setCheckServerIdentity(true);
        createDto.setCanEdit(true);
        createDto.setCanDelete(true);

        ExternalStorageDto saved = externalStorageService.save(createDto, admin.user());
        assertNotNull(saved.getId());
        seed.track(TmTestData.COLL_EXTERNAL_STORAGE, saved.getId());

        // 2. 更新提交全部 MASK_PWD 与脱敏 Mongo URI -> 自动还原旧实体真实值，Mongo 绝不落入掩码
        ExternalStorageDto maskedUpdate = new ExternalStorageDto();
        maskedUpdate.setId(saved.getId());
        maskedUpdate.setName(createDto.getName());
        maskedUpdate.setType(ExternalStorageType.mongodb.name());
        maskedUpdate.setUri("mongodb://extuser:" + ExternalStorageDto.MASK_PWD + "@127.0.0.1:27017/extdb");
        maskedUpdate.setSsl(true);
        maskedUpdate.setSslCA(ExternalStorageDto.MASK_PWD);
        maskedUpdate.setSslKey(ExternalStorageDto.MASK_PWD);
        maskedUpdate.setSslPass(ExternalStorageDto.MASK_PWD);
        maskedUpdate.setAccessToken(ExternalStorageDto.MASK_PWD);
        externalStorageService.save(maskedUpdate, admin.user());

        ExternalStorageDto reloaded = externalStorageService.findNotCheckById(saved.getId().toHexString());
        assertAll("掩码更新自动还原真实 SSL/Token 与 URI 密码",
                () -> assertEquals(realCa, reloaded.getSslCA()),
                () -> assertEquals(realKey, reloaded.getSslKey()),
                () -> assertEquals(realPass, reloaded.getSslPass()),
                () -> assertEquals(realToken, reloaded.getAccessToken()),
                () -> assertEquals(realUri, reloaded.getUri()),
                () -> assertFalse(reloaded.getSslKey().contains(ExternalStorageDto.MASK_PWD))
        );

        // 3. 目标外存不存在却含掩码字段 -> 抛 BizException("External.Storage.ID.NULL")
        ExternalStorageDto ghostUpdate = new ExternalStorageDto();
        ghostUpdate.setId(new ObjectId());
        ghostUpdate.setName(seed.uniqueName("ghost-ext"));
        ghostUpdate.setType(ExternalStorageType.mongodb.name());
        ghostUpdate.setSslKey(ExternalStorageDto.MASK_PWD);
        BizException ex = assertThrows(BizException.class,
                () -> externalStorageService.save(ghostUpdate, admin.user()));
        assertEquals("External.Storage.ID.NULL", ex.getErrorCode());

        // 新建态 id==null 误传掩码同样拒抛 External.Storage.ID.NULL
        ExternalStorageDto newMasked = new ExternalStorageDto();
        newMasked.setName(seed.uniqueName("new-masked-ext"));
        newMasked.setType(ExternalStorageType.mongodb.name());
        newMasked.setSslPass(ExternalStorageDto.MASK_PWD);
        BizException exNew = assertThrows(BizException.class,
                () -> externalStorageService.save(newMasked, admin.user()));
        assertEquals("External.Storage.ID.NULL", exNew.getErrorCode());
    }

    private ConnectionAgentConflictService cloneConflictServiceWithOverrides(boolean allowView, boolean allowEdit) {
        ConnectionAgentConflictService copy = new ConnectionAgentConflictService() {
            @Override
            protected boolean canView(TaskDto task, String type, UserDetail user) {
                return allowView;
            }

            @Override
            protected boolean canEdit(TaskDto task, UserDetail user) {
                return allowEdit;
            }

            @Override
            protected boolean canEditInspection(TaskDto task, UserDetail user) {
                return allowEdit;
            }
        };
        for (String field : List.of("mongoTemplate", "dataSourceService", "taskService", "taskScheduleService", "inspectService")) {
            ReflectionTestUtils.setField(copy, field, ReflectionTestUtils.getField(conflictService, field));
        }
        return copy;
    }

    private ObjectId seedConnectionWithTestState(String name, UserDetail owner) {
        ObjectId id = seed.seedConnection(seed.uniqueName(name), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), owner);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("testTime", System.currentTimeMillis()).append("errorMsg", "prev-err")));
        return id;
    }

    private String seedAgentGroup(String name, List<String> agentIds, UserDetail owner) {
        GroupDto groupDto = new GroupDto();
        groupDto.setName(name);
        AgentGroupDto created = agentGroupService.createGroup(groupDto, owner);
        Document raw = mongoTemplate.getCollection("AgentGroup").find(new Document("groupId", created.getGroupId())).first();
        if (raw != null) {
            cleanupAgentGroups.add(raw.getObjectId("_id"));
        }
        AgentToGroupDto toGroup = new AgentToGroupDto();
        toGroup.setGroupId(List.of(created.getGroupId()));
        toGroup.setAgentId(agentIds);
        agentGroupService.batchOperator(toGroup, owner);
        return created.getGroupId();
    }

    private void pinTaskAgent(ObjectId taskId, String agentId) {
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", agentId)
                        .append("accessNodeProcessIdList", List.of(agentId))));
    }

    private DataSourceConnectionDto proposedConn(ObjectId connId, String agentId) {
        DataSourceConnectionDto dto = new DataSourceConnectionDto();
        dto.setId(connId);
        dto.setName("proposed");
        dto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        dto.setAccessNodeProcessId(agentId);
        dto.setAccessNodeProcessIdList(List.of(agentId));
        return dto;
    }

    private String seedTokenWithAuthType(UserDetail owner, String authType) {
        String token = "it-tok-" + authType + "-" + UUID.randomUUID().toString().replace("-", "");
        Date now = new Date();
        seed.seedRawBson(TmTestData.COLL_ACCESS_TOKEN, new Document("_id", token)
                .append("ttl", 3600L)
                .append("created", now)
                .append("userId", new ObjectId(owner.getUserId()))
                .append("last_updated", now)
                .append("authType", authType));
        return token;
    }

    private String seedSimpleDbDefinition(String dbType) {
        String pdkHash = "hash-" + dbType;
        ObjectId id = seed.seedDatabaseType("pdk-" + dbType, pdkHash, dbType, "{}");
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("scope", "public")
                        .append("is_deleted", false)
                        .append("pdkAPIBuildNumber", 10)
                        .append("properties", new Document("connection", new Document("properties", new Document(
                                "host", new Document("type", "string")))))));
        return dbType;
    }

    private DataSourceDefinitionDto buildJdbcDefForVault() {
        LinkedHashMap<String, Object> props = new LinkedHashMap<>();
        Map.of("host", "database_host", "port", "database_port", "user", "database_username",
                "password", "database_password", "database", "database_name")
                .forEach((k, apiKey) -> props.put(k, new LinkedHashMap<>(Map.of("apiServerKey", apiKey))));
        LinkedHashMap<String, Object> connection = new LinkedHashMap<>();
        connection.put("properties", props);
        LinkedHashMap<String, Object> top = new LinkedHashMap<>();
        top.put("connection", connection);
        DataSourceDefinitionDto def = new DataSourceDefinitionDto();
        def.setProperties(top);
        return def;
    }

    private static String enc(String raw) {
        return URLEncoder.encode(raw, StandardCharsets.UTF_8);
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
