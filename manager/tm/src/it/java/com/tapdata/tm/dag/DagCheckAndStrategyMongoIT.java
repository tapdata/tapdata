package com.tapdata.tm.dag;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MigrateUnionProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.monitor.dto.TaskLogDto;
import com.tapdata.tm.task.constant.DagOutputTemplateEnum;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import com.tapdata.tm.task.service.TaskDagCheckLogService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.AgentStrategyImpl;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.JoinNodeStrategyImpl;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.MigrateUnionNodeStrategyImpl;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.ModelProcessStrategyImpl;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.TaskSettingStrategyImpl;
import com.tapdata.tm.task.utils.CacheUtils;
import com.tapdata.tm.task.vo.TaskDagCheckLogVo;
import com.tapdata.tm.task.vo.TaskLogInfoVo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.TmMongoL1;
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

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-02.2（tapdata/tapdata-baseit#8，PR 改动触发，L1 真 Mongo 12 条原子用例）：
 * DAG 非法拓扑/语义校验阻断 confirmById、多源/任务 Agent 策略冲突、importTask/shareCache 绕过 validate、
 * dagCheck 保存态 19 项 vs 启动态 5 项分流、getLogs 过滤/占位符/缓存/模型推演校验，以及 5 类核心校验策略实测。
 */
@TmMongoL1
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("TM-02.2 DAG 确认校验、策略分流与校验日志持久化（L1 真 Mongo）")
class DagCheckAndStrategyMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_AGENT_GROUP = "AgentGroup";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskDagCheckLogService taskDagCheckLogService;

    @Autowired
    private JoinNodeStrategyImpl joinNodeStrategy;

    @Autowired
    private MigrateUnionNodeStrategyImpl migrateUnionNodeStrategy;

    @Autowired
    private TaskSettingStrategyImpl taskSettingStrategy;

    @Autowired
    private ModelProcessStrategyImpl modelProcessStrategy;

    @Autowired
    private AgentStrategyImpl agentStrategy;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> cacheKeysToInvalidate = new ArrayList<>();

    @BeforeEach
    void setUpFixture() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm022-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm022-src"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1", "timezone", "+08:00"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm022-tgt"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1", "timezone", "+08:00"), adminId.user());
    }

    @AfterEach
    void cleanCacheKeys() {
        for (String key : cacheKeysToInvalidate) {
            CacheUtils.invalidate(key);
        }
        cacheKeysToInvalidate.clear();
    }

    // ==================== TM-01-07 ====================

    @Test
    @DisplayName("TM-01-07 DAG 拓扑非法结构校验（空节点/空边/节点<2/孤立节点/悬空边/成环）阻断 confirmById 且不推进 wait_start")
    void tm01_07_shouldRejectInvalidDagTopologiesOnConfirmAndKeepEditStatus() {
        TableNode s1 = tableNode("s1", "orders", srcConnId);
        TableNode t1 = tableNode("t1", "orders_out", tgtConnId);
        TableNode iso = tableNode("iso", "isolated_tbl", srcConnId);
        FieldRenameProcessorNode proc = renameNode("p1", "rename-op");

        // 1~4 & 6: 空节点 / 空边 / 节点<2 / 孤立节点 / 成环 -> confirmById 精准抛 Task.ListWarnMessage 且不推进 wait_start
        Map<String, DAG> invalidCases = new LinkedHashMap<>();
        invalidCases.put("DAG.NotNodes", buildDag(List.of(), List.of()));
        invalidCases.put("DAG.NotEdges", buildDag(List.of(s1, t1), List.of()));
        invalidCases.put("DAG.NodeTooFew", buildDag(List.of(s1, proc), List.of(new Edge("s1", "p1"))));
        invalidCases.put("DAG.NodeIsolated", buildDag(List.of(s1, t1, iso), List.of(new Edge("s1", "t1"))));
        invalidCases.put("DAG.IsCyclic", buildDag(List.of(s1, t1),
                List.of(new Edge("s1", "t1"), new Edge("t1", "s1"))));

        for (Map.Entry<String, DAG> entry : invalidCases.entrySet()) {
            String expectedCode = entry.getKey();
            ObjectId taskId = seed.seedSyncTask(seed.uniqueName("tm0107-" + expectedCode.toLowerCase().replace(".", "-")),
                    TaskDto.STATUS_EDIT, srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
            TaskDto dto = taskService.findById(taskId, adminId.user());
            dto.setDag(entry.getValue());

            BizException ex = assertThrows(BizException.class,
                    () -> taskService.confirmById(dto, adminId.user(), true, false),
                    "非法拓扑 " + expectedCode + " 必须被 confirmById 拒绝");
            assertEquals("Task.ListWarnMessage", ex.getErrorCode());

            Set<String> actualCodes = extractWarnCodes(ex);
            assertTrue(actualCodes.contains(expectedCode),
                    "期望包含错误码 " + expectedCode + "，实际=" + actualCodes);
            assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(taskId).getString("status"),
                    "非法拓扑 " + expectedCode + " 不得推进状态至 wait_start");
        }

        // 5. 悬空边（指向不存在节点 ghost-node）：双耦合根因导致 DAG.EdgeNotLink 不可达 (TM-DEF-54)：
        //    (1) DAG#filterDisabledNode:L276 未对悬空边引入的 null 节点判空即调用 next.getAttrs() 抛 NPE；
        //    (2) DAG#ignoreDisabledNode:L188 使用 (!nodeIds.contains(from) || !nodeIds.contains(target)) 会连同悬空边一并跳过，
        //        修复时须仅跳过连向已禁用节点的边，保留悬空边供 checkDag 产出 DAG.EdgeNotLink。
        ObjectId danglingTaskId = seed.seedSyncTask(seed.uniqueName("tm0107-dangling"),
                TaskDto.STATUS_EDIT, srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
        TaskDto danglingDto = taskService.findById(danglingTaskId, adminId.user());
        danglingDto.setDag(buildDag(List.of(s1, t1),
                List.of(new Edge("s1", "t1"), new Edge("s1", "ghost-node"))));

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#8/TM-DEF-54",
                "双耦合根因：DAG#filterDisabledNode:L276 未判空直接 next.getAttrs() 抛 NullPointerException，且 DAG#ignoreDisabledNode:L188 须仅跳过连向已禁用节点的边、保留悬空边供 checkDag 产出 DAG.EdgeNotLink",
                "NullPointerException",
                () -> {
                    BizException ex = assertThrows(BizException.class,
                            () -> taskService.confirmById(danglingDto, adminId.user(), true, false));
                    assertEquals("Task.ListWarnMessage", ex.getErrorCode());
                    assertTrue(extractWarnCodes(ex).contains("DAG.EdgeNotLink"));
                });
        assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(danglingTaskId).getString("status"),
                "悬空边非法 DAG 不得推进状态至 wait_start");
    }

    // ==================== TM-01-08 ====================

    @Test
    @DisplayName("TM-01-08 DAG 语义非法结构校验（源非数据节点/迁移未选表/多链路/多源 Agent 无交集与任务指定冲突）")
    void tm01_08_shouldRejectSemanticErrorsMultiLinkAndAgentConflicts() {
        // 1. 源节点非数据节点 -> DAG.SourceIsNotData
        FieldRenameProcessorNode badSource = renameNode("bad-src", "rename-source");
        TableNode midData = tableNode("mid-d", "orders", srcConnId);
        TableNode tgtData = tableNode("tgt-d", "orders_out", tgtConnId);
        ObjectId badSrcTaskId = seed.seedSyncTask(seed.uniqueName("tm0108-badsrc"), TaskDto.STATUS_EDIT,
                srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
        TaskDto badSrcTask = taskService.findById(badSrcTaskId, adminId.user());
        badSrcTask.setDag(buildDag(List.of(badSource, midData, tgtData),
                List.of(new Edge("bad-src", "mid-d"), new Edge("mid-d", "tgt-d"))));
        BizException badSrcEx = assertThrows(BizException.class,
                () -> taskService.confirmById(badSrcTask, adminId.user(), true, false));
        assertEquals("Task.ListWarnMessage", badSrcEx.getErrorCode());
        assertTrue(extractWarnCodes(badSrcEx).contains("DAG.SourceIsNotData"));
        assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(badSrcTaskId).getString("status"),
                "源节点非数据节点时任务状态必须维持 edit");

        // 2. 迁移任务未选表 -> DAG.MigrateTaskNotContainsTable
        DatabaseNode emptyMigrateSrc = databaseNode("m-src", srcConnId, List.of(), "custom");
        DatabaseNode emptyMigrateTgt = databaseNode("m-tgt", tgtConnId, null, null);
        ObjectId noTableTaskId = seed.seedMigrateTask(seed.uniqueName("tm0108-notable"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());
        TaskDto noTableTask = taskService.findById(noTableTaskId, adminId.user());
        noTableTask.setDag(buildDag(List.of(emptyMigrateSrc, emptyMigrateTgt), List.of(new Edge("m-src", "m-tgt"))));
        BizException noTableEx = assertThrows(BizException.class,
                () -> taskService.confirmById(noTableTask, adminId.user(), true, false));
        assertEquals("Task.ListWarnMessage", noTableEx.getErrorCode());
        assertTrue(extractWarnCodes(noTableEx).contains("DAG.MigrateTaskNotContainsTable"));
        assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(noTableTaskId).getString("status"),
                "迁移任务未选表时任务状态必须维持 edit");

        // 3. 多独立链路 -> TaskDagCheckLogServiceImpl#dagCheck 拒绝
        TableNode link1Src = tableNode("l1-s", "t1", srcConnId);
        TableNode link1Tgt = tableNode("l1-t", "t1_out", tgtConnId);
        TableNode link2Src = tableNode("l2-s", "t2", srcConnId);
        TableNode link2Tgt = tableNode("l2-t", "t2_out", tgtConnId);
        ObjectId multiLinkTaskId = seed.seedSyncTask(seed.uniqueName("tm0108-multi"), TaskDto.STATUS_EDIT,
                srcConnId, "t1", tgtConnId, "t1_out", adminId.user());
        TaskDto multiLinkTask = taskService.findById(multiLinkTaskId, adminId.user());
        multiLinkTask.setDag(buildDag(List.of(link1Src, link1Tgt, link2Src, link2Tgt),
                List.of(new Edge("l1-s", "l1-t"), new Edge("l2-s", "l2-t"))));
        BizException multiLinkEx = assertThrows(BizException.class,
                () -> taskDagCheckLogService.dagCheck(multiLinkTask, adminId.user(), false, Locale.US));
        assertTrue(multiLinkEx.getErrorCode().contains("multiple links") || multiLinkEx.getMessage().contains("multiple links"),
                "多独立链路应被 dagCheck 拒绝，实际=" + multiLinkEx.getErrorCode() + " / " + multiLinkEx.getMessage());

        // 4. 多源连接 Agent 策略无交集（分组模式可正常触发）-> Task.SourceAgentConflict
        String agentAlpha = "agent-alpha-" + shortTag();
        String agentBeta = "agent-beta-" + shortTag();
        String groupAlphaId = seedAgentGroup("grp-alpha-" + shortTag(), List.of(agentAlpha));
        String groupBetaId = seedAgentGroup("grp-beta-" + shortTag(), List.of(agentBeta));
        ObjectId connGroupAlpha = seedConnectionWithAgentGroup("tm0108-grp-a", groupAlphaId);
        ObjectId connGroupBeta = seedConnectionWithAgentGroup("tm0108-grp-b", groupBetaId);
        ObjectId conflictSrcTaskId = seed.seedSyncTask(seed.uniqueName("tm0108-src-agent"), TaskDto.STATUS_EDIT,
                connGroupAlpha, "orders", connGroupBeta, "orders_out", adminId.user());
        TaskDto conflictSrcTask = taskService.findById(conflictSrcTaskId, adminId.user());
        BizException srcAgentEx = assertThrows(BizException.class,
                () -> taskService.checkDagAgentConflict(conflictSrcTask, adminId.user(), false));
        assertEquals("Task.SourceAgentConflict", srcAgentEx.getErrorCode());

        // 5. 连接允许 agentAlpha（分组）但任务手动指定不交叠的 agentGamma -> Task.AgentConflict
        ObjectId connGroupAlpha2 = seedConnectionWithAgentGroup("tm0108-grp-a2", groupAlphaId);
        ObjectId taskAgentConflictId = seed.seedSyncTask(seed.uniqueName("tm0108-task-agent"), TaskDto.STATUS_EDIT,
                connGroupAlpha, "orders", connGroupAlpha2, "orders_out", adminId.user());
        TaskDto taskAgentConflict = taskService.findById(taskAgentConflictId, adminId.user());
        taskAgentConflict.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        taskAgentConflict.setAccessNodeProcessId("agent-gamma-" + shortTag());
        BizException taskAgentEx = assertThrows(BizException.class,
                () -> taskService.checkDagAgentConflict(taskAgentConflict, adminId.user(), false));
        assertEquals("Task.AgentConflict", taskAgentEx.getErrorCode());

        // 6. Strict XFAIL (复用既有 TM-DEF-37 / TAP-13715): 非分组手动单 Agent（MANUALLY_SPECIFIED_BY_THE_USER）连接冲突校验静默失效
        //    根因：TaskScheduleServiceImpl#resolveConnectionAgentPolicy:L486 投影遗漏 accessNodeProcessIdList，
        //    而 DataSourceEntity#getAccessNodeProcessId:L353 非分组模式仅读取 accessNodeProcessIdList.get(0)，导致永远返回空串被跳过
        ObjectId manualConnA = seedConnectionWithManualAgent("tm0108-manual-a", agentAlpha);
        ObjectId manualConnB = seedConnectionWithManualAgent("tm0108-manual-b", agentBeta);
        ObjectId manualConflictTaskId = seed.seedSyncTask(seed.uniqueName("tm0108-manual-conflict"), TaskDto.STATUS_EDIT,
                manualConnA, "orders", manualConnB, "orders_out", adminId.user());
        TaskDto manualConflictTask = taskService.findById(manualConflictTaskId, adminId.user());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#15/TM-DEF-37",
                "TaskScheduleServiceImpl#resolveConnectionAgentPolicy:L486 投影未包含 accessNodeProcessIdList，导致 DataSourceEntity#getAccessNodeProcessId:L353 对 MANUALLY_SPECIFIED_BY_THE_USER 连接恒返空串，单 Agent 策略冲突校验静默失效",
                "手动指定单 Agent 连接无交集必须抛出 Task.SourceAgentConflict",
                () -> {
                    BizException ex = assertThrows(BizException.class,
                            () -> taskService.checkDagAgentConflict(manualConflictTask, adminId.user(), false),
                            "手动指定单 Agent 连接无交集必须抛出 Task.SourceAgentConflict");
                    assertEquals("Task.SourceAgentConflict", ex.getErrorCode());
                });
    }

    // ==================== TM-02.2-05 ====================

    @Test
    @DisplayName("TM-02.2-05 confirmById 在 importTask=true 与 shareCache=true 时绕过 dag.validate() 并流转至 wait_start")
    void tm02_2_05_shouldBypassDagValidateOnConfirmWhenImportTaskOrShareCache() {
        // 同一非法 DAG（无边，正常触发 DAG.NotEdges）
        DAG illegalDag = buildDag(
                List.of(tableNode("s1", "orders", srcConnId), tableNode("t1", "orders_out", tgtConnId)),
                List.of());

        // 1. importTask=false 且 shareCache=false -> 抛 Task.ListWarnMessage 阻断流转
        ObjectId blockedId = seed.seedSyncTask(seed.uniqueName("tm02205-block"), TaskDto.STATUS_EDIT,
                srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
        TaskDto blockedDto = taskService.findById(blockedId, adminId.user());
        blockedDto.setShareCache(false);
        blockedDto.setDag(illegalDag);
        BizException ex = assertThrows(BizException.class,
                () -> taskService.confirmById(blockedDto, adminId.user(), true, false));
        assertEquals("Task.ListWarnMessage", ex.getErrorCode());
        assertTrue(extractWarnCodes(ex).contains("DAG.NotEdges"));
        assertEquals(TaskDto.STATUS_EDIT, seed.findTaskDoc(blockedId).getString("status"));

        // 2. importTask=true -> 跳过 dag.validate()，执行 DataFlowEvent.CONFIRM 推进至 wait_start
        ObjectId importId = seed.seedSyncTask(seed.uniqueName("tm02205-import"), TaskDto.STATUS_EDIT,
                srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
        TaskDto importDto = taskService.findById(importId, adminId.user());
        importDto.setShareCache(false);
        importDto.setDag(illegalDag);
        taskService.confirmById(importDto, adminId.user(), true, true);
        assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(importId).getString("status"),
                "importTask=true 必须跳过 dag.validate() 并流转至 wait_start");

        // 3. shareCache=true -> 跳过 dag.validate()，执行 DataFlowEvent.CONFIRM 推进至 wait_start
        ObjectId shareCacheId = seed.seedSyncTask(seed.uniqueName("tm02205-sc"), TaskDto.STATUS_EDIT,
                srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
        TaskDto shareCacheDto = taskService.findById(shareCacheId, adminId.user());
        shareCacheDto.setShareCache(true);
        shareCacheDto.setDag(illegalDag);
        taskService.confirmById(shareCacheDto, adminId.user(), true, false);
        assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(shareCacheId).getString("status"),
                "shareCache=true 必须跳过 dag.validate() 并流转至 wait_start");
    }

    // ==================== TM-02.2-06 ====================

    @Test
    @DisplayName("TM-02.2-06 dagCheck 保存态（19 项）与启动态（5 项）策略集分流及非 sync/migrate 早退")
    void tm02_2_06_shouldSplitSaveAndStartCheckStrategiesAndEarlyReturnForOtherSyncTypes() {
        // 1. 精确核对 DagOutputTemplateEnum 静态分流集合
        List<DagOutputTemplateEnum> saveChecks = DagOutputTemplateEnum.getSaveCheck();
        List<DagOutputTemplateEnum> startChecks = DagOutputTemplateEnum.getStartCheck();
        assertAll("保存态 19 项与启动态 5 项集合契约",
                () -> assertEquals(19, saveChecks.size()),
                () -> assertFalse(saveChecks.contains(DagOutputTemplateEnum.AGENT_CAN_USE_CHECK)),
                () -> assertEquals(5, startChecks.size()),
                () -> assertTrue(startChecks.contains(DagOutputTemplateEnum.AGENT_CAN_USE_CHECK)),
                () -> assertEquals(
                        Set.of(DagOutputTemplateEnum.AGENT_CAN_USE_CHECK,
                                DagOutputTemplateEnum.SOURCE_CONNECT_CHECK,
                                DagOutputTemplateEnum.TARGET_CONNECT_CHECK,
                                DagOutputTemplateEnum.MODEL_PROCESS_CHECK,
                                DagOutputTemplateEnum.DATA_INSPECT_CHECK),
                        Set.copyOf(startChecks))
        );

        // 2. 真 Mongo 播种合法 migrate 任务分别执行 startTask=false 与 startTask=true
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm02206-check"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());
        TaskDto taskDto = taskService.findById(taskId, adminId.user());
        taskDto.setAccessNodeType(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());

        List<TaskDagCheckLog> saveLogs = taskDagCheckLogService.dagCheck(taskDto, adminId.user(), false, Locale.US);
        Set<String> saveTypes = saveLogs.stream().map(TaskDagCheckLog::getCheckType).collect(Collectors.toSet());
        assertAll("startTask=false 执行保存态 19 项策略集（不含 AGENT_CAN_USE_CHECK）",
                () -> assertFalse(saveLogs.isEmpty()),
                () -> assertFalse(saveTypes.contains(DagOutputTemplateEnum.AGENT_CAN_USE_CHECK.name())),
                () -> assertTrue(saveTypes.contains(DagOutputTemplateEnum.TASK_SETTING_CHECK.name()),
                        "保存态应包含 TASK_SETTING_CHECK，实际=" + saveTypes),
                () -> assertTrue(saveTypes.contains(DagOutputTemplateEnum.MODEL_PROCESS_CHECK.name()))
        );

        List<TaskDagCheckLog> startLogs = taskDagCheckLogService.dagCheck(taskDto, adminId.user(), true, Locale.US);
        Set<String> startTypes = startLogs.stream().map(TaskDagCheckLog::getCheckType).collect(Collectors.toSet());
        Set<String> allowedStartNames = startChecks.stream().map(Enum::name).collect(Collectors.toSet());
        assertAll("startTask=true 仅执行启动态 5 项策略集（含 AGENT_CAN_USE_CHECK）",
                () -> assertFalse(startLogs.isEmpty()),
                () -> assertTrue(startTypes.contains(DagOutputTemplateEnum.AGENT_CAN_USE_CHECK.name()),
                        "启动态必须包含 AGENT_CAN_USE_CHECK，实际=" + startTypes),
                () -> assertTrue(allowedStartNames.containsAll(startTypes),
                        "启动态不得出现 5 项之外的策略日志，实际=" + startTypes),
                () -> assertFalse(startTypes.contains(DagOutputTemplateEnum.TASK_SETTING_CHECK.name()))
        );

        // 3. syncType 非 migrate/sync（如 logCollector）直接返回空列表
        taskDto.setSyncType(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        List<TaskDagCheckLog> nonSyncLogs = taskDagCheckLogService.dagCheck(taskDto, adminId.user(), false, Locale.US);
        assertTrue(nonSyncLogs.isEmpty(), "非 migrate/sync 任务 dagCheck 应直接早退返回空列表");
    }

    // ==================== TM-02.2-07 ====================

    @Test
    @DisplayName("TM-02.2-07 getLogs 按 nodeId、逗号多值 grade、keyword 过滤、占位符替换及 createAt 升序与计数统计")
    void tm02_2_07_shouldFilterLogsByNodeIdMultiGradeKeywordReplacePlaceholdersAndCount() {
        String taskName = seed.uniqueName("tm02207-filter");
        ObjectId taskId = seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());
        // 设 transformed=false 以直接走缓存过滤逻辑
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("transformed", false), TmTestData.COLL_TASK);

        String targetNodeId = seed.findTaskDoc(taskId).get("dag", Document.class)
                .getList("nodes", Document.class).get(1).getString("id");

        Date t3 = new Date(System.currentTimeMillis() - 1_000L);
        Date t1 = new Date(System.currentTimeMillis() - 3_000L);
        Date t2 = new Date(System.currentTimeMillis() - 2_000L);

        // 故意乱序写入 4 条日志（2 条匹配 nodeId + ERROR/WARN + keyword，1 条 INFO 被 grade 过滤，1 条其他 node 被过滤）
        List<TaskDagCheckLog> cached = new ArrayList<>();
        cached.add(buildCheckLog(taskId, targetNodeId, Level.ERROR, "$date [$taskName] alpha-needle error later", t3));
        cached.add(buildCheckLog(taskId, targetNodeId, Level.WARN, "$date [$taskName] alpha-needle warn earlier", t1));
        cached.add(buildCheckLog(taskId, targetNodeId, Level.INFO, "$date [$taskName] alpha-needle info excluded", t2));
        cached.add(buildCheckLog(taskId, "other-node-id", Level.ERROR, "$date [$taskName] alpha-needle other node", t2));
        cached.add(buildCheckLog(taskId, targetNodeId, Level.ERROR, "$date [$taskName] unmatched-keyword", t2));

        String cacheKey = "dagCheck-" + taskId.toHexString();
        cacheKeysToInvalidate.add(cacheKey);
        CacheUtils.put(cacheKey, cached);

        TaskLogDto queryDto = new TaskLogDto();
        queryDto.setTaskId(taskId.toHexString());
        queryDto.setNodeId(targetNodeId);
        queryDto.setGrade("ERROR, WARN");
        queryDto.setKeyword("alpha-needle");

        TaskDagCheckLogVo vo = taskDagCheckLogService.getLogs(queryDto, adminId.user(), Locale.US);
        List<TaskLogInfoVo> items = vo.getList();

        assertAll("nodeId + 逗号多值 grade + keyword 过滤、占位符替换、时间升序与统计一致",
                () -> assertEquals(2, items.size(), "应精确命中 2 条日志: " + items),
                () -> assertEquals(Level.WARN, items.get(0).getGrade(), "较早的 WARN 应排在第 1 位"),
                () -> assertEquals(Level.ERROR, items.get(1).getGrade(), "较晚的 ERROR 应排在第 2 位"),
                () -> assertTrue(!items.get(0).getTime().after(items.get(1).getTime()), "结果必须按 createAt 升序"),
                () -> assertFalse(items.get(0).getLog().contains("$taskName"), "$taskName 必须已替换"),
                () -> assertFalse(items.get(0).getLog().contains("$date"), "$date 必须已替换"),
                () -> assertTrue(items.get(0).getLog().contains(taskName), "替换后日志应包含真实任务名"),
                () -> assertTrue(items.get(1).getLog().contains(taskName)),
                () -> assertEquals(1, vo.getErrorNum(), "errorNum 应为 1"),
                () -> assertEquals(1, vo.getWarnNum(), "warnNum 应为 1"),
                () -> assertFalse(vo.isOver(), "transformed=false 时 over 应为 false")
        );
    }

    // ==================== TM-02.2-08 ====================

    @Test
    @DisplayName("TM-02.2-08 getLogs 的 CacheUtils 缓存复用、transformed=true 失效与 MODEL_PROCESS_FAIL（空模型/缺表）判定")
    void tm02_2_08_shouldReuseCacheBeforeTransformInvalidateAfterTransformAndDetectModelFail() {
        // 1. transformed=false 时缓存写入并在连续调用中复用
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm02208-cache"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders", "order_items"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("transformed", false), TmTestData.COLL_TASK);

        String cacheKey = "dagCheck-" + taskId.toHexString();
        cacheKeysToInvalidate.add(cacheKey);
        CacheUtils.invalidate(cacheKey);

        TaskLogDto queryDto = new TaskLogDto();
        queryDto.setTaskId(taskId.toHexString());
        TaskDagCheckLogVo firstVo = taskDagCheckLogService.getLogs(queryDto, adminId.user(), Locale.US);
        assertFalse(firstVo.isOver());
        assertTrue(CacheUtils.isExist(cacheKey), "首次 getLogs 后必须填充 dagCheck-{taskId} 缓存");

        // 向缓存列表注入哨兵日志，验证二次调用直接复用缓存而不重跑 dagCheck
        @SuppressWarnings("unchecked")
        List<TaskDagCheckLog> cachedList = (List<TaskDagCheckLog>) CacheUtils.get(cacheKey);
        cachedList.add(buildCheckLog(taskId, null, Level.WARN, "CACHE_REUSE_SENTINEL", new Date()));

        TaskDagCheckLogVo secondVo = taskDagCheckLogService.getLogs(queryDto, adminId.user(), Locale.US);
        assertTrue(secondVo.getList().stream().anyMatch(l -> l.getLog().contains("CACHE_REUSE_SENTINEL")),
                "transformed=false 二次调用应复用 dagCheck 缓存");
        assertTrue(CacheUtils.isExist(cacheKey));

        // 2. 切换 transformed=true 且目标节点无任何 MetadataInstances（空模型）-> 追加 MODEL_PROCESS_FAIL ERROR 并失效缓存
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("transformed", true), TmTestData.COLL_TASK);

        TaskDagCheckLogVo emptyModelVo = taskDagCheckLogService.getLogs(queryDto, adminId.user(), Locale.US);
        assertAll("transformed=true 空模型触发 MODEL_PROCESS_FAIL 且失效缓存",
                () -> assertTrue(emptyModelVo.isOver(), "transformed=true 必须返回 over=true"),
                () -> assertFalse(CacheUtils.isExist(cacheKey), "transformed=true 完成后必须 invalidate 缓存"),
                () -> assertTrue(emptyModelVo.getErrorNum() >= 1),
                () -> assertTrue(emptyModelVo.getList().stream()
                        .anyMatch(l -> l.getGrade() == Level.ERROR
                                && l.getLog().contains("orders")
                                && l.getLog().contains("order_items")),
                        "空模型报错日志应包含目标表清单，实际=" + emptyModelVo.getList())
        );

        // 3. 仅为目标节点播种 2 张表中的 1 张（orders）-> 缺表（order_items）同样触发 MODEL_PROCESS_FAIL 并清理缓存
        String tgtNodeId = seed.findTaskDoc(taskId).get("dag", Document.class)
                .getList("nodes", Document.class).get(1).getString("id");
        seedTaskNodeMetadata(taskId, tgtNodeId, "orders");

        TaskDagCheckLogVo partialModelVo = taskDagCheckLogService.getLogs(queryDto, adminId.user(), Locale.US);
        assertAll("transformed=true 迁移缺表触发 MODEL_PROCESS_FAIL 且仅列出缺失表并清缓存",
                () -> assertTrue(partialModelVo.isOver()),
                () -> assertFalse(CacheUtils.isExist(cacheKey)),
                () -> assertTrue(partialModelVo.getList().stream()
                        .anyMatch(l -> l.getGrade() == Level.ERROR
                                && l.getLog().contains("order_items")
                                && !l.getLog().contains("\"orders\"")),
                        "缺表报错日志应列出缺失的 order_items 且不含已存在的 \"orders\"，实际=" + partialModelVo.getList())
        );
    }

    // ==================== TM-02.2-09 ====================

    @Test
    @DisplayName("TM-02.2-09 getLogs 在 transformed=true 时源为 UnknownNode 安全得 0 与表达式选表空 tableNames 暴露 NPE 缺陷")
    void tm02_2_09_shouldHandleUnknownSourceSafelyAndExposeExpressionNullTableNamesNpe() {
        // 1. 源节点为 UnknownNode、目标为 DatabaseNode 且目标模型已齐 -> dag.getSourceNode() 为空，安全得出 0/0 不抛异常
        Document unknownSourceDag = new Document("nodes", List.of(
                new Document("id", "unk-src").append("type", "dev_unknown_source").append("name", "UnknownSource")
                        .append("catalog", "processor"),
                new Document("id", "tgt-db").append("type", "database").append("name", "target-db")
                        .append("connectionId", tgtConnId.toHexString())))
                .append("edges", List.of(new Document("source", "unk-src").append("target", "tgt-db")));

        ObjectId unknownSrcTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm02209-unksrc"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", true)
                .append("dag", unknownSourceDag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        seedTaskNodeMetadata(unknownSrcTaskId, "tgt-db", "orders");
        // 预先写入非空缓存跳过可能访问未知源连接的其他策略，直接聚焦 getLogs L175-189 逻辑
        String unkCacheKey = "dagCheck-" + unknownSrcTaskId.toHexString();
        cacheKeysToInvalidate.add(unkCacheKey);
        CacheUtils.put(unkCacheKey, new ArrayList<TaskDagCheckLog>());

        TaskLogDto unkDto = new TaskLogDto();
        unkDto.setTaskId(unknownSrcTaskId.toHexString());
        TaskDagCheckLogVo unkVo = taskDagCheckLogService.getLogs(unkDto, adminId.user(), Locale.US);
        assertAll("源节点为 UnknownNode 时安全产出 0/0 MODEL_PROCESS_INFO 日志",
                () -> assertTrue(unkVo.isOver()),
                () -> assertEquals(0, unkVo.getErrorNum()),
                () -> assertTrue(unkVo.getList().stream()
                        .anyMatch(l -> l.getGrade() == Level.INFO && l.getLog().contains("0/0")),
                        "源为 UnknownNode 应安全输出进度 0/0，实际=" + unkVo.getList())
        );

        // 2. 表达式选表源 DatabaseNode.tableNames == null 且非源节点模型齐全 -> 实测 L184 直接 .size() 抛 NullPointerException (TM-DEF-50)
        Document exprNullTablesDag = new Document("nodes", List.of(
                new Document("id", "expr-src").append("type", "database").append("name", "expr-source")
                        .append("connectionId", srcConnId.toHexString())
                        .append("migrateTableSelectType", "expression")
                        .append("tableExpression", "ord_.*"),
                new Document("id", "expr-tgt").append("type", "database").append("name", "expr-target")
                        .append("connectionId", tgtConnId.toHexString())))
                .append("edges", List.of(new Document("source", "expr-src").append("target", "expr-tgt")));

        ObjectId exprTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm02209-expr-npe"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", true)
                .append("dag", exprNullTablesDag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        seedTaskNodeMetadata(exprTaskId, "expr-tgt", "ord_01");

        String exprCacheKey = "dagCheck-" + exprTaskId.toHexString();
        cacheKeysToInvalidate.add(exprCacheKey);
        CacheUtils.put(exprCacheKey, new ArrayList<TaskDagCheckLog>());

        TaskLogDto exprDto = new TaskLogDto();
        exprDto.setTaskId(exprTaskId.toHexString());

        ItAssertions.expectKnownDefectException(
                "tapdata/tapdata-baseit#8/TM-DEF-50",
                "TaskDagCheckLogServiceImpl#getLogs:L184 对表达式选表且 tableNames==null 的源 DatabaseNode 未判空直接调用 .size() 抛出 NullPointerException",
                NullPointerException.class,
                "getTableNames()",
                () -> {
                    TaskDagCheckLogVo vo = taskDagCheckLogService.getLogs(exprDto, adminId.user(), Locale.US);
                    assertNotNull(vo, "修复后应返回非空 TaskDagCheckLogVo");
                    assertTrue(vo.isOver(), "transformed=true 时 vo.isOver() 必须为 true");
                    assertEquals(0, vo.getErrorNum(), "表达式选表目标模型已齐时不应产生 ERROR 日志");
                    assertTrue(vo.getList().stream().anyMatch(l -> l.getGrade() == Level.INFO),
                            "修复后应包含 MODEL_PROCESS_INFO 级别日志，实际=" + vo.getList());
                });
    }

    // ==================== TM-02.2-10 ====================

    @Test
    @DisplayName("TM-02.2-10 JoinNodeStrategyImpl 缺配置校验与 L53/L57 两处缺陷锁定（单侧为空漏检 + 报错仍追加 JOIN_NODE_PASS）")
    void tm02_2_10_shouldValidateJoinNodeMissingConfigAndLockDefects() {
        ObjectId taskId = seed.seedSyncTask(seed.uniqueName("tm02210-join"), TaskDto.STATUS_EDIT,
                srcConnId, "orders", tgtConnId, "orders_wide", adminId.user());

        // 1. 名称为空 + 表达式为空 + 左右节点 ID 同时为空 -> 产出 3 条 ERROR 日志
        JoinProcessorNode badJoinAll = new JoinProcessorNode();
        badJoinAll.setId("join-bad-all");
        badJoinAll.setName("");
        badJoinAll.setJoinExpressions(List.of());
        badJoinAll.setLeftNodeId(null);
        badJoinAll.setRightNodeId(null);

        TaskDto badAllTask = taskService.findById(taskId, adminId.user());
        badAllTask.setDag(buildDag(List.of(badJoinAll), List.of()));
        List<TaskDagCheckLog> badAllLogs = joinNodeStrategy.getLogs(badAllTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);

        long errorCount = badAllLogs.stream().filter(l -> l.getGrade() == Level.ERROR).count();
        assertAll("全缺失配置应产出 3 条 ERROR（名称空/连接字段未设/需两个输入）",
                () -> assertEquals(3L, errorCount, "应命中 3 条 ERROR，实际=" + badAllLogs),
                () -> assertTrue(badAllLogs.stream().anyMatch(l -> l.getGrade() == Level.ERROR && l.getLog().contains("名称为空"))),
                () -> assertTrue(badAllLogs.stream().anyMatch(l -> l.getGrade() == Level.ERROR && l.getLog().contains("连接字段未设置"))),
                () -> assertTrue(badAllLogs.stream().anyMatch(l -> l.getGrade() == Level.ERROR && l.getLog().contains("需要有两个输入")))
        );

        // 2. 单侧输入缺失（leftNodeId 非空，rightNodeId 为空，名称和表达式完整）
        JoinProcessorNode oneSideMissingJoin = new JoinProcessorNode();
        oneSideMissingJoin.setId("join-one-side");
        oneSideMissingJoin.setName("JoinOneSide");
        JoinProcessorNode.JoinExpression expr = new JoinProcessorNode.JoinExpression();
        expr.setExpression("eq");
        expr.setLeft("id");
        expr.setRight("order_id");
        oneSideMissingJoin.setJoinExpressions(List.of(expr));
        oneSideMissingJoin.setLeftNodeId("src-left");
        oneSideMissingJoin.setRightNodeId(null);

        TaskDto oneSideTask = taskService.findById(taskId, adminId.user());
        oneSideTask.setDag(buildDag(List.of(oneSideMissingJoin), List.of()));
        List<TaskDagCheckLog> oneSideLogs = joinNodeStrategy.getLogs(oneSideTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);

        // Strict XFAIL (TM-DEF-51): 锁定 L53 (&& 漏检单侧为空) 与 L57 (anyMatch 导致报错节点仍追加 JOIN_NODE_PASS)
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#8/TM-DEF-51",
                "JoinNodeStrategyImpl#getLogs:L53 使用 && 漏检单侧节点 ID 为空，L57 使用 anyMatch 而非 noneMatch 导致报错节点仍追加 INFO 级 JOIN_NODE_PASS",
                "单侧输入为空须报 JOIN_NODE_SET_ERROR 且报错节点严禁追加 JOIN_NODE_PASS",
                () -> assertAll("单侧输入为空须报 JOIN_NODE_SET_ERROR 且报错节点严禁追加 JOIN_NODE_PASS",
                        () -> assertTrue(oneSideLogs.stream().anyMatch(l -> l.getGrade() == Level.ERROR && l.getLog().contains("需要有两个输入")),
                                "单侧输入为空须报 JOIN_NODE_SET_ERROR，实际=" + oneSideLogs),
                        () -> assertTrue(badAllLogs.stream().noneMatch(l -> l.getGrade() == Level.INFO && l.getLog().contains("检测通过")),
                                "报错节点严禁追加 JOIN_NODE_PASS，实际=" + badAllLogs)));
    }

    // ==================== TM-02.2-11 ====================

    @Test
    @DisplayName("TM-02.2-11 MigrateUnionNodeStrategyImpl 源开启分区表返回 ERROR，关闭或为 null 返回 INFO")
    void tm02_2_11_shouldBlockMigrateUnionWhenSourcePartitionTableEnabled() {
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm02211-munion"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());

        // 1. syncSourcePartitionTableEnable = true -> ERROR (MIGRATE_UNION_NOT_SUPPORT_PARTITION_TABLE)
        TaskDto enabledTask = buildMigrateUnionTask(taskId, Boolean.TRUE);
        List<TaskDagCheckLog> errLogs = migrateUnionNodeStrategy.getLogs(enabledTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertAll("源开启分区表应返回 ERROR 且不追加 PASS",
                () -> assertEquals(1, errLogs.size()),
                () -> assertEquals(Level.ERROR, errLogs.get(0).getGrade()),
                () -> assertTrue(errLogs.get(0).getLog().contains("分区表"), errLogs.get(0).getLog())
        );

        // 2. syncSourcePartitionTableEnable = false -> INFO (MIGRATE_UNION_PASS)
        TaskDto disabledTask = buildMigrateUnionTask(taskId, Boolean.FALSE);
        List<TaskDagCheckLog> passFalseLogs = migrateUnionNodeStrategy.getLogs(disabledTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertAll("源关闭分区表应返回 INFO PASS",
                () -> assertEquals(1, passFalseLogs.size()),
                () -> assertEquals(Level.INFO, passFalseLogs.get(0).getGrade()),
                () -> assertTrue(passFalseLogs.get(0).getLog().contains("通过校验"), passFalseLogs.get(0).getLog())
        );

        // 3. syncSourcePartitionTableEnable = null -> INFO (MIGRATE_UNION_PASS)
        TaskDto nullFlagTask = buildMigrateUnionTask(taskId, null);
        List<TaskDagCheckLog> passNullLogs = migrateUnionNodeStrategy.getLogs(nullFlagTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertAll("源分区表开关为 null 应返回 INFO PASS",
                () -> assertEquals(1, passNullLogs.size()),
                () -> assertEquals(Level.INFO, passNullLogs.get(0).getGrade()),
                () -> assertTrue(passNullLogs.get(0).getLog().contains("通过校验"), passNullLogs.get(0).getLog())
        );
    }

    // ==================== TM-02.2-12 ====================

    @Test
    @DisplayName("TM-02.2-12 TaskSettingStrategyImpl 同名任务阻断（ERROR）与源目标跨时区告警（WARN）")
    void tm02_2_12_shouldCheckDuplicateTaskNameAndCrossTimezoneWarningInTaskSettingStrategy() {
        ObjectId tzSrcConn = seed.seedConnection(seed.uniqueName("tz-src"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1", "timezone", "+08:00"), adminId.user());
        ObjectId tzTgtConn = seed.seedConnection(seed.uniqueName("tz-tgt"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1", "timezone", "+00:00"), adminId.user());

        String sharedName = seed.uniqueName("tm02212-dupname");
        ObjectId taskId = seed.seedMigrateTask(sharedName, TaskDto.STATUS_EDIT,
                tzSrcConn, tzTgtConn, List.of("orders"), adminId.user());
        // 播种不同 _id 且未删除的同名任务
        ObjectId duplicateTaskId = seed.seedMigrateTask(sharedName, TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());

        TaskDto taskDto = taskService.findById(taskId, adminId.user());
        List<TaskDagCheckLog> logs = taskSettingStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertAll("存在未删除同名任务且源目标跨时区时同时产出 ERROR 与 WARN",
                () -> assertTrue(logs.stream().anyMatch(l -> l.getGrade() == Level.ERROR && l.getLog().contains("名称重复")),
                        "应包含同名 ERROR 日志，实际=" + logs),
                () -> assertTrue(logs.stream().anyMatch(l -> l.getGrade() == Level.WARN && l.getLog().contains("时区")),
                        "应包含跨时区 WARN 日志，实际=" + logs)
        );

        // 软删同名任务并将目标连接时区改为 +08:00 后仅返回 INFO
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(duplicateTaskId)),
                new Update().set("is_deleted", true), TmTestData.COLL_TASK);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(tzTgtConn)),
                new Update().set("config.timezone", "+08:00"), TmTestData.COLL_CONNECTIONS);

        List<TaskDagCheckLog> cleanLogs = taskSettingStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertAll("无重名且同源目标时区时仅返回 INFO",
                () -> assertEquals(1, cleanLogs.size()),
                () -> assertEquals(Level.INFO, cleanLogs.get(0).getGrade()),
                () -> assertTrue(cleanLogs.get(0).getLog().contains("检测通过"), cleanLogs.get(0).getLog())
        );
    }

    // ==================== TM-02.2-13 ====================

    @Test
    @DisplayName("TM-02.2-13 ModelProcessStrategyImpl 表达式选表/普通选表/单表同步的模型数量与 HALF_UP 耗时预估")
    void tm02_2_13_shouldEstimateModelProcessTimeForExpressionCustomAndSyncTasks() {
        // 1. migrate 表达式选表：播种 30 张 SOURCE 表（25 张匹配 ^ord_.*，5 张为 tmp_*），期望 total=25, time=25/50=0.5s
        ObjectId exprSrcConn = seed.seedConnection(seed.uniqueName("mp-expr-src"), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1"), adminId.user());
        for (int i = 1; i <= 25; i++) {
            seedSourceTableMeta(exprSrcConn, "ord_" + i);
        }
        for (int i = 1; i <= 5; i++) {
            seedSourceTableMeta(exprSrcConn, "tmp_" + i);
        }
        ObjectId exprTaskId = seed.seedMigrateTask(seed.uniqueName("tm02213-expr"), TaskDto.STATUS_EDIT,
                exprSrcConn, tgtConnId, List.of("placeholder"), adminId.user());
        TaskDto exprTask = taskService.findById(exprTaskId, adminId.user());
        DatabaseNode exprSrcNode = databaseNode("mp-src", exprSrcConn, null, "expression");
        exprSrcNode.setTableExpression("^ord_.*");
        exprSrcNode.setNoPrimaryKeyTableSelectType("All");
        DatabaseNode exprTgtNode = databaseNode("mp-tgt", tgtConnId, null, null);
        exprTask.setDag(buildDag(List.of(exprSrcNode, exprTgtNode), List.of(new Edge("mp-src", "mp-tgt"))));

        List<TaskDagCheckLog> exprLogs = modelProcessStrategy.getLogs(exprTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(1, exprLogs.size());
        assertEquals(Level.INFO, exprLogs.get(0).getGrade());
        assertTrue(exprLogs.get(0).getLog().contains("25") && exprLogs.get(0).getLog().contains("0.5s"),
                "表达式选表 25 张应估算 0.5s，实际=" + exprLogs.get(0).getLog());

        // 2. migrate 普通选表：76 张表 -> 76 / 50 = 1.52 -> HALF_UP 1 位小数 = 1.5s；78 张表 -> 78 / 50 = 1.56 -> 1.6s
        List<String> seventyEightTables = new ArrayList<>();
        for (int i = 1; i <= 78; i++) {
            seventyEightTables.add("tbl_" + i);
        }
        ObjectId customTaskId = seed.seedMigrateTask(seed.uniqueName("tm02213-custom"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, seventyEightTables, adminId.user());
        TaskDto customTask = taskService.findById(customTaskId, adminId.user());

        List<TaskDagCheckLog> customLogs = modelProcessStrategy.getLogs(customTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(1, customLogs.size());
        assertTrue(customLogs.get(0).getLog().contains("78") && customLogs.get(0).getLog().contains("1.6s"),
                "普通选表 78 张按 HALF_UP 应估算 1.6s，实际=" + customLogs.get(0).getLog());

        // 3. sync 单表同步：固定 total=1 -> 1 / 50 = 0.0 (BigDecimal HALF_UP 保留1位小数，MessageFormat 默认格式化为 0s)
        ObjectId syncTaskId = seed.seedSyncTask(seed.uniqueName("tm02213-sync"), TaskDto.STATUS_EDIT,
                srcConnId, "orders", tgtConnId, "orders_out", adminId.user());
        TaskDto syncTask = taskService.findById(syncTaskId, adminId.user());

        List<TaskDagCheckLog> syncLogs = modelProcessStrategy.getLogs(syncTask, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(1, syncLogs.size());
        assertTrue(syncLogs.get(0).getLog().contains("需要生成的表数量: 1") && syncLogs.get(0).getLog().contains("大约需要 0s"),
                "sync 任务固定 total=1 经 HALF_UP 估算为 0s，实际=" + syncLogs.get(0).getLog());
    }

    // ==================== TM-02.2-14 ====================

    @Test
    @DisplayName("TM-02.2-14 AgentStrategyImpl 自动分配与手动/分组指定无可用 Agent 输出 ERROR，有可用 Worker 输出 INFO 含逗号主机名")
    void tm02_2_14_shouldReportAgentAvailabilityForAutoAndManualGroupAllocation() {
        // 确保本隔离测试库初始无残留在线 Worker，避免影响 AUTOMATIC_PLATFORM_ALLOCATION 负例判定
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).deleteMany(new Document());

        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm02214-agent"), TaskDto.STATUS_EDIT,
                srcConnId, tgtConnId, List.of("orders"), adminId.user());
        TaskDto taskDto = taskService.findById(taskId, adminId.user());

        // 1. AUTOMATIC_PLATFORM_ALLOCATION 无可用 Worker -> ERROR
        taskDto.setAccessNodeType(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
        List<TaskDagCheckLog> autoErr = agentStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(1, autoErr.size());
        assertEquals(Level.ERROR, autoErr.get(0).getGrade(), "无在线 Worker 应输出 ERROR: " + autoErr);

        // 2. 播种 2 个在线 Worker -> AUTOMATIC_PLATFORM_ALLOCATION 输出 INFO 且包含 2 个逗号拼接主机名
        String agent1 = "agent-auto-1-" + shortTag();
        String agent2 = "agent-auto-2-" + shortTag();
        ObjectId w1Id = seed.seedOnlineWorker(agent1, adminId.user());
        ObjectId w2Id = seed.seedOnlineWorker(agent2, adminId.user());
        String host1 = seed.findWorkerDoc(w1Id).getString("hostname");
        String host2 = seed.findWorkerDoc(w2Id).getString("hostname");

        List<TaskDagCheckLog> autoOk = agentStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertAll("自动分配有 2 个在线 Worker 时输出 INFO 且含逗号拼接主机名",
                () -> assertEquals(1, autoOk.size()),
                () -> assertEquals(Level.INFO, autoOk.get(0).getGrade()),
                () -> assertTrue(autoOk.get(0).getLog().contains(host1), autoOk.get(0).getLog()),
                () -> assertTrue(autoOk.get(0).getLog().contains(host2), autoOk.get(0).getLog()),
                () -> assertTrue(autoOk.get(0).getLog().contains(","), autoOk.get(0).getLog())
        );

        // 3. MANUALLY_SPECIFIED_BY_THE_USER 指定不存在的引擎 -> ERROR；指定在线 agent1 -> INFO
        taskDto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        taskDto.setAccessNodeProcessId("non-existent-agent-" + shortTag());
        List<TaskDagCheckLog> manualErr = agentStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(Level.ERROR, manualErr.get(0).getGrade());

        taskDto.setAccessNodeProcessId(agent1);
        List<TaskDagCheckLog> manualOk = agentStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(Level.INFO, manualOk.get(0).getGrade());
        assertTrue(manualOk.get(0).getLog().contains(host1), manualOk.get(0).getLog());

        // 4. MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP 指定分组：分组内全部离线 -> ERROR；分组含在线 agent2 -> INFO
        String offlineGroupId = "grp-off-" + shortTag();
        seed.seedRawBson(COLL_AGENT_GROUP, new Document()
                .append("groupId", offlineGroupId)
                .append("name", "OfflineGroup")
                .append("agentIds", List.of("offline-agent-x"))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        taskDto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
        taskDto.setAccessNodeProcessId(offlineGroupId);
        List<TaskDagCheckLog> groupErr = agentStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(Level.ERROR, groupErr.get(0).getGrade());

        String onlineGroupId = "grp-on-" + shortTag();
        seed.seedRawBson(COLL_AGENT_GROUP, new Document()
                .append("groupId", onlineGroupId)
                .append("name", "OnlineGroup")
                .append("agentIds", List.of(agent2))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        taskDto.setAccessNodeProcessId(onlineGroupId);
        List<TaskDagCheckLog> groupOk = agentStrategy.getLogs(taskDto, adminId.user(), Locale.SIMPLIFIED_CHINESE);
        assertEquals(Level.INFO, groupOk.get(0).getGrade());
        assertTrue(groupOk.get(0).getLog().contains(host2), groupOk.get(0).getLog());
    }

    private TaskDto buildMigrateUnionTask(ObjectId taskId, Boolean syncSourcePartitionTableEnable) {
        DatabaseNode src = databaseNode("mu-src", srcConnId, List.of("orders"), "custom");
        src.setSyncSourcePartitionTableEnable(syncSourcePartitionTableEnable);
        MigrateUnionProcessorNode unionNode = new MigrateUnionProcessorNode();
        unionNode.setId("mu-union");
        unionNode.setName("UnionAll");
        DatabaseNode tgt = databaseNode("mu-tgt", tgtConnId, null, null);

        TaskDto dto = taskService.findById(taskId, adminId.user());
        dto.setDag(buildDag(List.of(src, unionNode, tgt),
                List.of(new Edge("mu-src", "mu-union"), new Edge("mu-union", "mu-tgt"))));
        return dto;
    }

    private String seedAgentGroup(String groupId, List<String> agentIds) {
        seed.seedRawBson(COLL_AGENT_GROUP, new Document()
                .append("groupId", groupId)
                .append("name", groupId)
                .append("agentIds", agentIds)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        return groupId;
    }

    private ObjectId seedConnectionWithAgentGroup(String namePrefix, String groupId) {
        ObjectId connId = seed.seedConnection(seed.uniqueName(namePrefix), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(connId)),
                new Update()
                        .set("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                        .set("accessNodeProcessId", groupId),
                TmTestData.COLL_CONNECTIONS);
        return connId;
    }

    private ObjectId seedConnectionWithManualAgent(String namePrefix, String agentProcessId) {
        ObjectId connId = seed.seedConnection(seed.uniqueName(namePrefix), "Mysql", "mysql-hash",
                Map.of("host", "127.0.0.1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(connId)),
                new Update()
                        .set("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .set("accessNodeProcessId", agentProcessId)
                        .set("accessNodeProcessIdList", List.of(agentProcessId)),
                TmTestData.COLL_CONNECTIONS);
        return connId;
    }

    private void seedTaskNodeMetadata(ObjectId taskId, String nodeId, String tableName) {
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("qualified_name", "IT_TASK_" + taskId.toHexString() + "_" + nodeId + "_" + tableName + "_" + shortTag())
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("taskId", taskId.toHexString())
                .append("nodeId", nodeId)
                .append("fields", List.of(new Document("field_name", "id")
                        .append("original_field_name", "id")
                        .append("data_type", "INT")
                        .append("primaryKey", true)
                        .append("primary_key_position", 1)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private void seedSourceTableMeta(ObjectId connId, String tableName) {
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("qualified_name", "IT_SRC_" + connId.toHexString() + "_" + tableName + "_" + shortTag())
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("source", new Document("_id", connId.toHexString()))
                .append("fields", List.of(new Document("field_name", "id").append("primaryKey", true)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private static TaskDagCheckLog buildCheckLog(ObjectId taskId, String nodeId, Level grade, String text, Date createAt) {
        TaskDagCheckLog log = TaskDagCheckLog.builder()
                .taskId(taskId.toHexString())
                .nodeId(nodeId)
                .checkType(DagOutputTemplateEnum.TASK_SETTING_CHECK.name())
                .grade(grade)
                .log(text)
                .build();
        log.setCreateAt(createAt);
        return log;
    }

    private static TableNode tableNode(String id, String tableName, ObjectId connId) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setTableName(tableName);
        node.setConnectionId(connId.toHexString());
        return node;
    }

    private static DatabaseNode databaseNode(String id, ObjectId connId, List<String> tableNames, String selectType) {
        DatabaseNode node = new DatabaseNode();
        node.setId(id);
        node.setName(id);
        node.setConnectionId(connId.toHexString());
        node.setTableNames(tableNames);
        node.setMigrateTableSelectType(selectType);
        return node;
    }

    private static FieldRenameProcessorNode renameNode(String id, String name) {
        FieldRenameProcessorNode node = new FieldRenameProcessorNode();
        node.setId(id);
        node.setName(name);
        return node;
    }

    private static DAG buildDag(List<Node> nodes, List<Edge> edges) {
        Dag raw = new Dag();
        raw.setNodes(nodes);
        raw.setEdges(edges);
        return DAG.build(raw);
    }

    @SuppressWarnings("unchecked")
    private static Set<String> extractWarnCodes(BizException ex) {
        assertNotNull(ex.getArgs(), "Task.ListWarnMessage 应携带错误详情 Map");
        assertTrue(ex.getArgs().length > 0 && ex.getArgs()[0] instanceof Map<?, ?>);
        Map<String, List<Message>> map = (Map<String, List<Message>>) ex.getArgs()[0];
        return map.values().stream()
                .flatMap(List::stream)
                .map(Message::getCode)
                .collect(Collectors.toSet());
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
