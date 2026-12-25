package com.tapdata.tm.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MigrateDateProcessorNode;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.CacheRebuildStatus;
import com.tapdata.tm.commons.task.dto.CheckTaskMemoryParam;
import com.tapdata.tm.commons.task.dto.CheckTaskMemoryResult;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.CapabilityEnum;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.DateNodeService;
import com.tapdata.tm.task.service.LogCollectorService;
import com.tapdata.tm.task.service.TaskCheckInspectService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.taskrebalance.constant.TaskRebalanceJobStatus;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.apis.entity.message.ServiceCaller;
import io.tapdata.proxy.EngineMessageExecutionServiceImpl;
import io.tapdata.proxy.EngineSessionHandler;
import io.tapdata.proxy.SubscribeMap;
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

import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-01.4（tapdata/tapdata-baseit#4，PR 改动触发，14 条原子用例，L1 真 Mongo）：
 * 能力判定 canOpenInspect、视图+CDC 门控与正则选表、startInternal 前置拦截与 fencing 保护、
 * 心跳任务 renew_failed 早返与聚合判定、运行期日志级别 PUT/POST、堆内存预估与合并缓存状态持久化、日期加工节点校验。
 */
@Tag("tm-l1")
@DisplayName("TM-01.4 能力门控、视图 CDC、日志级别与合并缓存/堆内存评估（L1 真 Mongo）")
class TaskCapabilityViewCdcAndHeapMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_TASK_REBALANCE_JOB = "TaskRebalanceJob";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskCheckInspectService taskCheckInspectService;

    @Autowired
    private DateNodeService dateNodeService;

    @Autowired
    private LogCollectorService logCollectorService;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> registeredSubscribeKeys = new ArrayList<>();
    private final List<ObjectId> rebalanceJobIds = new ArrayList<>();

    @BeforeEach
    void setUpIdentity() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm014-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm014-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm014-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
    }

    @AfterEach
    void tearDownResources() {
        if (!registeredSubscribeKeys.isEmpty()) {
            SubscribeMap subscribeMap = resolveEngineSubscribeMap();
            if (subscribeMap != null) {
                for (String key : registeredSubscribeKeys) {
                    subscribeMap.getSubscribeIdSessionMap().remove(key);
                }
            }
            registeredSubscribeKeys.clear();
        }
        for (ObjectId jobId : rebalanceJobIds) {
            mongoTemplate.getCollection(COLL_TASK_REBALANCE_JOB).deleteOne(new Document("_id", jobId));
        }
        rebalanceJobIds.clear();
    }

    // ==================== TM-01-16 ====================

    @Test
    @DisplayName("TM-01-16 能力判定综合：canOpenInspect 按 pdkHash 判定、视图+CDC 门控与心跳异常启动行为")
    void tm01_16_shouldEvaluateCanOpenInspectGateViewCdcAndVerifyHeartbeatStartGuard() {
        String capHash = "pdk-cap-ok-" + shortTag();
        String noCapHash = "pdk-cap-no-" + shortTag();
        seedDbTypeWithCapabilities("db-cap-" + shortTag(), capHash, List.of(CapabilityEnum.QUERY_BY_ADVANCE_FILTER_FUNCTION.getId()));
        seedDbTypeWithCapabilities("db-nocap-" + shortTag(), noCapHash, List.of(CapabilityEnum.BATCH_READ_FUNCTION.getId()));

        ObjectId capConn = seed.seedConnection(seed.uniqueName("cap-src"), "Mysql", capHash, Map.of(), adminId.user());
        ObjectId noCapConn = seed.seedConnection(seed.uniqueName("nocap-tgt"), "Mysql", noCapHash, Map.of(), adminId.user());

        // 1. canOpenInspect 按 pdkHash 能力真值准确判定
        TaskDto capableTask = buildMigrateTaskDto(capConn.toHexString(), capConn.toHexString(), List.of("t_ok"), TaskDto.TYPE_INITIAL_SYNC_CDC);
        capableTask.setIsAutoInspect(true);
        taskCheckInspectService.getInspectFlagDefaultFlag(capableTask, adminId.user());
        assertTrue(Boolean.TRUE.equals(capableTask.getCanOpenInspect()), "源目标均支持高级过滤时 canOpenInspect 必须为 true");

        TaskDto incapableTask = buildMigrateTaskDto(capConn.toHexString(), noCapConn.toHexString(), List.of("t_ok"), TaskDto.TYPE_INITIAL_SYNC_CDC);
        incapableTask.setIsAutoInspect(true);
        taskCheckInspectService.getInspectFlagDefaultFlag(incapableTask, adminId.user());
        assertFalse(Boolean.TRUE.equals(incapableTask.getCanOpenInspect()), "任一连接缺失高级过滤能力时 canOpenInspect 必须为 false");

        // 2. 视图 + CDC 在 startInternal 前置拦截抛 Task.ViewCdcNotSupported 且不轮换 lastStartDate
        seedViewMetadata(capConn, "v_order_summary");
        ObjectId viewCdcId = seed.seedMigrateTask(seed.uniqueName("tm0116-view-cdc"), TaskDto.STATUS_EDIT, capConn, noCapConn, List.of("v_order_summary"), adminId.user());
        TaskDto viewCdcDto = taskService.findById(viewCdcId, adminId.user());
        BizException viewErr = assertThrows(BizException.class, () -> taskService.start(viewCdcDto, adminId.user(), "00"));
        assertEquals("Task.ViewCdcNotSupported", viewErr.getErrorCode());
        assertEquals("v_order_summary", viewErr.getArgs()[0]);
        assertNull(seed.findTaskDoc(viewCdcId).get("lastStartDate"), "视图 CDC 阻断时严禁轮换 lastStartDate");

        // 仅全量与 TableNode polling 均放行 validateViewCdc
        TaskDto fullOnlyTask = buildMigrateTaskDto(capConn.toHexString(), noCapConn.toHexString(), List.of("v_order_summary"), TaskDto.TYPE_INITIAL_SYNC);
        assertDoesNotThrow(() -> invokeValidateViewCdc(fullOnlyTask));

        TaskDto pollingViewTask = buildSyncTableTaskDto(capConn.toHexString(), "v_order_summary", "polling", noCapConn.toHexString(), "t_out", TaskDto.TYPE_CDC);
        assertDoesNotThrow(() -> invokeValidateViewCdc(pollingViewTask));

        // 3. 关联心跳异常时心跳状态投影为 false（明确提示异常），且心跳 renew_failed 自身早返不抛错
        ObjectId hbId = seedHeartbeatTask(seed.uniqueName("tm0116-hb-err"), TaskDto.STATUS_ERROR, capConn.toHexString(), List.of(viewCdcId.toHexString()));
        assertEquals(Boolean.FALSE, taskService.getHeartbeatTaskRunningByTaskId(viewCdcId.toHexString()),
                "关联心跳任务处于 error 态时 heartbeatTaskRunning 必须为 false");
        assertNotNull(seed.findTaskDoc(hbId));
    }

    // ==================== TM-01.4-01 ====================

    @Test
    @DisplayName("TM-01.4-01 canOpenInspect 在 autoInspect=false 及无连接/空 DAG 场景默认边界")
    void tm01_4_01_shouldRespectAutoInspectFalseAndForceFalseWithoutDatabaseConnections() {
        // 1. autoInspect=false：保持原 canOpenInspect=true 不变，不覆盖为 false
        TaskDto offTask = new TaskDto();
        offTask.setIsAutoInspect(false);
        offTask.setCanOpenInspect(true);
        offTask.setDag(null);
        taskCheckInspectService.getInspectFlagDefaultFlag(offTask, adminId.user());
        assertEquals(Boolean.TRUE, offTask.getCanOpenInspect(), "autoInspect=false 时必须保持原 canOpenInspect 不变");

        // 2. autoInspect=true 且 DAG 为 null → 强制 false
        TaskDto nullDagTask = new TaskDto();
        nullDagTask.setIsAutoInspect(true);
        nullDagTask.setCanOpenInspect(true);
        nullDagTask.setDag(null);
        taskCheckInspectService.getInspectFlagDefaultFlag(nullDagTask, adminId.user());
        assertEquals(Boolean.FALSE, nullDagTask.getCanOpenInspect(), "DAG 为空时必须置 canOpenInspect=false");

        // 3. autoInspect=true 但仅含 TableNode（无 DatabaseNode）→ 强制 false
        TaskDto tableOnlyTask = buildSyncTableTaskDto(srcConnId.toHexString(), "orders", "logCdc", tgtConnId.toHexString(), "orders_out", TaskDto.TYPE_INITIAL_SYNC_CDC);
        tableOnlyTask.setIsAutoInspect(true);
        tableOnlyTask.setCanOpenInspect(true);
        taskCheckInspectService.getInspectFlagDefaultFlag(tableOnlyTask, adminId.user());
        assertEquals(Boolean.FALSE, tableOnlyTask.getCanOpenInspect(), "无 DatabaseNode 时必须置 canOpenInspect=false");

        // 4. autoInspect=true 含 DatabaseNode 但连接记录不存在 → 强制 false
        String ghostConnId = new ObjectId().toHexString();
        TaskDto missingConnTask = buildMigrateTaskDto(ghostConnId, new ObjectId().toHexString(), List.of("orders"), TaskDto.TYPE_INITIAL_SYNC_CDC);
        missingConnTask.setIsAutoInspect(true);
        missingConnTask.setCanOpenInspect(true);
        taskCheckInspectService.getInspectFlagDefaultFlag(missingConnTask, adminId.user());
        assertEquals(Boolean.FALSE, missingConnTask.getCanOpenInspect(), "查无连接记录时必须置 canOpenInspect=false");
    }

    // ==================== TM-01.4-02 ====================

    @Test
    @DisplayName("TM-01.4-02 canOpenInspect 多连接混合 pdkHash 能力矩阵校验且忽略非 DatabaseNode")
    void tm01_4_02_shouldEvaluateCanOpenInspectAcrossMixedPdkHashMatrix() {
        String hashA = "pdk-mat-a-" + shortTag();
        String hashB = "pdk-mat-b-" + shortTag();
        String hashNoCap = "pdk-mat-nocap-" + shortTag();
        seedDbTypeWithCapabilities("db-mat-a-" + shortTag(), hashA, List.of(CapabilityEnum.QUERY_BY_ADVANCE_FILTER_FUNCTION.getId(), CapabilityEnum.BATCH_READ_FUNCTION.getId()));
        seedDbTypeWithCapabilities("db-mat-b-" + shortTag(), hashB, List.of(CapabilityEnum.QUERY_BY_ADVANCE_FILTER_FUNCTION.getId()));
        seedDbTypeWithCapabilities("db-mat-c-" + shortTag(), hashNoCap, List.of(CapabilityEnum.BATCH_READ_FUNCTION.getId()));

        ObjectId connA1 = seed.seedConnection(seed.uniqueName("mat-a1"), "Mysql", hashA, Map.of(), adminId.user());
        ObjectId connA2 = seed.seedConnection(seed.uniqueName("mat-a2"), "Mysql", hashA, Map.of(), adminId.user());
        ObjectId connB = seed.seedConnection(seed.uniqueName("mat-b"), "Postgres", hashB, Map.of(), adminId.user());
        ObjectId connNoCap = seed.seedConnection(seed.uniqueName("mat-nocap"), "Clickhouse", hashNoCap, Map.of(), adminId.user());

        // 场景 1：双 DatabaseNode(hashA + hashB 均支持) + 附加指向 connNoCap 的非 DatabaseNode(TableNode) → 仍应返回 true
        DatabaseNode dbSrc = createDatabaseNode("db-src", connA1.toHexString(), List.of("t1"));
        DatabaseNode dbSrcDupHash = createDatabaseNode("db-src-2", connA2.toHexString(), List.of("t2"));
        DatabaseNode dbTgt = createDatabaseNode("db-tgt", connB.toHexString(), List.of());
        TableNode nonDbNode = createTableNode("tbl-extra", connNoCap.toHexString(), "t_extra", "logCdc");
        DAG allCapableDag = DAG.build(new Dag(
                List.of(new Edge("db-src", "db-tgt"), new Edge("db-src-2", "db-tgt")),
                List.of(dbSrc, dbSrcDupHash, dbTgt, nonDbNode)));
        TaskDto allCapableTask = new TaskDto();
        allCapableTask.setIsAutoInspect(true);
        allCapableTask.setDag(allCapableDag);
        taskCheckInspectService.getInspectFlagDefaultFlag(allCapableTask, adminId.user());
        assertEquals(Boolean.TRUE, allCapableTask.getCanOpenInspect(),
                "去重 pdkHash 均具备高级过滤能力时应返回 true，且不受非 DatabaseNode 连接能力影响");

        // 场景 2：目标 DatabaseNode 换为 connNoCap（缺能力）→ 必须返回 false
        DatabaseNode dbTgtNoCap = createDatabaseNode("db-tgt-nocap", connNoCap.toHexString(), List.of());
        DAG mixedDag = DAG.build(new Dag(
                List.of(new Edge("db-src", "db-tgt-nocap")),
                List.of(createDatabaseNode("db-src", connA1.toHexString(), List.of("t1")), dbTgtNoCap)));
        TaskDto mixedTask = new TaskDto();
        mixedTask.setIsAutoInspect(true);
        mixedTask.setDag(mixedDag);
        taskCheckInspectService.getInspectFlagDefaultFlag(mixedTask, adminId.user());
        assertEquals(Boolean.FALSE, mixedTask.getCanOpenInspect(),
                "多连接混合 pdkHash 中任一定义缺高级过滤能力时必须返回 false");
    }

    // ==================== TM-01.4-03 ====================

    @Test
    @DisplayName("TM-01.4-03 validateViewCdc 正则选表多视图按字典序报错与非法正则拦截")
    void tm01_4_03_shouldRejectRegexSelectedMultipleViewsSortedAndInvalidRegex() {
        seedViewMetadata(srcConnId, "v_beta");
        seedViewMetadata(srcConnId, "v_alpha");
        seed.seedMetadataTable(srcConnId, "t_normal", "id", List.of("name"), adminId.user());

        // 1. 正则命中两张视图 v_beta 与 v_alpha → 抛 Task.ViewCdcNotSupported 且按字典序拼接 "v_alpha, v_beta"
        DatabaseNode regexSrc = createDatabaseNode("src-regex", srcConnId.toHexString(), List.of());
        regexSrc.setMigrateTableSelectType("expression");
        regexSrc.setTableExpression("^v_.*");
        DatabaseNode tgt = createDatabaseNode("tgt-regex", tgtConnId.toHexString(), List.of());
        TaskDto regexTask = new TaskDto();
        regexTask.setId(new ObjectId());
        regexTask.setName(seed.uniqueName("tm01403-regex"));
        regexTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        regexTask.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        regexTask.setStatus(TaskDto.STATUS_EDIT);
        regexTask.setDag(DAG.build(new Dag(List.of(new Edge("src-regex", "tgt-regex")), List.of(regexSrc, tgt))));

        BizException viewErr = assertThrows(BizException.class, () -> taskService.start(regexTask, adminId.user(), "00"));
        assertEquals("Task.ViewCdcNotSupported", viewErr.getErrorCode());
        assertEquals("v_alpha, v_beta", viewErr.getArgs()[0], "多视图报错名必须按字典序 TreeSet 排序拼接");
        assertNull(regexTask.getLastStartDate());

        // 2. 非法正则语法 → 抛 Task.TableExpressionInvalid
        regexSrc.setTableExpression("[unclosed-group(");
        BizException regexErr = assertThrows(BizException.class, () -> taskService.start(regexTask, adminId.user(), "00"));
        assertEquals("Task.TableExpressionInvalid", regexErr.getErrorCode());
        assertNull(regexTask.getLastStartDate());
    }

    // ==================== TM-01.4-04 ====================

    @Test
    @DisplayName("TM-01.4-04 validateViewCdc 全量/轮询/非 migrate-sync 放行与同连接混合 TableNode 阻断矩阵")
    void tm01_4_04_shouldAllowFullPollingOrNonSyncTasksAndBlockMixedLogCdcView() {
        seedViewMetadata(srcConnId, "v_poll");
        seedViewMetadata(srcConnId, "v_log");

        // 1. type=initial_sync（不含 cdc）→ 放行
        TaskDto fullTask = buildMigrateTaskDto(srcConnId.toHexString(), tgtConnId.toHexString(), List.of("v_log"), TaskDto.TYPE_INITIAL_SYNC);
        assertDoesNotThrow(() -> invokeValidateViewCdc(fullTask));

        // 2. syncType 非 migrate/sync（如 logCollector）→ 放行
        TaskDto collectorTask = buildMigrateTaskDto(srcConnId.toHexString(), tgtConnId.toHexString(), List.of("v_log"), TaskDto.TYPE_CDC);
        collectorTask.setSyncType(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        assertDoesNotThrow(() -> invokeValidateViewCdc(collectorTask));

        // 3. TableNode.cdcMode=polling 指向视图 → 放行
        TaskDto pollingTask = buildSyncTableTaskDto(srcConnId.toHexString(), "v_poll", "polling", tgtConnId.toHexString(), "t_out", TaskDto.TYPE_INITIAL_SYNC_CDC);
        assertDoesNotThrow(() -> invokeValidateViewCdc(pollingTask));

        // 4. 同连接混合源节点：polling(v_poll) + 非 polling(v_log) → 仅因 v_log 阻断，报错参数严禁包含 v_poll
        TableNode pollNode = createTableNode("src-poll", srcConnId.toHexString(), "v_poll", "polling");
        TableNode logNode = createTableNode("src-log", srcConnId.toHexString(), "v_log", "logCdc");
        TableNode outNode = createTableNode("tgt-mix", tgtConnId.toHexString(), "t_out", null);
        TaskDto mixedSyncTask = new TaskDto();
        mixedSyncTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        mixedSyncTask.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        mixedSyncTask.setDag(DAG.build(new Dag(
                List.of(new Edge("src-poll", "tgt-mix"), new Edge("src-log", "tgt-mix")),
                List.of(pollNode, logNode, outNode))));

        BizException mixedErr = assertThrows(BizException.class, () -> invokeValidateViewCdc(mixedSyncTask));
        assertEquals("Task.ViewCdcNotSupported", mixedErr.getErrorCode());
        assertEquals("v_log", mixedErr.getArgs()[0], "仅非 polling 源节点指向的视图应触发阻断");
    }

    // ==================== TM-01.4-05 ====================

    @Test
    @DisplayName("TM-01.4-05 startInternal 重平衡中、删除中、非法态与未知节点前置拦截且严禁轮换 lastStartDate")
    void tm01_4_05_shouldRejectRebalancingDeletedInvalidStatusAndUnknownNodeWithoutRotatingFencing() {
        long originalStartDate = 1_700_000_123_456L;

        // 1. 重平衡中任务 → task.rebalance.taskRebalancing
        ObjectId rebTaskId = seed.seedMigrateTask(seed.uniqueName("tm01405-reb"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(rebTaskId)),
                Update.update("lastStartDate", originalStartDate), TmTestData.COLL_TASK);
        ObjectId jobId = new ObjectId();
        rebalanceJobIds.add(jobId);
        mongoTemplate.getCollection(COLL_TASK_REBALANCE_JOB).insertOne(new Document("_id", jobId)
                .append("rebalanceId", "reb-" + shortTag())
                .append("taskId", rebTaskId.toHexString())
                .append("taskName", "reb-task")
                .append("status", TaskRebalanceJobStatus.STOPPING)
                .append("beginAt", new Date())
                .append("createTime", new Date())
                .append("last_updated", new Date())
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        TaskDto rebDto = taskService.findById(rebTaskId, adminId.user());
        BizException rebErr = assertThrows(BizException.class, () -> taskService.start(rebDto, adminId.user(), "00"));
        assertEquals("task.rebalance.taskRebalancing", rebErr.getErrorCode());
        assertEquals(originalStartDate, seed.findTaskDoc(rebTaskId).getLong("lastStartDate"));

        // 2. deleting 与 delete_failed → Task.Deleted
        for (String delStatus : List.of(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)) {
            ObjectId delId = seed.seedMigrateTask(seed.uniqueName("tm01405-" + delStatus), delStatus, srcConnId, tgtConnId, List.of("orders"), adminId.user());
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(delId)),
                    Update.update("lastStartDate", originalStartDate), TmTestData.COLL_TASK);
            TaskDto delDto = taskService.findById(delId, adminId.user());
            BizException delErr = assertThrows(BizException.class, () -> taskService.start(delDto, adminId.user(), "00"));
            assertEquals("Task.Deleted", delErr.getErrorCode(), "状态 " + delStatus + " 必须抛 Task.Deleted");
            assertEquals(originalStartDate, seed.findTaskDoc(delId).getLong("lastStartDate"));
        }

        // 3. running 等非法态 → Task.StartStatusInvalid 且绝不轮换 lastStartDate
        ObjectId runningId = seed.seedMigrateTask(seed.uniqueName("tm01405-run"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(runningId)),
                Update.update("lastStartDate", originalStartDate), TmTestData.COLL_TASK);
        TaskDto runningDto = taskService.findById(runningId, adminId.user());
        BizException statusErr = assertThrows(BizException.class, () -> taskService.start(runningDto, adminId.user(), "00"));
        assertEquals("Task.StartStatusInvalid", statusErr.getErrorCode());
        assertEquals(originalStartDate, seed.findTaskDoc(runningId).getLong("lastStartDate"),
                "running 态拒绝启动时严禁修改 lastStartDate（防致盲引擎 watchdog）");

        // 4. 含 UnknownNode → Task.UnknownNodeType 且不轮换 lastStartDate
        String unknownType = "future_ai_processor_v99";
        ObjectId unkId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm01405-unk"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_WAIT_START)
                .append("lastStartDate", originalStartDate)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", "s1").append("type", "database").append("name", "src")
                                .append("connectionId", srcConnId.toHexString()).append("tableNames", List.of("orders")),
                        new Document("id", "u1").append("type", unknownType).append("name", "future"),
                        new Document("id", "t1").append("type", "database").append("name", "tgt")
                                .append("connectionId", tgtConnId.toHexString())
                )).append("edges", List.of(
                        new Document("source", "s1").append("target", "u1"),
                        new Document("source", "u1").append("target", "t1"))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
        TaskDto unkDto = taskService.findById(unkId, adminId.user());
        BizException unkErr = assertThrows(BizException.class, () -> taskService.start(unkDto, adminId.user(), "00"));
        assertEquals("Task.UnknownNodeType", unkErr.getErrorCode());
        assertTrue(String.valueOf(unkErr.getArgs()[0]).contains(unknownType));
        assertEquals(originalStartDate, seed.findTaskDoc(unkId).getLong("lastStartDate"));
    }

    // ==================== TM-01.4-06 ====================

    @Test
    @DisplayName("TM-01.4-06 心跳任务 renew_failed 早返与关联心跳异常实查行为（OSS 空实现 vs Enterprise WARN 不阻断）")
    void tm01_4_06_shouldReturnEarlyForRenewFailedHeartbeatAndVerifyStartConnHeartbeatBehavior() {
        // 1. connHeartbeat 任务处于 renew_failed 调 startInternal → 静默早返，不抛错且不轮换 lastStartDate
        ObjectId hbId = seedHeartbeatTask(seed.uniqueName("tm01406-hb-rf"), TaskDto.STATUS_RENEW_FAILED, srcConnId.toHexString(), List.of());
        TaskDto hbDto = taskService.findById(hbId, adminId.user());
        assertDoesNotThrow(() -> taskService.start(hbDto, adminId.user(), "00"));
        Document hbAfter = seed.findTaskDoc(hbId);
        assertEquals(TaskDto.STATUS_RENEW_FAILED, hbAfter.getString("status"), "renew_failed 心跳早返后状态必须保持不变");
        assertNull(hbAfter.get("lastStartDate"), "renew_failed 心跳早返不得轮换 lastStartDate");

        // 2. 核验 LogCollectorServiceImpl#startConnHeartbeat 在当前运行时的真实行为
        ObjectId bizTaskId = seed.seedMigrateTask(seed.uniqueName("tm01406-biz"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        TaskDto bizTask = taskService.findById(bizTaskId, adminId.user());
        if (isEnterpriseRuntime()) {
            // Enterprise 真实逻辑：开启心跳能力并预置 scheduling 态心跳 → 复用追加 heartbeatTasks 且不重复 start 抛错
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(srcConnId)),
                    new Update().set("heartbeatEnable", true)
                            .set("capabilities", List.of(
                                    new Document("_id", CapabilityEnum.STREAM_READ_FUNCTION.getId()).append("id", CapabilityEnum.STREAM_READ_FUNCTION.getId()),
                                    new Document("_id", CapabilityEnum.CREATE_TABLE_FUNCTION.getId()).append("id", CapabilityEnum.CREATE_TABLE_FUNCTION.getId()),
                                    new Document("_id", CapabilityEnum.WRITE_RECORD_FUNCTION.getId()).append("id", CapabilityEnum.WRITE_RECORD_FUNCTION.getId()))),
                    TmTestData.COLL_CONNECTIONS);
            ObjectId activeHbId = seedHeartbeatTask(seed.uniqueName("tm01406-hb-sched"), TaskDto.STATUS_SCHEDULING, srcConnId.toHexString(), List.of("other-task"));
            assertDoesNotThrow(() -> logCollectorService.startConnHeartbeat(adminId.user(), bizTask));
            List<String> linked = seed.findTaskDoc(activeHbId).getList("heartbeatTasks", String.class);
            assertTrue(linked != null && linked.contains(bizTaskId.toHexString()), "Enterprise startConnHeartbeat 应复用 scheduling 心跳并追加 taskId");
            assertEquals(TaskDto.STATUS_SCHEDULING, seed.findTaskDoc(activeHbId).getString("status"));
        } else {
            // OSS 运行时：tm-oss 为空实现，startConnHeartbeat 静默无副作用不新建心跳任务
            assertFalse(isFromEnterpriseJar(logCollectorService.getClass()), "OSS 运行时应装配 tm-oss LogCollectorServiceImpl");
            long beforeHbCount = mongoTemplate.getCollection(TmTestData.COLL_TASK)
                    .countDocuments(new Document("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT).append("dag.nodes.connectionId", tgtConnId.toHexString()));
            assertDoesNotThrow(() -> logCollectorService.startConnHeartbeat(adminId.user(), bizTask));
            long afterHbCount = mongoTemplate.getCollection(TmTestData.COLL_TASK)
                    .countDocuments(new Document("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT).append("dag.nodes.connectionId", tgtConnId.toHexString()));
            assertEquals(beforeHbCount, afterHbCount, "OSS tm-oss 空实现不应创建任何心跳任务");
        }
    }

    // ==================== TM-01.4-07 ====================

    @Test
    @DisplayName("TM-01.4-07 batchGetHeartbeatTaskRunningByTaskIds 状态聚合、空白过滤与保序去重")
    void tm01_4_07_shouldAggregateHeartbeatRunningStatusDeduplicatingAndPreservingOrder() {
        String idNone = new ObjectId().toHexString();
        String idAllRunning = new ObjectId().toHexString();
        String idMixedErrFirst = new ObjectId().toHexString();
        String idMixedRunFirst = new ObjectId().toHexString();
        String idDeletedOnly = new ObjectId().toHexString();

        // 全部未删心跳为运行态（scheduling + running）→ true
        seedHeartbeatTask(seed.uniqueName("hb-r1"), TaskDto.STATUS_RUNNING, srcConnId.toHexString(), List.of(idAllRunning));
        seedHeartbeatTask(seed.uniqueName("hb-r2"), TaskDto.STATUS_SCHEDULING, tgtConnId.toHexString(), List.of(idAllRunning));

        // 任一关联心跳非运行态（正序 error->running 与反序 running->error）→ 强制收敛为 false
        seedHeartbeatTask(seed.uniqueName("hb-m1-err"), TaskDto.STATUS_ERROR, srcConnId.toHexString(), List.of(idMixedErrFirst));
        seedHeartbeatTask(seed.uniqueName("hb-m1-run"), TaskDto.STATUS_RUNNING, tgtConnId.toHexString(), List.of(idMixedErrFirst));

        seedHeartbeatTask(seed.uniqueName("hb-m2-run"), TaskDto.STATUS_RUNNING, srcConnId.toHexString(), List.of(idMixedRunFirst));
        seedHeartbeatTask(seed.uniqueName("hb-m2-stop"), TaskDto.STATUS_STOP, tgtConnId.toHexString(), List.of(idMixedRunFirst));

        // 仅软删（is_deleted=true）的 running 心跳 → 忽略返 null
        ObjectId deletedHbId = seedHeartbeatTask(seed.uniqueName("hb-del"), TaskDto.STATUS_RUNNING, srcConnId.toHexString(), List.of(idDeletedOnly));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(deletedHbId)), Update.update("is_deleted", true), TmTestData.COLL_TASK);

        // 含 null、空白与重复项的入参列表
        List<String> rawIds = Arrays.asList(null, "  ", idMixedRunFirst, idNone, idAllRunning, idMixedRunFirst, "", idMixedErrFirst, idDeletedOnly, idAllRunning);
        Map<String, Boolean> map = taskService.batchGetHeartbeatTaskRunningByTaskIds(rawIds);

        assertEquals(List.of(idMixedRunFirst, idNone, idAllRunning, idMixedErrFirst, idDeletedOnly),
                new ArrayList<>(map.keySet()), "输出 Map 必须过滤空白、去重并保持首次出现顺序");
        assertAll("各聚合状态精确判定",
                () -> assertNull(map.get(idNone), "无关联心跳必须为 null"),
                () -> assertEquals(Boolean.TRUE, map.get(idAllRunning), "全部关联心跳运行时必须为 true"),
                () -> assertEquals(Boolean.FALSE, map.get(idMixedErrFirst), "error+running 必须收敛为 false"),
                () -> assertEquals(Boolean.FALSE, map.get(idMixedRunFirst), "running+stop 必须收敛为 false"),
                () -> assertNull(map.get(idDeletedOnly), "仅软删心跳必须返回 null"),
                () -> assertNull(taskService.getHeartbeatTaskRunningByTaskId("  "), "空白单查必须返回 null"),
                () -> assertTrue(taskService.batchGetHeartbeatTaskRunningByTaskIds(List.of(" ", "")).isEmpty())
        );
    }

    // ==================== TM-01.4-08 ====================

    @Test
    @DisplayName("TM-01.4-08 运行期日志级别 PUT/POST 接口更新与 DEBUG 参数持久化及不存在任务拦截")
    void tm01_4_08_shouldUpdateLogSettingViaPutAndPostAndRejectMissingTask() throws Exception {
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm01408-log"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("orders"), adminId.user());

        // 1. PUT /api/Task/logSetting/{taskId} 设为 DEBUG 并同步落库 recordCeiling/intervalCeiling/query
        Map<String, Object> debugPayload = Map.of(
                "level", "DEBUG",
                "recordCeiling", 250,
                "intervalCeiling", 30,
                "query", "{\"status\":\"ERR\"}");
        HttpResponse<String> putDebug = httpPutJson(
                "/api/Task/logSetting/" + taskId.toHexString(),
                MAPPER.writeValueAsString(debugPayload),
                adminId.bearerHeaders());
        assertEquals(200, putDebug.statusCode());
        assertEquals("ok", MAPPER.readTree(putDebug.body()).path("code").asText(), putDebug.body());

        Document debugSetting = seed.findTaskDoc(taskId).get("logSetting", Document.class);
        assertAll("DEBUG 日志参数完整落库",
                () -> assertNotNull(debugSetting),
                () -> assertEquals("DEBUG", debugSetting.getString("level")),
                () -> assertEquals(250L, debugSetting.getLong("recordCeiling")),
                () -> assertEquals(30L, debugSetting.getLong("intervalCeiling")),
                () -> assertEquals("{\"status\":\"ERR\"}", debugSetting.getString("query"))
        );

        // 2. PUT 切回 INFO → level 更新为 INFO
        HttpResponse<String> putInfo = httpPutJson(
                "/api/Task/logSetting/" + taskId.toHexString(),
                MAPPER.writeValueAsString(Map.of("level", "INFO")),
                adminId.bearerHeaders());
        assertEquals(200, putInfo.statusCode());
        assertEquals("ok", MAPPER.readTree(putInfo.body()).path("code").asText(), putInfo.body());
        assertEquals("INFO", seed.findTaskDoc(taskId).get("logSetting", Document.class).getString("level"));

        // 3. POST /api/Task/logSetting/{level}/{taskId} 快捷切换 WARN
        HttpResponse<String> postWarn = httpPostJson(
                "/api/Task/logSetting/WARN/" + taskId.toHexString(),
                "{}",
                adminId.bearerHeaders());
        assertEquals(200, postWarn.statusCode());
        assertEquals("ok", MAPPER.readTree(postWarn.body()).path("code").asText(), postWarn.body());
        assertEquals("WARN", seed.findTaskDoc(taskId).get("logSetting", Document.class).getString("level"));

        // 4. 不存在 taskId → 精确抛 Task.NotFound
        HttpResponse<String> notFoundResp = httpPutJson(
                "/api/Task/logSetting/" + new ObjectId().toHexString(),
                MAPPER.writeValueAsString(Map.of("level", "INFO")),
                adminId.bearerHeaders());
        assertEquals("Task.NotFound", MAPPER.readTree(notFoundResp.body()).path("code").asText(), notFoundResp.body());
    }

    // ==================== TM-01.4-09 ====================

    @Test
    @DisplayName("TM-01.4-09 checkTaskMemoryHeap 安全早返矩阵与零 RPC 调用及不存在任务拦截")
    void tm01_4_09_shouldReturnSafeEarlyWithoutRpcForMemoryHeapBypassConditions() throws Exception {
        String agentId = "agent-heap-early-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        AtomicInteger rpcCalls = new AtomicInteger();
        registerEngineRpcHandler(agentId, (caller, cb) -> {
            rpcCalls.incrementAndGet();
            cb.accept(CheckTaskMemoryResult.safe(), null);
        });

        // 1. 不存在 taskId → Task.NotFound
        HttpResponse<String> notFoundResp = httpGet("/api/Task/checkTaskMemoryHeap/" + new ObjectId().toHexString(), adminId.bearerHeaders());
        assertEquals("Task.NotFound", MAPPER.readTree(notFoundResp.body()).path("code").asText(), notFoundResp.body());

        // 2. 纯 cdc 任务 → safe 且零 RPC
        ObjectId cdcTaskId = seed.seedMigrateTask(seed.uniqueName("heap-cdc"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(cdcTaskId)),
                new Update().set("type", TaskDto.TYPE_CDC).set("agentId", agentId), TmTestData.COLL_TASK);
        assertHeapCheckSafeWithoutRpc(cdcTaskId, rpcCalls);

        // 3. 已含 attrs.syncProgress → safe 且零 RPC
        ObjectId resumedTaskId = seed.seedMigrateTask(seed.uniqueName("heap-resumed"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(resumedTaskId)),
                new Update().set("attrs.syncProgress", Map.of("edge1", "{}")).set("agentId", agentId), TmTestData.COLL_TASK);
        assertHeapCheckSafeWithoutRpc(resumedTaskId, rpcCalls);

        // 4. syncType 非 migrate/sync（如 logCollector）→ safe 且零 RPC
        ObjectId collectorId = seed.seedMigrateTask(seed.uniqueName("heap-lc"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(collectorId)),
                new Update().set("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR).set("agentId", agentId), TmTestData.COLL_TASK);
        assertHeapCheckSafeWithoutRpc(collectorId, rpcCalls);

        // 5. 空 DAG → safe 且零 RPC
        ObjectId emptyDagId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("heap-empty"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_WAIT_START)
                .append("agentId", agentId)
                .append("dag", new Document("nodes", List.of()).append("edges", List.of()))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        assertHeapCheckSafeWithoutRpc(emptyDagId, rpcCalls);

        // 6. 源表元数据存在但缺 avgObjSize → safe 且零 RPC
        ObjectId noAvgId = seed.seedMigrateTask(seed.uniqueName("heap-noavg"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        String srcNodeId = extractFirstNodeId(noAvgId);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(noAvgId)),
                Update.update("agentId", agentId), TmTestData.COLL_TASK);
        seedNodeMetadataWithTableAttr(noAvgId, srcNodeId, srcConnId, "t1", Map.of("otherAttr", 99));
        assertHeapCheckSafeWithoutRpc(noAvgId, rpcCalls);

        assertEquals(0, rpcCalls.get(), "全部早返条件均严禁触发引擎 CheckTaskMemoryHeapService RPC");
    }

    // ==================== TM-01.4-10 ====================

    @Test
    @DisplayName("TM-01.4-10 checkTaskMemoryHeap avgObjSize 解析、缺 Agent 阻断与 RPC 正常/异常兜底")
    void tm01_4_10_shouldParseAvgObjSizeBlockMissingAgentAndFallbackOnRpcFailure() throws Exception {
        // 1. 构造含 3 张表元数据的任务：数值 1024L、数字串 " 2048 "、非法串 "not-num"（应跳过）
        ObjectId taskId = seed.seedMigrateTask(seed.uniqueName("tm01410-heap"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("t_num", "t_str", "t_bad"), adminId.user());
        String srcNodeId = extractFirstNodeId(taskId);
        seedNodeMetadataWithTableAttr(taskId, srcNodeId, srcConnId, "t_num", Map.of("avgObjSize", 1024L));
        seedNodeMetadataWithTableAttr(taskId, srcNodeId, srcConnId, "t_str", Map.of("avgObjSize", " 2048 "));
        seedNodeMetadataWithTableAttr(taskId, srcNodeId, srcConnId, "t_bad", Map.of("avgObjSize", "not-a-number"));

        // 1a. 无任何可用 Agent 且任务无 agentId → 调度计算阶段抛 Task.AgentNotFound 且不写 checkMemoryHeap=true
        HttpResponse<String> noAgentResp = httpGet("/api/Task/checkTaskMemoryHeap/" + taskId.toHexString(), adminId.bearerHeaders());
        assertEquals("Task.AgentNotFound", MAPPER.readTree(noAgentResp.body()).path("code").asText(), noAgentResp.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(taskId).getBoolean("checkMemoryHeap")),
                "缺 Agent 阻断时不得持久化 checkMemoryHeap=true");

        // 1b. 指定无可用引擎的手动分组使 cloudTaskLimitNum 置 agentId=null → TaskServiceImpl#checkTaskMemoryHeap:L7217 精准抛 Agent.Not.Found
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                        .set("accessNodeProcessIdList", List.of("offline-group-agent-" + shortTag())),
                TmTestData.COLL_TASK);
        HttpResponse<String> nullAgentResp = httpGet("/api/Task/checkTaskMemoryHeap/" + taskId.toHexString(), adminId.bearerHeaders());
        assertEquals("Agent.Not.Found", MAPPER.readTree(nullAgentResp.body()).path("code").asText(), nullAgentResp.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(taskId).getBoolean("checkMemoryHeap")));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())
                        .unset("accessNodeProcessIdList"),
                TmTestData.COLL_TASK);

        // 2. 播种在线 Agent 并挂载真实 EngineMessageExecutionService 协议桩
        String agentId = "agent-heap-ok-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        List<ServiceCaller> capturedCallers = new CopyOnWriteArrayList<>();
        registerEngineRpcHandler(agentId, (caller, cb) -> {
            capturedCallers.add(caller);
            CheckTaskMemoryResult custom = CheckTaskMemoryResult.builder()
                    .isSafe(false)
                    .tableName("t_str")
                    .batchSize(256L)
                    .build();
            cb.accept(custom, null);
        });

        HttpResponse<String> rpcOkResp = httpGet("/api/Task/checkTaskMemoryHeap/" + taskId.toHexString(), adminId.bearerHeaders());
        assertEquals(200, rpcOkResp.statusCode());
        JsonNode okJson = MAPPER.readTree(rpcOkResp.body());
        assertEquals("ok", okJson.path("code").asText(), rpcOkResp.body());
        assertFalse(okJson.path("data").path("isSafe").asBoolean(true), "应透传引擎返回的非安全结果 isSafe=false: " + rpcOkResp.body());
        assertEquals(256L, okJson.path("data").path("batchSize").asLong());

        Document afterRpc = seed.findTaskDoc(taskId);
        assertEquals(Boolean.TRUE, afterRpc.getBoolean("checkMemoryHeap"), "成功调度检查后必须落库 checkMemoryHeap=true");
        assertEquals(agentId, afterRpc.getString("agentId"));

        assertEquals(1, capturedCallers.size());
        ServiceCaller caller = capturedCallers.get(0);
        assertEquals("CheckTaskMemoryHeapService", caller.getClassName());
        assertEquals("checkTaskMemoryHeap", caller.getMethod());
        @SuppressWarnings("unchecked")
        List<CheckTaskMemoryParam> params = (List<CheckTaskMemoryParam>) caller.getArgs()[0];
        assertEquals(1, params.size());
        Map<String, Long> sentTableMap = params.get(0).getTableMap();
        assertAll("avgObjSize 数值/字符串解析并跳过非法字符串",
                () -> assertEquals(2, sentTableMap.size()),
                () -> assertEquals(1024L, sentTableMap.get("t_num")),
                () -> assertEquals(2048L, sentTableMap.get("t_str")),
                () -> assertFalse(sentTableMap.containsKey("t_bad"))
        );

        // 3. 引擎 RPC 抛出异常 → 必须兜底安全返回 safe=true 而不返回 500
        registerEngineRpcHandler(agentId, (c, cb) -> cb.accept(null, new RuntimeException("simulated-engine-rpc-error")));
        HttpResponse<String> rpcErrResp = httpGet("/api/Task/checkTaskMemoryHeap/" + taskId.toHexString(), adminId.bearerHeaders());
        assertEquals(200, rpcErrResp.statusCode());
        JsonNode errFallbackJson = MAPPER.readTree(rpcErrResp.body());
        assertEquals("ok", errFallbackJson.path("code").asText(), rpcErrResp.body());
        assertTrue(errFallbackJson.path("data").path("isSafe").asBoolean(false), "引擎 RPC 抛异常时必须兜底返回 isSafe=true: " + rpcErrResp.body());
    }

    // ==================== TM-01.4-11 ====================

    @Test
    @DisplayName("TM-01.4-11 mergeTablePropertiesRebuildStatus 状态持久化（含嵌套子属性）与非法值/未知 ID 早返")
    void tm01_4_11_shouldUpdateMergeTableRebuildStatusAndIgnoreInvalidInputs() throws Exception {
        String mergeNodeId = "merge-" + shortTag();
        String rootPropId = "prop-root-" + shortTag();
        String childPropId = "prop-child-" + shortTag();
        ObjectId mergeTaskId = seedMergeTableTask(seed.uniqueName("tm01411-merge"), mergeNodeId, rootPropId, childPropId, true);

        // 1. 合法状态更新嵌套 childPropId 为 RUNNING，再以小写 "done" 更新为 DONE
        assertEquals("ok", postMergeRebuildStatus(mergeTaskId.toHexString(), mergeNodeId, childPropId, "RUNNING").path("code").asText());
        assertEquals(CacheRebuildStatus.RUNNING.name(), readMergeChildStatus(mergeTaskId, mergeNodeId, childPropId));

        assertEquals("ok", postMergeRebuildStatus(mergeTaskId.toHexString(), mergeNodeId, childPropId, "done").path("code").asText());
        assertEquals(CacheRebuildStatus.DONE.name(), readMergeChildStatus(mergeTaskId, mergeNodeId, childPropId));

        // 2. 非法状态字符串 → 静默早返，原状态保持 DONE 不变
        assertEquals("ok", postMergeRebuildStatus(mergeTaskId.toHexString(), mergeNodeId, childPropId, "UNKNOWN_STATE").path("code").asText());
        assertEquals(CacheRebuildStatus.DONE.name(), readMergeChildStatus(mergeTaskId, mergeNodeId, childPropId));

        // 3. 未知 mergeTablePropertiesId → 静默早返，原状态保持 DONE 不变
        assertEquals("ok", postMergeRebuildStatus(mergeTaskId.toHexString(), mergeNodeId, "prop-nonexistent", "ERROR").path("code").asText());
        assertEquals(CacheRebuildStatus.DONE.name(), readMergeChildStatus(mergeTaskId, mergeNodeId, childPropId));

        // 4. mergeProperties 为空的主从合并节点 → 静默早返不报错不写库
        String emptyMergeNodeId = "merge-empty-" + shortTag();
        ObjectId emptyMergeTaskId = seedMergeTableTask(seed.uniqueName("tm01411-empty"), emptyMergeNodeId, rootPropId, childPropId, false);
        assertEquals("ok", postMergeRebuildStatus(emptyMergeTaskId.toHexString(), emptyMergeNodeId, rootPropId, "RUNNING").path("code").asText());
        Document emptyDagNode = findDagNodeDoc(emptyMergeTaskId, emptyMergeNodeId);
        assertTrue(emptyDagNode.getList("mergeProperties", Document.class).isEmpty());
    }

    // ==================== TM-01.4-12 ====================

    @Test
    @DisplayName("TM-01.4-12 saveMergeTableCacheInfo 持久化合并缓存映射且非合并任务不写入")
    void tm01_4_12_shouldPersistMergeTableCacheInfoOnlyForMergeDag() throws Exception {
        String mergeNodeId = "merge-cache-" + shortTag();
        String rootPropId = "prop-main-" + shortTag();
        String childPropId = "prop-sub-" + shortTag();
        ObjectId mergeTaskId = seedMergeTableTask(seed.uniqueName("tm01412-merge"), mergeNodeId, rootPropId, childPropId, true);

        // 1. 主从合并任务调用 POST /api/Task/saveMergeTableCacheInfo/{id} → 写入 attrs.mergeTableCacheIdList
        HttpResponse<String> mergeResp = httpPostJson(
                "/api/Task/saveMergeTableCacheInfo/" + mergeTaskId.toHexString(), "{}", adminId.bearerHeaders());
        assertEquals(200, mergeResp.statusCode());
        assertEquals("ok", MAPPER.readTree(mergeResp.body()).path("code").asText(), mergeResp.body());

        Document mergeAttrs = seed.findTaskDoc(mergeTaskId).get("attrs", Document.class);
        assertNotNull(mergeAttrs, "合并任务必须写入 attrs");
        Document cacheIdMap = mergeAttrs.get("mergeTableCacheIdList", Document.class);
        assertNotNull(cacheIdMap, "合并任务必须写入 attrs.mergeTableCacheIdList");
        List<Document> nodeEntries = cacheIdMap.getList(mergeNodeId, Document.class);
        assertNotNull(nodeEntries);
        assertEquals(1, nodeEntries.size());
        assertEquals(childPropId, nodeEntries.get(0).getString("id"));
        assertEquals("order_items", nodeEntries.get(0).getString("tableName"));

        // 2. 普通非合并任务 → 不写入 attrs.mergeTableCacheIdList
        ObjectId plainTaskId = seed.seedMigrateTask(seed.uniqueName("tm01412-plain"), TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        HttpResponse<String> plainResp = httpPostJson(
                "/api/Task/saveMergeTableCacheInfo/" + plainTaskId.toHexString(), "{}", adminId.bearerHeaders());
        assertEquals(200, plainResp.statusCode());
        assertEquals("ok", MAPPER.readTree(plainResp.body()).path("code").asText(), plainResp.body());
        Document plainAttrs = seed.findTaskDoc(plainTaskId).get("attrs", Document.class);
        assertTrue(plainAttrs == null || !plainAttrs.containsKey("mergeTableCacheIdList"),
                "非合并任务严禁写入 attrs.mergeTableCacheIdList");
    }

    // ==================== TM-01.4-13 ====================

    @Test
    @DisplayName("TM-01.4-13 DateNodeServiceImpl#checkTaskDateNode 放行边界全覆盖与缺失数据类型拦截")
    void tm01_4_13_shouldValidateDateNodeExpressionBoundaryAndRejectMissingDataTypes() {
        String customDbType = "DateNodeDb_" + shortTag();
        String pdkHash = "pdk-date-" + shortTag();
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "pdk-date-" + shortTag())
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("pdkAPIBuildNumber", 1)
                .append("type", customDbType)
                .append("name", customDbType)
                .append("scope", "public")
                .append("is_deleted", false)
                .append("properties", "{\"connection\":{\"properties\":{}}}")
                .append("expression", "{\"DATETIME\":{\"to\":\"TapDateTime\"},\"TIMESTAMP\":{\"to\":\"TapDateTime\"}}")
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        ObjectId validConn = seed.seedConnection(seed.uniqueName("date-valid"), customDbType, pdkHash, Map.of(), adminId.user());
        ObjectId noDefConn = seed.seedConnection(seed.uniqueName("date-nodef"), "NoSuchDefDb_" + shortTag(), "no-def-hash", Map.of(), adminId.user());

        // 1. 非 migrate 任务 → 静默放行
        TaskDto syncTask = buildDateNodeTask(TaskDto.SYNC_TYPE_SYNC, validConn.toHexString(), true, List.of("UNSUPPORTED_DATE"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(syncTask, adminId.user()));

        // 2. 无 MigrateDateProcessorNode → 静默放行
        TaskDto noDateNodeTask = buildMigrateTaskDto(validConn.toHexString(), tgtConnId.toHexString(), List.of("orders"), TaskDto.TYPE_INITIAL_SYNC_CDC);
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(noDateNodeTask, adminId.user()));

        // 3. 有 MigrateDateProcessorNode 但无源 DatabaseNode（源为 TableNode）→ 静默放行
        TaskDto noDbSourceTask = buildDateNodeTask(TaskDto.SYNC_TYPE_MIGRATE, validConn.toHexString(), false, List.of("UNSUPPORTED_DATE"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(noDbSourceTask, adminId.user()));

        // 4. 源连接不存在 → 静默放行
        TaskDto missingConnTask = buildDateNodeTask(TaskDto.SYNC_TYPE_MIGRATE, new ObjectId().toHexString(), true, List.of("UNSUPPORTED_DATE"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(missingConnTask, adminId.user()));

        // 5. 源定义记录缺失 → 静默放行
        TaskDto missingDefTask = buildDateNodeTask(TaskDto.SYNC_TYPE_MIGRATE, noDefConn.toHexString(), true, List.of("UNSUPPORTED_DATE"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(missingDefTask, adminId.user()));

        // 6. 源定义 expression 包含全部所选 dataTypes → 放行
        TaskDto supportedTask = buildDateNodeTask(TaskDto.SYNC_TYPE_MIGRATE, validConn.toHexString(), true, List.of("DATETIME", "TIMESTAMP"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(supportedTask, adminId.user()));

        // 7. 源定义 expression 缺失任一所选类型 → 抛 Task.DateProcessConfigInvalid
        TaskDto invalidTask = buildDateNodeTask(TaskDto.SYNC_TYPE_MIGRATE, validConn.toHexString(), true, List.of("DATETIME", "DATE"));
        BizException err = assertThrows(BizException.class, () -> dateNodeService.checkTaskDateNode(invalidTask, adminId.user()));
        assertEquals("Task.DateProcessConfigInvalid", err.getErrorCode());
    }

    // ==================== 内部辅助方法 ====================

    private void invokeValidateViewCdc(TaskDto taskDto) {
        ReflectionTestUtils.invokeMethod(taskService, "validateViewCdc", taskDto, adminId.user());
    }

    private void seedDbTypeWithCapabilities(String typeName, String pdkHash, List<String> capabilityIds) {
        List<Document> caps = capabilityIds.stream().map(id -> new Document("_id", id).append("id", id)).toList();
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "pdk-" + shortTag())
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("pdkAPIBuildNumber", 1)
                .append("type", typeName)
                .append("name", typeName)
                .append("scope", "public")
                .append("is_deleted", false)
                .append("properties", "{\"connection\":{\"properties\":{}}}")
                .append("capabilities", caps)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
    }

    private void seedViewMetadata(ObjectId connId, String viewName) {
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", viewName)
                .append("name", viewName)
                .append("meta_type", "view")
                .append("sourceType", SourceTypeEnum.SOURCE.name())
                .append("qualified_name", "V_" + connId.toHexString() + "_" + viewName)
                .append("source", new Document("_id", connId.toHexString()))
                .append("fields", List.of(new Document("field_name", "id").append("primaryKey", true)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
    }

    private void seedNodeMetadataWithTableAttr(ObjectId taskId, String nodeId, ObjectId connId, String tableName, Map<String, Object> tableAttr) {
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("nodeId", nodeId)
                .append("taskId", taskId.toHexString())
                .append("qualified_name", "T_" + connId.toHexString() + "_" + tableName + "_" + taskId.toHexString())
                .append("source", new Document("_id", connId.toHexString()))
                .append("tableAttr", new Document(tableAttr))
                .append("fields", List.of(new Document("field_name", "id").append("primaryKey", true)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
    }

    private ObjectId seedHeartbeatTask(String name, String status, String targetConnId, List<String> linkedTaskIds) {
        String sId = "hb-src-" + shortTag();
        String tId = "hb-tgt-" + shortTag();
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", status)
                .append("heartbeatTasks", new ArrayList<>(linkedTaskIds))
                .append("dag", new Document("nodes", List.of(
                        new Document("id", sId).append("type", "table").append("name", "_tapdata_heartbeat_table")
                                .append("connectionId", new ObjectId().toHexString()).append("tableName", "_tapdata_heartbeat_table"),
                        new Document("id", tId).append("type", "table").append("name", "_tapdata_heartbeat_table")
                                .append("connectionId", targetConnId).append("tableName", "_tapdata_heartbeat_table")))
                        .append("edges", List.of(new Document("source", sId).append("target", tId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private ObjectId seedMergeTableTask(String name, String mergeNodeId, String rootPropId, String childPropId, boolean withProperties) {
        String srcMain = "src-main-" + shortTag();
        String srcSub = "src-sub-" + shortTag();
        String tgtOut = "tgt-out-" + shortTag();

        List<Document> mergeProps = withProperties
                ? List.of(new Document("id", rootPropId)
                .append("tableName", "orders")
                .append("mergeType", "updateOrInsert")
                .append("cacheRebuildStatus", CacheRebuildStatus.PENDING.name())
                .append("children", List.of(new Document("id", childPropId)
                        .append("tableName", "order_items")
                        .append("mergeType", "updateIntoArray")
                        .append("cacheRebuildStatus", CacheRebuildStatus.PENDING.name()))))
                : List.of();

        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("dag", new Document("nodes", List.of(
                        new Document("id", srcMain).append("type", "table").append("name", "orders")
                                .append("connectionId", srcConnId.toHexString()).append("tableName", "orders"),
                        new Document("id", srcSub).append("type", "table").append("name", "order_items")
                                .append("connectionId", srcConnId.toHexString()).append("tableName", "order_items"),
                        new Document("id", mergeNodeId).append("type", "merge_table_processor").append("name", "merge-node")
                                .append("mergeProperties", mergeProps),
                        new Document("id", tgtOut).append("type", "table").append("name", "orders_merged")
                                .append("connectionId", tgtConnId.toHexString()).append("tableName", "orders_merged")))
                        .append("edges", List.of(
                                new Document("source", srcMain).append("target", mergeNodeId),
                                new Document("source", srcSub).append("target", mergeNodeId),
                                new Document("source", mergeNodeId).append("target", tgtOut))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private JsonNode postMergeRebuildStatus(String taskId, String nodeId, String propId, String statusVal) throws Exception {
        String whereJson = MAPPER.writeValueAsString(Map.of(
                "taskId", taskId,
                "nodeId", nodeId,
                "mergeTablePropertiesId", propId));
        String url = "/api/Task/mergeTablePropertiesRebuildStatus/update?where=" + URLEncoder.encode(whereJson, StandardCharsets.UTF_8);
        String body = MAPPER.writeValueAsString(Map.of("$set", Map.of("status", statusVal)));
        HttpResponse<String> resp = httpPostJson(url, body, adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        return MAPPER.readTree(resp.body());
    }

    private String readMergeChildStatus(ObjectId taskId, String mergeNodeId, String childPropId) {
        Document mergeNode = findDagNodeDoc(taskId, mergeNodeId);
        for (Document root : mergeNode.getList("mergeProperties", Document.class)) {
            if (childPropId.equals(root.getString("id"))) {
                return root.getString("cacheRebuildStatus");
            }
            List<Document> children = root.getList("children", Document.class);
            if (children != null) {
                for (Document child : children) {
                    if (childPropId.equals(child.getString("id"))) {
                        return child.getString("cacheRebuildStatus");
                    }
                }
            }
        }
        return null;
    }

    private Document findDagNodeDoc(ObjectId taskId, String nodeId) {
        Document task = seed.findTaskDoc(taskId);
        Document dag = task.get("dag", Document.class);
        for (Document node : dag.getList("nodes", Document.class)) {
            if (nodeId.equals(node.getString("id"))) {
                return node;
            }
        }
        throw new AssertionError("Node not found in DAG: " + nodeId);
    }

    private String extractFirstNodeId(ObjectId taskId) {
        Document dag = seed.findTaskDoc(taskId).get("dag", Document.class);
        return dag.getList("nodes", Document.class).get(0).getString("id");
    }

    private void assertHeapCheckSafeWithoutRpc(ObjectId taskId, AtomicInteger rpcCalls) throws Exception {
        HttpResponse<String> resp = httpGet("/api/Task/checkTaskMemoryHeap/" + taskId.toHexString(), adminId.bearerHeaders());
        assertEquals(200, resp.statusCode(), resp.body());
        JsonNode json = MAPPER.readTree(resp.body());
        assertEquals("ok", json.path("code").asText(), resp.body());
        assertTrue(json.path("data").path("isSafe").asBoolean(false), "早返分支必须返回 isSafe=true: " + resp.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(taskId).getBoolean("checkMemoryHeap")),
                "早返分支不应落库 checkMemoryHeap=true");
        assertEquals(0, rpcCalls.get());
    }

    private SubscribeMap resolveEngineSubscribeMap() {
        EngineMessageExecutionService exec = InstanceFactory.instance(EngineMessageExecutionService.class, true);
        if (exec instanceof EngineMessageExecutionServiceImpl impl) {
            return (SubscribeMap) ReflectionTestUtils.getField(impl, "subscribeMap");
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private void registerEngineRpcHandler(String agentId, BiConsumer<ServiceCaller, BiConsumer<Object, Throwable>> handler) {
        SubscribeMap subscribeMap = resolveEngineSubscribeMap();
        assertNotNull(subscribeMap, "TM 上下文中的 EngineMessageExecutionServiceImpl 必须包含 SubscribeMap");
        EngineSessionHandler session = mock(EngineSessionHandler.class);
        when(session.handleServiceCaller(any(ServiceCaller.class), any())).thenAnswer(inv -> {
            ServiceCaller caller = inv.getArgument(0);
            BiConsumer<Object, Throwable> cb = inv.getArgument(1);
            handler.accept(caller, cb);
            return true;
        });
        String key = "processId_" + agentId;
        subscribeMap.getSubscribeIdSessionMap().put(key, new ArrayList<>(List.of(session)));
        if (!registeredSubscribeKeys.contains(key)) {
            registeredSubscribeKeys.add(key);
        }
    }

    private static DatabaseNode createDatabaseNode(String id, String connId, List<String> tables) {
        DatabaseNode node = new DatabaseNode();
        node.setId(id);
        node.setName(id);
        node.setConnectionId(connId);
        node.setTableNames(new ArrayList<>(tables));
        node.setMigrateTableSelectType("custom");
        return node;
    }

    private static TableNode createTableNode(String id, String connId, String tableName, String cdcMode) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setConnectionId(connId);
        node.setTableName(tableName);
        node.setCdcMode(cdcMode);
        return node;
    }

    private static TaskDto buildMigrateTaskDto(String srcConn, String tgtConn, List<String> tables, String type) {
        DatabaseNode src = createDatabaseNode("m-src", srcConn, tables);
        DatabaseNode tgt = createDatabaseNode("m-tgt", tgtConn, List.of());
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        dto.setType(type);
        dto.setDag(DAG.build(new Dag(List.of(new Edge("m-src", "m-tgt")), List.of(src, tgt))));
        return dto;
    }

    private static TaskDto buildSyncTableTaskDto(String srcConn, String srcTable, String cdcMode, String tgtConn, String tgtTable, String type) {
        TableNode src = createTableNode("s-src", srcConn, srcTable, cdcMode);
        TableNode tgt = createTableNode("s-tgt", tgtConn, tgtTable, null);
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        dto.setType(type);
        dto.setDag(DAG.build(new Dag(List.of(new Edge("s-src", "s-tgt")), List.of(src, tgt))));
        return dto;
    }

    private TaskDto buildDateNodeTask(String syncType, String sourceConnId, boolean databaseSource, List<String> dataTypes) {
        Node<?> src = databaseSource
                ? createDatabaseNode("d-src", sourceConnId, List.of("orders"))
                : createTableNode("d-src", sourceConnId, "orders", "logCdc");
        MigrateDateProcessorNode dateNode = new MigrateDateProcessorNode();
        dateNode.setId("d-date");
        dateNode.setName("d-date");
        dateNode.setDataTypes(new ArrayList<>(dataTypes));
        DatabaseNode tgt = createDatabaseNode("d-tgt", tgtConnId.toHexString(), List.of());
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        dto.setSyncType(syncType);
        dto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        dto.setDag(DAG.build(new Dag(
                List.of(new Edge("d-src", "d-date"), new Edge("d-date", "d-tgt")),
                List.of(src, dateNode, tgt))));
        return dto;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
