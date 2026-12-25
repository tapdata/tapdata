package com.tapdata.tm.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.base.dto.MutiResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.bean.SourceTypeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import com.tapdata.tm.commons.task.dto.progress.TaskSnapshotProgress;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskResetSchedule;
import com.tapdata.tm.task.service.ILicenseService;
import com.tapdata.tm.task.service.TaskResetLogService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.taskrebalance.constant.TaskRebalanceJobStatus;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.ws.enums.MessageType;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-01.3（tapdata/tapdata-baseit#3，PR 改动触发，20 条原子用例：14 L1 真 Mongo + 6 L2 跨组件）：
 * 任务复制 ID 全重映射与运行态剥离、重置（renew）前置门控与 afterRenew 清理、软删除级联清理与 PG Clear.Slot、
 * 批量启停删重置部分失败隔离，以及 MQ 投递、TaskResetLogs 回调与 TaskResetSchedule 超时/重试/强删收敛。
 */
@Tag("tm-l2")
@DisplayName("TM-01.3 任务复制、重置（renew）、软删除级联与批量运维（L1/L2 真 Mongo）")
class TaskLifecycleCopyRenewDeleteMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_TASK_RESET_LOGS = "TaskResetLogs";
    private static final String COLL_TASK_PROGRESS = "TaskProgress";
    private static final String COLL_TASK_COLLECTION_OBJ = "TaskCollectionObj";
    private static final String COLL_TASK_THROTTLE_POLICY = "TaskThrottlePolicy";
    private static final String COLL_TASK_AUTO_INSPECT = "TaskAutoInspectResults";
    private static final String COLL_METADATA_COMPARE = "MetadataInstancesCompare";
    private static final String COLL_TASK_REBALANCE_JOB = "TaskRebalanceJob";
    private static final String COLL_GROUP_INFO = "GroupInfo";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskResetLogService taskResetLogService;

    @Autowired
    private TaskResetSchedule taskResetSchedule;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> taskIdsForCascadeCleanup = new ArrayList<>();
    private final List<String> mqReceiversForCleanup = new ArrayList<>();

    @BeforeEach
    void setUpIdentity() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm013-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm013-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm013-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
    }

    @AfterEach
    void cleanExtraCollections() {
        for (String tid : taskIdsForCascadeCleanup) {
            mongoTemplate.getCollection(COLL_TASK_RESET_LOGS).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_PROGRESS).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_THROTTLE_POLICY).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_AUTO_INSPECT).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_METADATA_COMPARE).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_REBALANCE_JOB).deleteMany(new Document("taskId", tid));
            if (ObjectId.isValid(tid)) {
                mongoTemplate.getCollection(COLL_TASK_COLLECTION_OBJ).deleteOne(new Document("_id", new ObjectId(tid)));
            }
        }
        taskIdsForCascadeCleanup.clear();
        for (String receiver : mqReceiversForCleanup) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("receiver", receiver));
        }
        mqReceiversForCleanup.clear();
    }

    // ==================== TM-01-13 ====================

    @Test
    @DisplayName("TM-01-13 任务复制：节点/边/Merge/Join/syncPoints 全 ID 重映射、运行态剥离、递归命名与云版超配额清 cron")
    void tm01_13_shouldCopyTaskWithFullIdRemappingRuntimeStrippingAndCloudCronQuotaClear() throws Exception {
        String origName = seed.uniqueName("tm0113-orig");
        String srcA = "src-a-" + shortTag();
        String srcB = "src-b-" + shortTag();
        String joinId = "join-" + shortTag();
        String mergeId = "merge-" + shortTag();
        String tgtId = "tgt-" + shortTag();
        String edge1 = "e1-" + shortTag();
        String edge2 = "e2-" + shortTag();
        String edge3 = "e3-" + shortTag();
        String edge4 = "e4-" + shortTag();

        Document nodeSrcA = new Document("id", srcA).append("type", "table").append("name", "orders")
                .append("connectionId", srcConnId.toHexString()).append("tableName", "orders").append("databaseType", "Mysql");
        Document nodeSrcB = new Document("id", srcB).append("type", "table").append("name", "customers")
                .append("connectionId", srcConnId.toHexString()).append("tableName", "customers").append("databaseType", "Mysql");
        Document nodeJoin = new Document("id", joinId).append("type", "join_processor").append("name", "join-node")
                .append("leftNodeId", srcA).append("rightNodeId", srcB).append("joinType", "left")
                .append("joinExpressions", List.of(new Document("left", "customer_id").append("right", "id").append("expression", "=")));
        Document nodeMerge = new Document("id", mergeId).append("type", "merge_table_processor").append("name", "merge-node")
                .append("mergeProperties", List.of(
                        new Document("id", srcA).append("tableName", "orders").append("mergeType", "updateOrInsert")
                                .append("children", List.of(
                                        new Document("id", srcB).append("parentId", srcA).append("tableName", "customers")
                                                .append("mergeType", "updateWrite")))));
        Document nodeTgt = new Document("id", tgtId).append("type", "table").append("name", "orders_wide")
                .append("connectionId", tgtConnId.toHexString()).append("tableName", "orders_wide").append("databaseType", "Mysql")
                .append("incrementExactlyOnceEnable", true);

        Document dag = new Document("nodes", List.of(nodeSrcA, nodeSrcB, nodeJoin, nodeMerge, nodeTgt))
                .append("edges", List.of(
                        new Document("id", edge1).append("source", srcA).append("target", joinId),
                        new Document("id", edge2).append("source", srcB).append("target", joinId),
                        new Document("id", edge3).append("source", joinId).append("target", mergeId),
                        new Document("id", edge4).append("source", mergeId).append("target", tgtId)));

        Map<String, Object> dirtyAttrs = new LinkedHashMap<>();
        dirtyAttrs.put("syncProgress", Map.of("edge", "{}"));
        dirtyAttrs.put("edgeMilestones", Map.of("edge", "done"));
        dirtyAttrs.put(HeartbeatWatchdog.CONFIG, Map.of("enabled", true));
        dirtyAttrs.put(HeartbeatWatchdog.HEALTH, Map.of("state", "OK"));
        dirtyAttrs.put(HeartbeatWatchdog.RECOVERY, Map.of("attempts", 1));
        dirtyAttrs.put("throttleRunEpoch", 7L);
        dirtyAttrs.put("throttleProtected", true);
        dirtyAttrs.put("throttlePolicy", Map.of("qps", 10));
        dirtyAttrs.put("SNAPSHOT_ORDER_LIST", List.of("orders"));
        dirtyAttrs.put("businessTag", "keep-custom-attr");

        ObjectId origTaskId = trackTask(seed.seedTask(new Document()
                .append("name", origName)
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("taskRecordId", "old-rec-1")
                .append("agentId", "old-agent-1")
                .append("startTime", new Date())
                .append("stopTime", new Date())
                .append("crontabExpressionFlag", true)
                .append("crontabExpression", "0 0/10 * * * ?")
                .append("syncPoints", List.of(new Document("nodeId", srcA).append("connectionId", srcConnId.toHexString()).append("pointType", "current")))
                .append("attrs", dirtyAttrs)
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())));

        // 1. 首次复制（DAAS 真实 HTTP PUT /api/Task/copy/{id}）
        HttpResponse<String> resp1 = httpPutJson("/api/Task/copy/" + origTaskId.toHexString(), "{}", adminId.bearerHeaders());
        assertEquals(200, resp1.statusCode(), resp1.body());
        JsonNode body1 = MAPPER.readTree(resp1.body());
        assertEquals("ok", body1.path("code").asText(), resp1.body());
        ObjectId copy1Id = trackTask(new ObjectId(body1.path("data").path("id").asText()));

        Document copy1 = seed.findTaskDoc(copy1Id);
        List<Document> copyNodes = copy1.get("dag", Document.class).getList("nodes", Document.class);
        List<Document> copyEdges = copy1.get("dag", Document.class).getList("edges", Document.class);
        Document copiedSrcA = copyNodes.stream().filter(n -> "orders".equals(n.getString("name"))).findFirst().orElseThrow();
        Document copiedSrcB = copyNodes.stream().filter(n -> "customers".equals(n.getString("name"))).findFirst().orElseThrow();
        Document copiedJoin = copyNodes.stream().filter(n -> "join_processor".equals(n.getString("type"))).findFirst().orElseThrow();
        Document copiedMerge = copyNodes.stream().filter(n -> "merge_table_processor".equals(n.getString("type"))).findFirst().orElseThrow();
        Document copiedTgt = copyNodes.stream().filter(n -> "orders_wide".equals(n.getString("name"))).findFirst().orElseThrow();
        Document copiedRootMerge = copiedMerge.getList("mergeProperties", Document.class).get(0);
        Document copiedChildMerge = copiedRootMerge.getList("children", Document.class).get(0);
        Set<String> oldNodeIds = Set.of(srcA, srcB, joinId, mergeId, tgtId);
        Set<String> oldEdgeIds = Set.of(edge1, edge2, edge3, edge4);
        Document copiedAttrs = copy1.get("attrs", Document.class);

        assertAll("全内部 ID 重映射、运行态剥离与业务配置保留",
                () -> assertEquals(origName + " - Copy", copy1.getString("name")),
                () -> assertNull(copy1.get("taskRecordId")),
                () -> assertNull(copy1.get("agentId")),
                () -> assertNull(copy1.get("startTime")),
                () -> assertNull(copy1.get("stopTime")),
                () -> assertTrue(copyNodes.stream().noneMatch(n -> oldNodeIds.contains(n.getString("id"))), "不得残留任何旧节点 ID"),
                () -> assertTrue(copyEdges.stream().noneMatch(e -> oldEdgeIds.contains(e.getString("id"))), "不得残留任何旧边 ID"),
                () -> assertEquals(copiedSrcA.getString("id"), copiedJoin.getString("leftNodeId"), "Join.leftNodeId 必须重映射"),
                () -> assertEquals(copiedSrcB.getString("id"), copiedJoin.getString("rightNodeId"), "Join.rightNodeId 必须重映射"),
                () -> assertEquals(copiedSrcA.getString("id"), copiedRootMerge.getString("id"), "MergeTableNode.mergeProperties 根 id 必须重映射"),
                () -> assertEquals(copiedSrcB.getString("id"), copiedChildMerge.getString("id"), "MergeTableNode.mergeProperties 子 id 必须重映射"),
                () -> assertEquals(copiedSrcA.getString("id"), copiedChildMerge.getString("parentId"), "MergeTableNode.mergeProperties parentId 必须重映射"),
                () -> assertEquals(copiedSrcA.getString("id"), copy1.getList("syncPoints", Document.class).get(0).getString("nodeId")),
                () -> assertEquals(Boolean.TRUE, copiedTgt.getBoolean("incrementExactlyOnceEnable"), "必须保留 incrementExactlyOnceEnable"),
                () -> assertEquals("keep-custom-attr", copiedAttrs.getString("businessTag")),
                () -> assertFalse(copiedAttrs.containsKey("syncProgress")),
                () -> assertFalse(copiedAttrs.containsKey("edgeMilestones")),
                () -> assertFalse(copiedAttrs.containsKey(HeartbeatWatchdog.CONFIG)),
                () -> assertFalse(copiedAttrs.containsKey("throttleRunEpoch"))
        );

        // 2. 二次复制递归追加 "- Copy" 且在云版 DFS 超配额（在线 Worker limitScheduleTask:1 且已有 1 个 running 任务）时清空 cron
        seed.forceBuildProfile("DFS");
        String quotaAgentId = trackMqReceiver("agent-quota-" + shortTag());
        ObjectId quotaWorkerId = seed.seedOnlineWorker(quotaAgentId, adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(quotaWorkerId)),
                new Update().set("agentTags", List.of("limitScheduleTask:1")), TmTestData.COLL_WORKERS);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(origTaskId)),
                new Update().set("agentId", quotaAgentId), TmTestData.COLL_TASK);

        HttpResponse<String> resp2 = httpPutJson("/api/Task/copy/" + origTaskId.toHexString(), "{}", adminId.bearerHeaders());
        assertEquals(200, resp2.statusCode(), resp2.body());
        JsonNode body2 = MAPPER.readTree(resp2.body());
        assertEquals("ok", body2.path("code").asText(), resp2.body());
        ObjectId copy2Id = trackTask(new ObjectId(body2.path("data").path("id").asText()));

        Document copy2 = seed.findTaskDoc(copy2Id);
        assertEquals(origName + " - Copy - Copy", copy2.getString("name"));
        assertEquals(Boolean.FALSE, copy2.getBoolean("crontabExpressionFlag"), "云版超配额复制必须关闭 crontabExpressionFlag");
        assertNull(copy2.get("crontabExpression"), "云版超配额复制必须清空 crontabExpression");
    }

    // ==================== TM-01-14 ====================

    @Test
    @DisplayName("TM-01-14 任务重置 renew 前置门控（无 Agent / 重平衡中 / 非 renewing 守卫）与 afterRenew 全量清理")
    void tm01_14_shouldGuardRenewPreconditionsAndCleanStateProgressOnAfterRenew() throws Exception {
        ObjectId taskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm0114-renew"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("orders"), adminId.user()));

        // 1. 无可用 Agent → Task.ResetAgentNotFound
        mockMvc.perform(asUser(put("/api/Task/renew/" + taskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(result -> assertEquals("Task.ResetAgentNotFound",
                        MAPPER.readTree(result.getResponse().getContentAsString()).path("code").asText()));

        // 2. 播种在线 Agent，但存在未超时活跃 TaskRebalanceJob（STOPPING）→ 拦截 task.rebalance.taskRebalancing
        String agentId = trackMqReceiver("agent-14-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());
        ObjectId rebalanceJobId = (ObjectId) seed.seedRawBson(COLL_TASK_REBALANCE_JOB, new Document()
                .append("rebalanceId", "reb-" + shortTag())
                .append("taskId", taskId.toHexString())
                .append("status", TaskRebalanceJobStatus.STOPPING)
                .append("beginAt", new Date())
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        mockMvc.perform(asUser(put("/api/Task/renew/" + taskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(result -> assertEquals("task.rebalance.taskRebalancing",
                        MAPPER.readTree(result.getResponse().getContentAsString()).path("code").asText()));

        // 清除重平衡任务，预置运行位点与进度
        mongoTemplate.getCollection(COLL_TASK_REBALANCE_JOB).deleteOne(new Document("_id", rebalanceJobId));
        Document taskDoc = seed.findTaskDoc(taskId);
        List<Document> nodes = taskDoc.get("dag", Document.class).getList("nodes", Document.class);
        String srcNodeId = nodes.get(0).getString("id");
        String tgtNodeId = nodes.get(1).getString("id");

        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update()
                        .set("attrs.syncProgress", Map.of("e1", "{}"))
                        .set("attrs.milestone", Map.of("m", 1))
                        .set("nodeCurrentEventTimestamp", Map.of(srcNodeId, 123456L))
                        .set("currentEventTimestamp", 123456L)
                        .set("snapshotDoneAt", 123456L),
                TmTestData.COLL_TASK);
        seedTaskProgressDoc(taskId.toHexString(), srcNodeId, tgtNodeId, TaskSnapshotProgress.ProgressType.EDGE_PROGRESS);
        seedTaskProgressDoc(taskId.toHexString(), srcNodeId, tgtNodeId, TaskSnapshotProgress.ProgressType.TASK_PROGRESS);
        seed.seedRawBson(COLL_TASK_AUTO_INSPECT, new Document("taskId", taskId.toHexString()).append("originalTableName", "orders"));

        // 3. 非 renewing 态调 renewNotSendMq → matchedCount=0 不误清
        TaskDto stoppedDto = taskService.findById(taskId, adminId.user());
        UpdateResult nonRenewingRes = taskService.renewNotSendMq(stoppedDto, adminId.user());
        assertEquals(0L, nonRenewingRes.getMatchedCount());
        assertEquals(2L, mongoTemplate.getCollection(COLL_TASK_PROGRESS).countDocuments(new Document("taskId", taskId.toHexString())));

        // 4. 合法 renew 转 renewing，再经 afterRenew 清理并推进至 wait_start
        mockMvc.perform(asUser(put("/api/Task/renew/" + taskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(result -> assertEquals("ok", MAPPER.readTree(result.getResponse().getContentAsString()).path("code").asText()));
        assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(taskId).getString("status"));

        TaskDto renewingDto = taskService.findById(taskId, adminId.user());
        taskService.afterRenew(renewingDto, adminId.user());

        Document afterRenew = seed.findTaskDoc(taskId);
        Document attrsAfter = afterRenew.get("attrs", Document.class);
        assertAll("afterRenew 清理位点/进度/时间戳并转 wait_start",
                () -> assertEquals(TaskDto.STATUS_WAIT_START, afterRenew.getString("status")),
                () -> assertNull(afterRenew.get("nodeCurrentEventTimestamp")),
                () -> assertNull(afterRenew.get("currentEventTimestamp")),
                () -> assertNull(afterRenew.get("snapshotDoneAt")),
                () -> assertFalse(attrsAfter != null && attrsAfter.containsKey("syncProgress")),
                () -> assertFalse(attrsAfter != null && attrsAfter.containsKey("milestone")),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_PROGRESS).countDocuments(new Document("taskId", taskId.toHexString()))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_AUTO_INSPECT).countDocuments(new Document("taskId", taskId.toHexString())))
        );
    }

    // ==================== TM-01-15 ====================

    @Test
    @DisplayName("TM-01-15 任务软删除级联清理虚拟模型/限速/比对/收集对象/运行记录及无 Agent 删 PG 源抛 Clear.Slot")
    void tm01_15_shouldSoftDeleteCascadeCleanArtifactsAndReportClearSlotForPgWithoutAgent() throws Exception {
        // 1. 普通任务无 Agent 软删 → 立即触发 afterRemove 级联清理全部关联集合
        ObjectId normalTaskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm0115-del"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("orders"), adminId.user()));
        String tgtNodeId = seed.findTaskDoc(normalTaskId).get("dag", Document.class).getList("nodes", Document.class).get(1).getString("id");

        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", "orders").append("name", "orders").append("meta_type", "table")
                .append("taskId", normalTaskId.toHexString()).append("nodeId", tgtNodeId)
                .append("sourceType", SourceTypeEnum.VIRTUAL.name()).append("is_deleted", false)
                .append("user_id", adminId.user().getUserId()).append("customId", adminId.user().getCustomerId()));
        seedThrottlePolicy(normalTaskId.toHexString(), TaskDto.SYNC_TYPE_MIGRATE);
        seed.seedRawBson(COLL_METADATA_COMPARE, new Document("nodeId", tgtNodeId).append("taskId", normalTaskId.toHexString()));
        seed.seedRawBson(COLL_TASK_COLLECTION_OBJ, new Document("_id", normalTaskId).append("name", "col-obj"));
        seed.seedRawBson(TmTestData.COLL_TASK_RECORD, new Document("taskId", normalTaskId.toHexString()));
        seed.seedRawBson(COLL_TASK_AUTO_INSPECT, new Document("taskId", normalTaskId.toHexString()));

        mockMvc.perform(asUser(delete("/api/Task/" + normalTaskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(result -> assertEquals("ok", MAPPER.readTree(result.getResponse().getContentAsString()).path("code").asText()));

        assertAll("软删级联清理全部关联对象",
                () -> assertEquals(Boolean.TRUE, seed.findTaskDoc(normalTaskId).getBoolean("is_deleted")),
                () -> assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                        .countDocuments(new Document("taskId", normalTaskId.toHexString()).append("is_deleted", new Document("$ne", true)))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_THROTTLE_POLICY)
                        .countDocuments(new Document("taskId", normalTaskId.toHexString()))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_METADATA_COMPARE)
                        .countDocuments(new Document("nodeId", tgtNodeId))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_COLLECTION_OBJ)
                        .countDocuments(new Document("_id", normalTaskId))),
                () -> assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                        .countDocuments(new Document("taskId", normalTaskId.toHexString()))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_AUTO_INSPECT)
                        .countDocuments(new Document("taskId", normalTaskId.toHexString())))
        );

        // 2. 无可用 Agent 删除 PostgreSQL 源任务（源节点含 attrs.connectionName 且 task.attrs 非空）→ 抛出 Clear.Slot 携带连接名
        ObjectId pgTaskId = trackTask(seedPostgresSourceTask(seed.uniqueName("tm0115-pg"), "pg-prod-slot-conn"));
        BizException slotEx = assertThrows(BizException.class, () -> taskService.remove(pgTaskId, adminId.user()));
        assertEquals("Clear.Slot", slotEx.getErrorCode());
        assertNotNull(slotEx.getArgs());
        assertEquals("pg-prod-slot-conn", slotEx.getArgs()[0]);
        assertEquals(Boolean.TRUE, seed.findTaskDoc(pgTaskId).getBoolean("is_deleted"),
                "源码 L1625-1629 在无 Agent 删 PG 源任务时先 afterRemove 软删，再抛 Clear.Slot 提醒手动清理复制槽");
    }

    // ==================== TM-01-27 ====================

    @Test
    @DisplayName("TM-01-27 [L2] 重置任务引擎回调（TASK_SUCCEED / TASK_FAILED）与 TaskResetSchedule 重试及超时收敛")
    void tm01_27_shouldConvergeRenewLifecycleAcrossSucceedFailedRetryAndOvertime() throws Exception {
        String agentId = trackMqReceiver("agent-27-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        // 1. 引擎报 TASK_SUCCEED → afterRenew 转 wait_start
        ObjectId succeedTaskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm0127-ok"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        taskService.renew(succeedTaskId, adminId.user());
        assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(succeedTaskId).getString("status"));

        postTaskResetLog(succeedTaskId.toHexString(), TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED);
        assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(succeedTaskId).getString("status"));

        // 2. 引擎报 TASK_FAILED → 转 renew_failed → TaskResetSchedule#resetRetry 按上限递增 resetTimes 重试
        ObjectId failTaskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm0127-fail"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        taskService.renew(failTaskId, adminId.user());
        postTaskResetLog(failTaskId.toHexString(), TaskResetEventDto.ResetStatusEnum.TASK_FAILED);
        assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(failTaskId).getString("status"));

        taskResetSchedule.resetRetry();
        Document retriedDoc = seed.findTaskDoc(failTaskId);
        assertEquals(1, retriedDoc.getInteger("resetTimes"));
        assertEquals(TaskDto.STATUS_RENEWING, retriedDoc.getString("status"));

        // 3. 无响应超时 → TaskResetSchedule#checkNoResponseOp 发 OVERTIME 收敛至 renew_failed
        seed.backdateField(TmTestData.COLL_TASK, failTaskId, "last_updated", Duration.ofSeconds(120));
        taskResetSchedule.checkNoResponseOp();
        assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(failTaskId).getString("status"));
    }

    // ==================== TM-01.3-01 ====================

    @Test
    @DisplayName("TM-01.3-01 复制含 UnknownNode 任务抛 Task.CopyUnknownNodeType 且零副作用")
    void tm01_3_01_shouldRejectCopyWhenDagContainsUnknownNodeWithoutSideEffects() throws Exception {
        String taskName = seed.uniqueName("tm01301-unk");
        ObjectId taskId = trackTask(seed.seedMigrateTask(taskName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user()));

        Document doc = seed.findTaskDoc(taskId);
        List<Document> nodes = new ArrayList<>(doc.get("dag", Document.class).getList("nodes", Document.class));
        nodes.add(new Document("id", "unk-1").append("name", "future-op").append("type", "future_node_v999").append("catalog", "processor"));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("dag.nodes", nodes), TmTestData.COLL_TASK);

        long before = mongoTemplate.count(Query.query(Criteria.where("name").regex("^" + taskName)), TmTestData.COLL_TASK);
        HttpResponse<String> resp = httpPutJson("/api/Task/copy/" + taskId.toHexString(), "{}", adminId.bearerHeaders());
        JsonNode json = MAPPER.readTree(resp.body());
        assertEquals("Task.CopyUnknownNodeType", json.path("code").asText(), resp.body());
        assertTrue(resp.body().contains("future_node_v999"), "报错详情应包含未知节点类型: " + resp.body());

        long after = mongoTemplate.count(Query.query(Criteria.where("name").regex("^" + taskName)), TmTestData.COLL_TASK);
        assertEquals(before, after, "被拒绝的复制不得产生任何 - Copy 副本");
    }

    // ==================== TM-01.3-02 ====================

    @Test
    @DisplayName("TM-01.3-02 复制共享缓存任务重置 cacheName、cacheKeyRevision、type 与全部时间戳")
    void tm01_3_02_shouldResetCacheKeyRevisionAndTimestampsWhenCopyingShareCacheTask() throws Exception {
        ObjectId storageId = seed.seedExternalStorage(seed.uniqueName("c302-store"), "mongodb", "mongodb://127.0.0.1:27017/sc", false, adminId.user());
        String origName = seed.uniqueName("tm01302-cache");
        Document src = new Document("id", "src-c").append("type", "table").append("name", "items")
                .append("connectionId", srcConnId.toHexString()).append("tableName", "items").append("databaseType", "Mysql");
        Document cache = new Document("id", "cache-c").append("type", "mem_cache").append("catalog", "memCache")
                .append("name", origName).append("cacheName", origName).append("cacheKeys", "id")
                .append("fields", List.of("id", "name")).append("externalStorageId", storageId.toHexString())
                .append("cacheKeyRevision", new ObjectId().toHexString());
        ObjectId origId = trackTask(seed.seedTask(new Document()
                .append("name", origName)
                .append("syncType", TaskDto.SYNC_TYPE_MEM_CACHE)
                .append("type", TaskDto.TYPE_CDC)
                .append("status", TaskDto.STATUS_STOP)
                .append("shareCache", true)
                .append("snapshotDoneAt", 11111L)
                .append("currentEventTimestamp", 22222L)
                .append("nodeCurrentEventTimestamp", Map.of("src-c", 22222L))
                .append("attrs", Map.of("syncProgress", Map.of("e", "{}")))
                .append("dag", new Document("nodes", List.of(src, cache))
                        .append("edges", List.of(new Document("source", "src-c").append("target", "cache-c"))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())));

        HttpResponse<String> resp = httpPutJson("/api/Task/copy/" + origId.toHexString(), "{}", adminId.bearerHeaders());
        JsonNode json = MAPPER.readTree(resp.body());
        assertEquals("ok", json.path("code").asText(), resp.body());
        ObjectId copyId = trackTask(new ObjectId(json.path("data").path("id").asText()));

        Document copyDoc = seed.findTaskDoc(copyId);
        Document copiedCacheNode = copyDoc.get("dag", Document.class).getList("nodes", Document.class).stream()
                .filter(n -> "mem_cache".equals(n.getString("type"))).findFirst().orElseThrow();
        String expectedCopyName = origName + " - Copy";

        assertAll("复制共享缓存任务重置 cacheName/revision/type 与时间戳",
                () -> assertEquals(expectedCopyName, copyDoc.getString("name")),
                () -> assertEquals(expectedCopyName, copiedCacheNode.getString("cacheName")),
                () -> assertEquals(expectedCopyName, copiedCacheNode.getString("name")),
                () -> assertNull(copiedCacheNode.get("cacheKeyRevision")),
                () -> assertEquals(TaskDto.TYPE_INITIAL_SYNC_CDC, copyDoc.getString("type")),
                () -> assertNull(copyDoc.get("snapshotDoneAt")),
                () -> assertNull(copyDoc.get("currentEventTimestamp")),
                () -> assertNull(copyDoc.get("nodeCurrentEventTimestamp"))
        );
    }

    // ==================== TM-01.3-03 ====================

    @Test
    @DisplayName("TM-01.3-03 复制任务剥离看门狗与限流运行时属性并复制限流策略")
    void tm01_3_03_shouldStripWatchdogThrottleAttrsAndCopyThrottlePolicy() throws Exception {
        String origName = seed.uniqueName("tm01303-th");
        ObjectId origId = trackTask(seed.seedMigrateTask(origName, TaskDto.STATUS_STOP, srcConnId, tgtConnId, List.of("orders"), adminId.user()));

        Map<String, Object> runtimeAttrs = new LinkedHashMap<>();
        runtimeAttrs.put("SNAPSHOT_ORDER_LIST", List.of("orders"));
        runtimeAttrs.put("edgeMilestones", Map.of("e1", "m"));
        runtimeAttrs.put("syncProgress", Map.of("e1", "{}"));
        runtimeAttrs.put(HeartbeatWatchdog.CONFIG, Map.of("enabled", true));
        runtimeAttrs.put(HeartbeatWatchdog.HEALTH, Map.of("ok", true));
        runtimeAttrs.put(HeartbeatWatchdog.RECOVERY, Map.of("count", 2));
        runtimeAttrs.put("throttleRunEpoch", 5L);
        runtimeAttrs.put("throttleProtected", true);
        runtimeAttrs.put("throttlePolicy", Map.of("rps", 50));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(origId)),
                new Update().set("attrs", runtimeAttrs), TmTestData.COLL_TASK);
        seedThrottlePolicy(origId.toHexString(), TaskDto.SYNC_TYPE_MIGRATE);

        HttpResponse<String> resp = httpPutJson("/api/Task/copy/" + origId.toHexString(), "{}", adminId.bearerHeaders());
        JsonNode json = MAPPER.readTree(resp.body());
        assertEquals("ok", json.path("code").asText(), resp.body());
        ObjectId copyId = trackTask(new ObjectId(json.path("data").path("id").asText()));

        Document copyDoc = seed.findTaskDoc(copyId);
        Document copiedAttrs = copyDoc.get("attrs", Document.class);
        Document copiedPolicy = mongoTemplate.getCollection(COLL_TASK_THROTTLE_POLICY)
                .find(new Document("taskId", copyId.toHexString())).first();

        assertAll("运行时属性全剥离且限流策略成功复制到新任务",
                () -> {
                    for (String k : List.of("SNAPSHOT_ORDER_LIST", "edgeMilestones", "syncProgress",
                            HeartbeatWatchdog.CONFIG, HeartbeatWatchdog.HEALTH, HeartbeatWatchdog.RECOVERY,
                            "throttleRunEpoch", "throttleProtected", "throttlePolicy")) {
                        assertFalse(copiedAttrs != null && copiedAttrs.containsKey(k), "不得残留 attrs." + k);
                    }
                },
                () -> assertNotNull(copiedPolicy, "应为新复制任务生成 TaskThrottlePolicy 副本"),
                () -> assertEquals(1L, copiedPolicy.getLong("desiredVersion"))
        );
    }

    // ==================== TM-01.3-04 ====================

    @Test
    @DisplayName("TM-01.3-04 非法状态/重复 renew 抛 Transition.Not.Supported，并发状态竞争 CAS 失败抛 Task.ResetStatusInvalid")
    void tm01_3_04_shouldRejectRenewFromRunningOrAlreadyRenewingStatus() {
        String agentId = trackMqReceiver("agent-304-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        ObjectId runningId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01304-run"), TaskDto.STATUS_RUNNING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(runningId)),
                new Update().set("taskRecordId", "rec-running-keep"), TmTestData.COLL_TASK);

        ObjectId renewingId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01304-ren"), TaskDto.STATUS_RENEWING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(renewingId)),
                new Update().set("taskRecordId", "rec-renewing-keep"), TmTestData.COLL_TASK);

        // 1. 状态机不支持从 running / renewing 迁移 RENEW → StateMachineExecutor#handleEvent 直接抛 Transition.Not.Supported
        BizException exRunning = assertThrows(BizException.class, () -> taskService.renew(runningId, adminId.user()));
        BizException exRenewing = assertThrows(BizException.class, () -> taskService.renew(renewingId, adminId.user()));

        // 2. 并发 CAS 竞争（源状态为 stop，但状态机执行前被并发改写导致 modifiedCount=0 返回 StateMachineResult.fail）→ Task.ResetStatusInvalid
        ObjectId casRaceId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01304-cas"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(casRaceId)),
                new Update().set("taskRecordId", "rec-cas-keep"), TmTestData.COLL_TASK);
        Object origSm = ReflectionTestUtils.getField(taskService, "stateMachineService");
        com.tapdata.tm.statemachine.service.StateMachineService realSm = (com.tapdata.tm.statemachine.service.StateMachineService) origSm;
        com.tapdata.tm.statemachine.service.StateMachineService casSimSm = new com.tapdata.tm.statemachine.service.StateMachineService() {
            @Override
            public com.tapdata.tm.statemachine.model.StateMachineResult executeAboutTask(
                    TaskDto task, com.tapdata.tm.statemachine.enums.DataFlowEvent event, UserDetail user) {
                // 模拟并发修改 DB 状态为 running，使真实状态机 commonAction 的 CAS updateFirst 匹配 0 行
                mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(casRaceId)),
                        new Update().set("status", TaskDto.STATUS_RUNNING), TmTestData.COLL_TASK);
                return realSm.executeAboutTask(task, event, user);
            }
        };
        ReflectionTestUtils.setField(taskService, "stateMachineService", casSimSm);
        BizException exCasRace;
        try {
            exCasRace = assertThrows(BizException.class, () -> taskService.renew(casRaceId, adminId.user()));
        } finally {
            ReflectionTestUtils.setField(taskService, "stateMachineService", origSm);
        }

        assertAll("非法状态与并发竞争 renew 拒绝且零副作用",
                () -> assertEquals("Transition.Not.Supported", exRunning.getErrorCode()),
                () -> assertEquals("Transition.Not.Supported", exRenewing.getErrorCode()),
                () -> assertEquals("Task.ResetStatusInvalid", exCasRace.getErrorCode()),
                () -> assertEquals(0, seed.findMessageQueueDocs(agentId).size(), "拒绝时严禁发送 MQ"),
                () -> assertEquals("rec-running-keep", seed.findTaskDoc(runningId).getString("taskRecordId")),
                () -> assertEquals("rec-renewing-keep", seed.findTaskDoc(renewingId).getString("taskRecordId")),
                () -> assertEquals("rec-cas-keep", seed.findTaskDoc(casRaceId).getString("taskRecordId"))
        );
    }

    // ==================== TM-01.3-05 ====================

    @Test
    @DisplayName("TM-01.3-05 renew 按源状态区分是否创建 TaskRecord 快照（stop/error/done 创建 vs wait_start/renew_failed 跳过）")
    void tm01_3_05_shouldCreateTaskRecordOnlyForPostRunStatesOnRenew() {
        String agentId = trackMqReceiver("agent-305-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        // 1. stop / error / complete(done) → 生成新 taskRecordId 并经 Disruptor 异步写入 TaskRecord
        for (String status : List.of(TaskDto.STATUS_STOP, TaskDto.STATUS_ERROR, TaskDto.STATUS_COMPLETE)) {
            ObjectId tid = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01305-cr-" + status), status,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            String oldRecId = new ObjectId().toHexString();
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(tid)),
                    new Update().set("taskRecordId", oldRecId), TmTestData.COLL_TASK);

            taskService.renew(tid, adminId.user());
            String newRecId = seed.findTaskDoc(tid).getString("taskRecordId");
            assertNotNull(newRecId);
            assertNotEquals(oldRecId, newRecId, status + " 态 renew 必须生成新 taskRecordId");
            awaitUntil(Duration.ofSeconds(10),
                    () -> mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                            .countDocuments(new Document("_id", new ObjectId(newRecId)).append("taskId", tid.toHexString())) == 1L,
                    status + " 态 renew 应通过 CREATE_RECORD 写入 TaskRecord");
        }

        // 2. wait_start / renew_failed → 跳过创建新运行记录（taskRecordId 不变且无新 TaskRecord）
        for (String status : List.of(TaskDto.STATUS_WAIT_START, TaskDto.STATUS_RENEW_FAILED)) {
            ObjectId tid = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01305-skip-" + status), status,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            String keptRecId = new ObjectId().toHexString();
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(tid)),
                    new Update().set("taskRecordId", keptRecId), TmTestData.COLL_TASK);

            taskService.renew(tid, adminId.user());
            assertEquals(keptRecId, seed.findTaskDoc(tid).getString("taskRecordId"),
                    status + " 态 renew 必须跳过创建新 taskRecordId");
            assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .countDocuments(new Document("taskId", tid.toHexString())));
        }
    }

    // ==================== TM-01.3-06 ====================

    @Test
    @DisplayName("TM-01.3-06 renewNotSendMq 状态守卫与 SnapshotEdgeProgress/attrs 全清理且不误伤他任务")
    void tm01_3_06_shouldGuardRenewNotSendMqByStatusAndCleanAllProgressAndAttrs() {
        ObjectId taskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01306-target"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId otherTaskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01306-other"), TaskDto.STATUS_RUNNING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));

        List<Document> nodes = seed.findTaskDoc(taskId).get("dag", Document.class).getList("nodes", Document.class);
        String srcNode = nodes.get(0).getString("id");
        String tgtNode = nodes.get(1).getString("id");

        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("syncProgress", Map.of("e", "{}"));
        attrs.put(HeartbeatWatchdog.HEALTH, Map.of("ok", true));
        attrs.put(HeartbeatWatchdog.RECOVERY, Map.of("n", 1));
        attrs.put("edgeMilestones", Map.of("e", "done"));
        attrs.put("milestone", Map.of("m", 1));
        attrs.put("nodeMilestones", Map.of("n", 1));
        attrs.put(TaskDto.ATTRS_USED_SHARE_CACHE, Map.of("c", "x"));
        attrs.put(TaskDto.ATTRS_SKIP_ERROR_EVENT, Map.of("s", true));
        attrs.put("SNAPSHOT_ORDER_LIST", List.of("t1"));
        attrs.put("keepMe", "yes");
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("attrs", attrs), TmTestData.COLL_TASK);

        seedTaskProgressDoc(taskId.toHexString(), srcNode, tgtNode, TaskSnapshotProgress.ProgressType.EDGE_PROGRESS);
        seedTaskProgressDoc(taskId.toHexString(), srcNode, tgtNode, TaskSnapshotProgress.ProgressType.TASK_PROGRESS);
        seedTaskProgressDoc(otherTaskId.toHexString(), "other-src", "other-tgt", TaskSnapshotProgress.ProgressType.TASK_PROGRESS);

        // 1. 非 renewing 态（stop）调 renewNotSendMq → matchedCount=0 且不删 TaskProgress
        UpdateResult r1 = taskService.renewNotSendMq(taskService.findById(taskId, adminId.user()), adminId.user());
        assertEquals(0L, r1.getMatchedCount());
        assertEquals(2L, mongoTemplate.getCollection(COLL_TASK_PROGRESS).countDocuments(new Document("taskId", taskId.toHexString())));

        // 2. 切 renewing 态调 renewNotSendMq → 清理全部 9 类 attrs 键并删净本任务 EDGE_PROGRESS 与 TASK_PROGRESS
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update().set("status", TaskDto.STATUS_RENEWING), TmTestData.COLL_TASK);
        UpdateResult r2 = taskService.renewNotSendMq(taskService.findById(taskId, adminId.user()), adminId.user());
        assertEquals(1L, r2.getMatchedCount());

        Document afterAttrs = seed.findTaskDoc(taskId).get("attrs", Document.class);
        assertAll("renewNotSendMq 全量清理 attrs 与 TaskProgress 且隔离他任务",
                () -> {
                    for (String removedKey : List.of("syncProgress", HeartbeatWatchdog.HEALTH, HeartbeatWatchdog.RECOVERY,
                            "edgeMilestones", "milestone", "nodeMilestones",
                            TaskDto.ATTRS_USED_SHARE_CACHE, TaskDto.ATTRS_SKIP_ERROR_EVENT, "SNAPSHOT_ORDER_LIST")) {
                        assertFalse(afterAttrs.containsKey(removedKey), "attrs." + removedKey + " 必须被移除");
                    }
                },
                () -> assertEquals("yes", afterAttrs.getString("keepMe")),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_PROGRESS)
                        .countDocuments(new Document("taskId", taskId.toHexString()))),
                () -> assertEquals(1L, mongoTemplate.getCollection(COLL_TASK_PROGRESS)
                        .countDocuments(new Document("taskId", otherTaskId.toHexString())), "绝不可误删他任务的 TaskProgress")
        );
    }

    // ==================== TM-01.3-07 ====================

    @Test
    @DisplayName("TM-01.3-07 remove 转 deleting 追加 6 位随机后缀释放原名、清重置日志与比对缓存")
    void tm01_3_07_shouldRenameWithRandomSuffixReleaseOriginalNameAndCleanCompareCacheOnRemove() throws Exception {
        String agentId = trackMqReceiver("agent-307-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        String origName = seed.uniqueName("tm01307-orig");
        ObjectId taskId = trackTask(seed.seedMigrateTask(origName, TaskDto.STATUS_STOP, srcConnId, tgtConnId, List.of("orders"), adminId.user()));
        String tgtNodeId = seed.findTaskDoc(taskId).get("dag", Document.class).getList("nodes", Document.class).get(1).getString("id");

        seed.seedRawBson(COLL_TASK_RESET_LOGS, new Document("taskId", taskId.toHexString()).append("status", "START").append("time", new Date()));
        seed.seedRawBson(COLL_METADATA_COMPARE, new Document("nodeId", tgtNodeId).append("taskId", taskId.toHexString()));

        taskService.remove(taskId, adminId.user());

        Document deletedDoc = seed.findTaskDoc(taskId);
        String renamed = deletedDoc.getString("name");
        assertAll("remove 转 deleting 重命名释放原名并清理日志与比对缓存",
                () -> assertEquals(TaskDto.STATUS_DELETING, deletedDoc.getString("status")),
                () -> assertEquals(origName, deletedDoc.getString("deleteName")),
                () -> assertTrue(renamed.matches("^" + java.util.regex.Pattern.quote(origName) + "_[A-Za-z0-9]{6}$"),
                        "名称必须追加 _<6位随机串>: " + renamed),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_RESET_LOGS)
                        .countDocuments(new Document("taskId", taskId.toHexString()))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_METADATA_COMPARE)
                        .countDocuments(new Document("nodeId", tgtNodeId)))
        );

        // 原名已释放，允许立即同原名新建任务
        String createResp = mockMvc.perform(asUser(post("/api/Task")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(Map.of("name", origName, "syncType", TaskDto.SYNC_TYPE_SYNC))), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode created = MAPPER.readTree(createResp);
        assertEquals("ok", created.path("code").asText(), "原名释放后应允许同原名新建: " + createResp);
        trackTask(new ObjectId(created.path("data").path("id").asText()));
    }

    // ==================== TM-01.3-08 ====================

    @Test
    @DisplayName("TM-01.3-08 deleteShareCache 吞掉 pause 异常强制置 is_deleted=true")
    void tm01_3_08_shouldForceSoftDeleteShareCacheEvenWhenPauseThrows() {
        ObjectId cacheTaskId = trackTask(seed.seedSyncTask(seed.uniqueName("tm01308-sc"), TaskDto.STATUS_RUNNING,
                srcConnId, "orders", tgtConnId, "orders_cache", adminId.user()));
        // 播种活跃 TaskRebalanceJob 让 pause() 真实抛 BizException("task.rebalance.taskRebalancing")
        seed.seedRawBson(COLL_TASK_REBALANCE_JOB, new Document()
                .append("rebalanceId", "reb-308-" + shortTag())
                .append("taskId", cacheTaskId.toHexString())
                .append("status", TaskRebalanceJobStatus.STOPPING)
                .append("beginAt", new Date())
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        // 哨兵：确认直接调 pause() 确实会抛异常
        assertThrows(BizException.class, () -> taskService.pause(cacheTaskId, adminId.user(), true));

        // 调 deleteShareCache：必须捕获异常并强制置 is_deleted=true
        taskService.deleteShareCache(cacheTaskId, adminId.user());
        assertEquals(Boolean.TRUE, seed.findTaskDoc(cacheTaskId).getBoolean("is_deleted"));
    }

    // ==================== TM-01.3-09 ====================

    @Test
    @DisplayName("TM-01.3-09 batchStart 遇普通业务异常隔离续跑、遇 License 异常立即中断整批")
    void tm01_3_09_shouldIsolateNormalErrorsAndAbortOnLicenseErrorsInBatchStart() {
        String agentId = trackMqReceiver("agent-309-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        // 1. 普通业务异常隔离：tBad(running -> StartStatusInvalid) 与 tDeleted(deleting -> Task.Deleted) 均被记录且不中断后续合法任务启动
        ObjectId tBad = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01309-bad"), TaskDto.STATUS_RUNNING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId tDeleted = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01309-del"), TaskDto.STATUS_DELETING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId tValid = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01309-valid"), TaskDto.STATUS_WAIT_START,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(tValid)),
                new Update().set("transformed", true), TmTestData.COLL_TASK);

        List<MutiResponseMessage> partial = taskService.batchStart(
                List.of(tBad, tDeleted, tValid), adminId.user(), new MockHttpServletRequest(), new MockHttpServletResponse());
        assertEquals(3, partial.size(), "普通业务异常必须隔离继续处理完整批");
        Map<String, String> codeById = new LinkedHashMap<>();
        for (MutiResponseMessage m : partial) {
            codeById.put(m.getId(), m.getCode());
        }
        String validCode = codeById.get(tValid.toHexString());
        String validStatusAfter = seed.findTaskDoc(tValid).getString("status");
        assertAll("普通业务异常隔离且后续合法任务真实启动推进状态",
                () -> assertEquals("Task.StartStatusInvalid", codeById.get(tBad.toHexString())),
                () -> assertEquals("Task.Deleted", codeById.get(tDeleted.toHexString())),
                () -> assertTrue(validCode == null || validCode.isEmpty() || "ok".equals(validCode),
                        "合法任务续跑必须无错误码: code=" + validCode),
                () -> assertTrue(Set.of(TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN).contains(validStatusAfter),
                        "合法任务启动后状态必须推进至 scheduling 或 wait_run: actual=" + validStatusAfter)
        );

        // 2. License 异常中断整批：Task.LicenseScheduleLimit 与 License.NodeInstanceIdInvalid 均立即向上抛出
        ObjectId tWait1 = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01309-l1"), TaskDto.STATUS_WAIT_START,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId tWait2 = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01309-l2"), TaskDto.STATUS_WAIT_START,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));

        Object origLicense = ReflectionTestUtils.getField(taskService, "iLicenseService");
        try {
            ILicenseService limitExceeded = new ILicenseService() {
                @Override
                public boolean checkTaskPipelineLimit(TaskDto taskDto, UserDetail user) {
                    return false;
                }
            };
            ReflectionTestUtils.setField(taskService, "iLicenseService", limitExceeded);
            BizException limitEx = assertThrows(BizException.class, () -> taskService.batchStart(
                    List.of(tWait1, tWait2), adminId.user(), new MockHttpServletRequest(), new MockHttpServletResponse()));
            assertEquals("Task.LicenseScheduleLimit", limitEx.getErrorCode());

            ILicenseService nodeInvalid = new ILicenseService() {
                @Override
                public boolean checkTaskPipelineLimit(TaskDto taskDto, UserDetail user) {
                    throw new BizException("License.NodeInstanceIdInvalid");
                }
            };
            ReflectionTestUtils.setField(taskService, "iLicenseService", nodeInvalid);
            BizException nodeEx = assertThrows(BizException.class, () -> taskService.batchStart(
                    List.of(tWait1, tWait2), adminId.user(), new MockHttpServletRequest(), new MockHttpServletResponse()));
            assertEquals("License.NodeInstanceIdInvalid", nodeEx.getErrorCode());
        } finally {
            ReflectionTestUtils.setField(taskService, "iLicenseService", origLicense);
        }
    }

    // ==================== TM-01.3-10 ====================

    @Test
    @DisplayName("TM-01.3-10 batchStop/batchDelete/batchRenew 部分失败隔离、Clear.Slot 原消息保留与分组引用按 ok 精准清理")
    void tm01_3_10_shouldIsolatePartialFailuresInBatchOpsAndCleanGroupRefsOnlyForDeleted() throws Exception {
        // 1. batchStop 混合存在/不存在任务 → 按 id 精确断言成功与失败项，并旁路校验状态推进至 stopping
        ObjectId stoppableId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01310-stop"), TaskDto.STATUS_RUNNING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId missingId = new ObjectId();
        String stopResp = mockMvc.perform(asUser(put("/api/Task/batchStop")
                        .param("taskIds", stoppableId.toHexString(), missingId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode stopItems = MAPPER.readTree(stopResp).path("data");
        assertEquals(2, stopItems.size());
        Map<String, String> stopCodes = parseBatchCodes(stopItems);
        String stopOkCode = stopCodes.get(stoppableId.toHexString());
        assertAll("batchStop 逐项成功/失败隔离与真库状态流转",
                () -> assertEquals("Task.NotFound", stopCodes.get(missingId.toHexString()),
                        "不存在任务应精确返回 Task.NotFound: " + stopResp),
                () -> assertTrue(stopOkCode == null || stopOkCode.isEmpty() || "ok".equals(stopOkCode),
                        "合法 running 任务停止必须无错误码: " + stopResp),
                () -> assertEquals(TaskDto.STATUS_STOPPING, seed.findTaskDoc(stoppableId).getString("status"),
                        "合法 running 任务经 batchStop 后库中状态应推进至 stopping")
        );

        // 2. batchRenew 混合合法 stop 任务与非法 running 任务（需在线 Agent）
        String agentId = trackMqReceiver("agent-310-" + shortTag());
        ObjectId workerId = seed.seedOnlineWorker(agentId, adminId.user());
        ObjectId renewOkId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01310-ren-ok"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId renewFailId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01310-ren-fail"), TaskDto.STATUS_RUNNING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));

        String renewResp = mockMvc.perform(asUser(patch("/api/Task/batchRenew")
                        .param("taskIds", renewOkId.toHexString(), renewFailId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        Map<String, String> renewCodes = parseBatchCodes(MAPPER.readTree(renewResp).path("data"));
        assertEquals("ok", renewCodes.get(renewOkId.toHexString()));
        assertEquals("Transition.Not.Supported", renewCodes.get(renewFailId.toHexString()));

        // 3. 移除 Worker 进入无 Agent 场景，测试 batchDelete：普通任务 ok，PG 源任务 Clear.Slot 保留原消息，GroupInfo 仅清 ok 引用
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).deleteOne(new Document("_id", workerId));
        ObjectId delOkId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01310-del-ok"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId delPgId = trackTask(seedPostgresSourceTask(seed.uniqueName("tm01310-del-pg"), "pg-batch-slot-conn"));

        ObjectId groupId = (ObjectId) seed.seedRawBson(COLL_GROUP_INFO, new Document()
                .append("name", seed.uniqueName("grp-310"))
                .append("resourceItemList", List.of(
                        new Document("_id", delOkId).append("type", "MIGRATION_TASK"),
                        new Document("_id", delPgId).append("type", "MIGRATION_TASK")))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        String delResp = mockMvc.perform(asUser(delete("/api/Task/batchDelete")
                        .param("taskIds", delOkId.toHexString(), delPgId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode delItems = MAPPER.readTree(delResp).path("data");
        Map<String, JsonNode> delById = new LinkedHashMap<>();
        for (JsonNode item : delItems) {
            delById.put(item.path("id").asText(), item);
        }

        Document groupAfter = seed.findDocById(COLL_GROUP_INFO, groupId);
        List<Document> remainingRefs = groupAfter.getList("resourceItemList", Document.class);
        assertAll("batchDelete Clear.Slot 原消息保留与 GroupInfo 仅清理 code=ok 项",
                () -> assertEquals("ok", delById.get(delOkId.toHexString()).path("code").asText()),
                () -> assertEquals("Clear.Slot", delById.get(delPgId.toHexString()).path("code").asText()),
                () -> assertEquals("pg-batch-slot-conn", delById.get(delPgId.toHexString()).path("message").asText(),
                        "Clear.Slot 应保留 e.getMessage()（即原连接名）: " + delById.get(delPgId.toHexString())),
                () -> assertEquals(1, remainingRefs.size(), "仅移除 code=ok 的任务引用，失败项引用保留"),
                () -> assertEquals(delPgId, remainingRefs.get(0).getObjectId("_id"))
        );
    }

    // ==================== TM-01.3-11 ====================

    @Test
    @DisplayName("TM-01.3-11 cleanTaskResetTimes 仅清非中间/非失败态任务重试计数")
    void tm01_3_11_shouldCleanResetTimesOnlyForNonIntermediateAndNonFailedStatuses() {
        List<String> shouldCleanStatuses = List.of(TaskDto.STATUS_WAIT_START, TaskDto.STATUS_STOP, TaskDto.STATUS_RUNNING);
        List<String> shouldKeepStatuses = List.of(
                TaskDto.STATUS_RENEWING, TaskDto.STATUS_DELETING, TaskDto.STATUS_RENEW_FAILED, TaskDto.STATUS_DELETE_FAILED);

        Map<String, ObjectId> idsByStatus = new LinkedHashMap<>();
        for (String st : shouldCleanStatuses) {
            ObjectId id = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01311-" + st), st,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(id)), new Update().set("resetTimes", 2), TmTestData.COLL_TASK);
            idsByStatus.put(st, id);
        }
        for (String st : shouldKeepStatuses) {
            ObjectId id = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01311-" + st), st,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(id)), new Update().set("resetTimes", 2), TmTestData.COLL_TASK);
            idsByStatus.put(st, id);
        }

        taskResetSchedule.cleanTaskResetTimes();

        for (String st : shouldCleanStatuses) {
            assertEquals(0, seed.findTaskDoc(idsByStatus.get(st)).getInteger("resetTimes"), st + " 态 resetTimes 必须归 0");
        }
        for (String st : shouldKeepStatuses) {
            assertEquals(2, seed.findTaskDoc(idsByStatus.get(st)).getInteger("resetTimes"), st + " 态 resetTimes 必须保留原值 2");
        }
    }

    // ==================== TM-01.3-12 ====================

    @Test
    @DisplayName("TM-01.3-12 [L2] PUT /api/Task/renew/{id} 清旧日志并向目标 Agent 投递 OP_TYPE_RESET 消息")
    void tm01_3_12_shouldDeliverOpTypeResetMessageToTargetAgentOnRenew() throws Exception {
        String agentId = trackMqReceiver("agent-312-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        ObjectId taskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01312-mq"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("orders"), adminId.user()));
        seed.seedRawBson(COLL_TASK_RESET_LOGS, new Document("taskId", taskId.toHexString())
                .append("status", "TASK_FAILED").append("time", new Date()));

        mockMvc.perform(asUser(put("/api/Task/renew/" + taskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(result -> assertEquals("ok", MAPPER.readTree(result.getResponse().getContentAsString()).path("code").asText()));

        List<Document> mqDocs = seed.findMessageQueueDocs(agentId);
        assertAll("清旧日志并投递 OP_TYPE_RESET 至目标 Agent",
                () -> assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(taskId).getString("status")),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_RESET_LOGS)
                        .countDocuments(new Document("taskId", taskId.toHexString()))),
                () -> assertEquals(1, mqDocs.size(), "应精确投递 1 条重置 MQ"),
                () -> assertEquals("pipe", mqDocs.get(0).getString("type")),
                () -> assertEquals("reset", mqDocs.get(0).get("data", Document.class).getString("opType")),
                () -> assertEquals(taskId.toHexString(), mqDocs.get(0).get("data", Document.class).getString("taskId")),
                () -> assertEquals(MessageType.DATA_SYNC.getType(), mqDocs.get(0).get("data", Document.class).getString("type"))
        );
    }

    // ==================== TM-01.3-13 ====================

    @Test
    @DisplayName("TM-01.3-13 [L2] 有 Agent 删除投递 OP_TYPE_DELETE 后保持 deleting，待 TASK_SUCCEED 回调方软删清理")
    void tm01_3_13_shouldHoldDeletingUntilTaskSucceedCallbackTriggersAfterRemove() throws Exception {
        String agentId = trackMqReceiver("agent-313-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        ObjectId taskId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01313-del"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("orders"), adminId.user()));
        seed.seedRawBson(TmTestData.COLL_METADATA_INSTANCES, new Document()
                .append("original_name", "orders").append("name", "orders").append("meta_type", "table")
                .append("taskId", taskId.toHexString()).append("sourceType", SourceTypeEnum.VIRTUAL.name())
                .append("is_deleted", false).append("user_id", adminId.user().getUserId()).append("customId", adminId.user().getCustomerId()));
        seedThrottlePolicy(taskId.toHexString(), TaskDto.SYNC_TYPE_MIGRATE);
        seed.seedRawBson(TmTestData.COLL_TASK_RECORD, new Document("taskId", taskId.toHexString()));

        // 1. DELETE /api/Task/{id} → 投递 OP_TYPE_DELETE 且任务保持 deleting、未软删、资源暂保留
        mockMvc.perform(asUser(delete("/api/Task/" + taskId.toHexString()), adminId.user()))
                .andExpect(status().isOk())
                .andExpect(result -> assertEquals("ok", MAPPER.readTree(result.getResponse().getContentAsString()).path("code").asText()));

        List<Document> mqDocs = seed.findMessageQueueDocs(agentId);
        Document midDoc = seed.findTaskDoc(taskId);
        assertAll("收到回调前保持 deleting 且未软删",
                () -> assertEquals(1, mqDocs.size()),
                () -> assertEquals("delete", mqDocs.get(0).get("data", Document.class).getString("opType")),
                () -> assertEquals(TaskDto.STATUS_DELETING, midDoc.getString("status")),
                () -> assertNotEquals(Boolean.TRUE, midDoc.getBoolean("is_deleted")),
                () -> assertEquals(1L, mongoTemplate.getCollection(COLL_TASK_THROTTLE_POLICY)
                        .countDocuments(new Document("taskId", taskId.toHexString())))
        );

        // 2. 引擎上报 POST /api/TaskResetLogs (TASK_SUCCEED) → 触发 afterRemove 置 is_deleted=true 并清理元数据/限速/记录
        postTaskResetLog(taskId.toHexString(), TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED);

        assertAll("TASK_SUCCEED 回调后完成软删与级联清理",
                () -> assertEquals(Boolean.TRUE, seed.findTaskDoc(taskId).getBoolean("is_deleted")),
                () -> assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                        .countDocuments(new Document("taskId", taskId.toHexString()).append("is_deleted", new Document("$ne", true)))),
                () -> assertEquals(0L, mongoTemplate.getCollection(COLL_TASK_THROTTLE_POLICY)
                        .countDocuments(new Document("taskId", taskId.toHexString()))),
                () -> assertEquals(0L, mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                        .countDocuments(new Document("taskId", taskId.toHexString())))
        );
    }

    // ==================== TM-01.3-14 ====================

    @Test
    @DisplayName("TM-01.3-14 [L2] checkNoResponseOp 补调成功/失败与日志/无日志超时状态机收敛")
    void tm01_3_14_shouldReconcileSucceedFailedAndOvertimeInCheckNoResponseOp() {
        // 1. renewing + 日志含 TASK_SUCCEED → 补调 afterRenew 转 wait_start
        ObjectId renOk = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01314-rok"), TaskDto.STATUS_RENEWING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        seed.seedRawBson(COLL_TASK_RESET_LOGS, new Document("taskId", renOk.toHexString()).append("status", "TASK_SUCCEED").append("time", new Date()));

        // 2. deleting + 日志含 TASK_SUCCEED → 补调 afterRemove 置 is_deleted=true
        ObjectId delOk = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01314-dok"), TaskDto.STATUS_DELETING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        seed.seedRawBson(COLL_TASK_RESET_LOGS, new Document("taskId", delOk.toHexString()).append("status", "TASK_SUCCEED").append("time", new Date()));

        // 3. renewing + 日志含 TASK_FAILED → 补发 RENEW_DEL_FAILED 转 renew_failed
        ObjectId renFail = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01314-rf"), TaskDto.STATUS_RENEWING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        seed.seedRawBson(COLL_TASK_RESET_LOGS, new Document("taskId", renFail.toHexString()).append("status", "TASK_FAILED").append("time", new Date()));

        // 4. renewing + 非终态日志但末条日志 time 超 timeoutInterval(50s) → OVERTIME 转 renew_failed
        ObjectId renLogTimeout = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01314-rlt"), TaskDto.STATUS_RENEWING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        seed.seedRawBson(COLL_TASK_RESET_LOGS, new Document("taskId", renLogTimeout.toHexString())
                .append("status", "START").append("time", new Date(System.currentTimeMillis() - 120_000L)));

        // 5. deleting + 无日志且 last_updated 超 timeoutInterval(50s) → OVERTIME 转 delete_failed
        ObjectId delNoLogTimeout = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01314-dnlt"), TaskDto.STATUS_DELETING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        seed.backdateField(TmTestData.COLL_TASK, delNoLogTimeout, "last_updated", Duration.ofSeconds(120));

        // 6. 对照组：renewing + 新鲜无日志（未超时）→ 维持 renewing
        ObjectId renFresh = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01314-fresh"), TaskDto.STATUS_RENEWING,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));

        taskResetSchedule.checkNoResponseOp();

        assertAll("checkNoResponseOp 全分支补调与超时收敛",
                () -> assertEquals(TaskDto.STATUS_WAIT_START, seed.findTaskDoc(renOk).getString("status")),
                () -> assertEquals(Boolean.TRUE, seed.findTaskDoc(delOk).getBoolean("is_deleted")),
                () -> assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(renFail).getString("status")),
                () -> assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(renLogTimeout).getString("status")),
                () -> assertEquals(TaskDto.STATUS_DELETE_FAILED, seed.findTaskDoc(delNoLogTimeout).getString("status")),
                () -> assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(renFresh).getString("status"))
        );
    }

    // ==================== TM-01.3-15 ====================

    @Test
    @DisplayName("TM-01.3-15 [L2] resetRetry 重试递增上限与 task.reset.times 注解 fallback 差异/配置一致性核验")
    void tm01_3_15_shouldRetryFailedResetUpToLimitAndVerifyDefaultConfigConsistency() throws Exception {
        String agentId = trackMqReceiver("agent-315-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        // 1. 核验两处注解 fallback 差异（3 vs 2）及 application-default.yml 注入后运行态一致为 2
        String scheduleValueExpr = TaskResetSchedule.class.getDeclaredField("resetAllTimes").getAnnotation(Value.class).value();
        String logSvcValueExpr = com.tapdata.tm.task.service.impl.TaskResetLogServiceImpl.class
                .getDeclaredField("resetAllTimes").getAnnotation(Value.class).value();
        Integer runtimeScheduleLimit = (Integer) ReflectionTestUtils.getField(taskResetSchedule, "resetAllTimes");
        Integer runtimeLogSvcLimit = (Integer) ReflectionTestUtils.getField(taskResetLogService, "resetAllTimes");

        assertAll("task.reset.times 注解 fallback 差异与运行态配置核验",
                () -> assertEquals("${task.reset.times: 3}", scheduleValueExpr),
                () -> assertEquals("${task.reset.times: 2}", logSvcValueExpr),
                () -> assertEquals(2, runtimeScheduleLimit, "application-default.yml 显式配置 task.reset.times=2"),
                () -> assertEquals(2, runtimeLogSvcLimit)
        );

        // 2. renew_failed（resetTimes=0）执行 2 轮 resetRetry 达到上限 2 后不再重试
        ObjectId renFailedId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01315-rf"), TaskDto.STATUS_RENEW_FAILED,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));

        taskResetSchedule.resetRetry();
        assertEquals(1, seed.findTaskDoc(renFailedId).getInteger("resetTimes"));
        assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(renFailedId).getString("status"));
        assertEquals(1, seed.findMessageQueueDocs(agentId).size());

        // 再次回退为 renew_failed 进行第 2 次重试
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(renFailedId)),
                new Update().set("status", TaskDto.STATUS_RENEW_FAILED), TmTestData.COLL_TASK);
        taskResetSchedule.resetRetry();
        assertEquals(2, seed.findTaskDoc(renFailedId).getInteger("resetTimes"));
        assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(renFailedId).getString("status"));
        assertEquals(2, seed.findMessageQueueDocs(agentId).size());

        // 再次回退为 renew_failed（此时 resetTimes=2 == resetAllTimes=2）→ 不再重试也不再发 MQ
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(renFailedId)),
                new Update().set("status", TaskDto.STATUS_RENEW_FAILED), TmTestData.COLL_TASK);
        taskResetSchedule.resetRetry();
        assertEquals(2, seed.findTaskDoc(renFailedId).getInteger("resetTimes"));
        assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(renFailedId).getString("status"));
        assertEquals(2, seed.findMessageQueueDocs(agentId).size(), "达到上限后不得再重发 MQ");
    }

    // ==================== TM-01.3-16 ====================

    @Test
    @DisplayName("TM-01.3-16 [L2] checkMoreThanResetTimes 超限 delete_failed 强置软删收敛及有低计数重试项时暂缓")
    void tm01_3_16_shouldForceSoftDeleteExceededDeleteFailedOnlyWhenNoRetryableTasksExist() {
        String agentId = trackMqReceiver("agent-316-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        // 1. 同时存在低计数待重试任务（renew_failed, resetTimes=0）与超限 delete_failed（resetTimes=2）
        ObjectId retryableId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01316-retry"), TaskDto.STATUS_RENEW_FAILED,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        ObjectId exceededDelId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01316-exceed"), TaskDto.STATUS_DELETE_FAILED,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(exceededDelId)),
                new Update().set("resetTimes", 2), TmTestData.COLL_TASK);

        // 第一轮：存在低计数待重试任务 → 优先重试前者，暂缓对 exceededDelId 的强制软删
        taskResetSchedule.resetRetry();
        assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(retryableId).getString("status"));
        assertNotEquals(Boolean.TRUE, seed.findTaskDoc(exceededDelId).getBoolean("is_deleted"),
                "存在待重试任务时 resetRetry 提前返回，暂缓强制收敛超限 delete_failed");

        // 第二轮：再播种一个缺失 resetTimes 的 delete_failed 对照任务，且当前已无待重试 renew_failed/delete_failed(<2)
        // 注意：缺失 resetTimes 的 delete_failed 也会命中 resetRetry 外层查询的 resetTimes.exists(false)，故将其设 resetTimes=3 以验超限，
        // 并直接通过 ReflectionTestUtils.invokeMethod 单独验证 checkMoreThanResetTimes 对缺失 resetTimes 的处理
        ObjectId missingResetTimesDelId = trackTask(seed.seedMigrateTask(seed.uniqueName("tm01316-missing"), TaskDto.STATUS_DELETE_FAILED,
                srcConnId, tgtConnId, List.of("t1"), adminId.user()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(missingResetTimesDelId)),
                new Update().unset("resetTimes"), TmTestData.COLL_TASK);

        // 先测无待重试任务时 resetRetry 自动调用 checkMoreThanResetTimes 强删 exceededDelId（先将 missing 暂置 running 避免命中外层查询）
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(missingResetTimesDelId)),
                new Update().set("status", TaskDto.STATUS_STOP), TmTestData.COLL_TASK);
        taskResetSchedule.resetRetry();
        assertEquals(Boolean.TRUE, seed.findTaskDoc(exceededDelId).getBoolean("is_deleted"),
                "无待重试任务时 resetRetry 必须调用 checkMoreThanResetTimes 将超限 delete_failed 强置 is_deleted=true");

        // 再验证 checkMoreThanResetTimes 对 resetTimes 缺失的 delete_failed 同样强置 is_deleted=true
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(missingResetTimesDelId)),
                new Update().set("status", TaskDto.STATUS_DELETE_FAILED).unset("resetTimes"), TmTestData.COLL_TASK);
        ReflectionTestUtils.invokeMethod(taskResetSchedule, "checkMoreThanResetTimes");
        assertEquals(Boolean.TRUE, seed.findTaskDoc(missingResetTimesDelId).getBoolean("is_deleted"),
                "checkMoreThanResetTimes 对缺失 resetTimes 的 delete_failed 必须强置 is_deleted=true");
    }

    // ==================== Helpers ====================

    private ObjectId trackTask(ObjectId taskId) {
        seed.track(TmTestData.COLL_TASK, taskId);
        taskIdsForCascadeCleanup.add(taskId.toHexString());
        return taskId;
    }

    private String trackMqReceiver(String receiver) {
        mqReceiversForCleanup.add(receiver);
        return receiver;
    }

    private ObjectId seedPostgresSourceTask(String name, String pgConnectionName) {
        String srcId = "pg-src-" + shortTag();
        String tgtId = "pg-tgt-" + shortTag();
        Document srcNode = new Document("id", srcId)
                .append("type", "database")
                .append("name", "pg-source")
                .append("connectionId", srcConnId.toHexString())
                .append("databaseType", "PostgreSQL")
                .append("migrateTableSelectType", "custom")
                .append("tableNames", List.of("orders"))
                .append("attrs", new Document("connectionName", pgConnectionName));
        Document tgtNode = new Document("id", tgtId)
                .append("type", "database")
                .append("name", "mysql-target")
                .append("connectionId", tgtConnId.toHexString())
                .append("databaseType", "Mysql");
        Document dag = new Document("nodes", List.of(srcNode, tgtNode))
                .append("edges", List.of(new Document("source", srcId).append("target", tgtId)));
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_STOP)
                .append("attrs", new Document("syncProgress", new Document("e", "{}")))
                .append("dag", dag)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
    }

    private void seedThrottlePolicy(String taskId, String taskKind) {
        TaskThrottlePolicyEntity policy = TaskThrottlePolicyEntity.builder()
                .id(TaskThrottlePolicyEntity.buildTaskKey(adminId.user().getCustomerId(), taskKind, taskId))
                .tenantId(adminId.user().getCustomerId())
                .taskKind(taskKind)
                .taskId(taskId)
                .desiredVersion(1L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                        .enabled(true).eventsPerSec(100L).build()))
                .updatedAt(System.currentTimeMillis())
                .build();
        mongoTemplate.save(policy);
    }

    private void seedTaskProgressDoc(
            String taskId, String srcNodeId, String tgtNodeId, TaskSnapshotProgress.ProgressType type) {
        seed.seedRawBson(COLL_TASK_PROGRESS, new Document()
                .append("taskId", taskId)
                .append("type", type.name())
                .append("srcNodeId", srcNodeId)
                .append("tgtNodeId", tgtNodeId)
                .append("status", TaskSnapshotProgress.ProgressStatus.running.name())
                .append("startTs", System.currentTimeMillis()));
    }

    private void postTaskResetLog(String taskId, TaskResetEventDto.ResetStatusEnum status) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("taskId", taskId);
        body.put("status", status.name());
        body.put("describe", "it-callback-" + status.name());
        String resp = mockMvc.perform(asUser(post("/api/TaskResetLogs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(MAPPER.writeValueAsString(body)), adminId.user()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertEquals("ok", MAPPER.readTree(resp).path("code").asText(), "TaskResetLogs 上报应成功: " + resp);
    }

    private static Map<String, String> parseBatchCodes(JsonNode dataArray) {
        Map<String, String> result = new LinkedHashMap<>();
        for (JsonNode item : dataArray) {
            result.put(item.path("id").asText(), item.path("code").asText());
        }
        return result;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
