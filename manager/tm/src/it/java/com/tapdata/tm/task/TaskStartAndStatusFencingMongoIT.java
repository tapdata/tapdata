package com.tapdata.tm.task;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TestLicenseHarness;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.LogCollectorService;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.taskrebalance.constant.TaskRebalanceJobStatus;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.opentest4j.MultipleFailuresError;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.security.KeyPair;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
class TaskStartAndStatusFencingMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_REBALANCE_JOB = "TaskRebalanceJob";
    private static final String COLL_THROTTLE_POLICY = "TaskThrottlePolicy";
    private static final String COLL_THROTTLE_CAP = "AgentThrottleCapability";
    private static final String COLL_THROTTLE_LOG = "TaskThrottleChangeLog";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskThrottlePolicyService throttlePolicyService;

    @Autowired
    private TaskThrottleExecutionGuardService throttleGuardService;

    private UserDetail admin;
    private final List<ObjectId> trackedRebalanceJobs = new ArrayList<>();
    private final List<String> trackedThrottleTaskIds = new ArrayList<>();
    private final List<String> trackedAgentIds = new ArrayList<>();
    private final List<ObjectId> trackedTaskIds = new ArrayList<>();

    @BeforeEach
    void setUpUser() {
        admin = seed.seedAdminUser("it-tm032-" + UUID.randomUUID().toString().substring(0, 8));
        trackedRebalanceJobs.clear();
        trackedThrottleTaskIds.clear();
        trackedAgentIds.clear();
        trackedTaskIds.clear();
    }

    @AfterEach
    void cleanExtraCollections() {
        for (ObjectId jobId : trackedRebalanceJobs) {
            mongoTemplate.getCollection(COLL_REBALANCE_JOB).deleteOne(new Document("_id", jobId));
        }
        for (String taskId : trackedThrottleTaskIds) {
            mongoTemplate.getCollection(COLL_THROTTLE_POLICY).deleteMany(new Document("taskId", taskId));
            mongoTemplate.getCollection(COLL_THROTTLE_LOG).deleteMany(new Document("taskId", taskId));
        }
        for (String agentId : trackedAgentIds) {
            mongoTemplate.getCollection(COLL_THROTTLE_CAP).deleteOne(new Document("_id", agentId));
        }
        for (ObjectId taskId : trackedTaskIds) {
            mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR).deleteMany(new Document("attrs.id", taskId));
        }
    }

    @Test
    @DisplayName("TM-02-04: 启动前置门控（不允许态/未 transformed/并发双点 CAS/强停释放未启动限速 epoch）")
    void tm02_04_shouldEnforceStartGatesConcurrentCasAndForceStopEpochRelease() throws Exception {
        seed.forceBuildProfile("DAAS");
        seed.upsertSetting("Job", "task.start.transformWaitSeconds", "2");

        long oldStartDate = System.currentTimeMillis() - 100_000L;
        ObjectId runningId = seedBasicMigrateTask(TaskDto.STATUS_RUNNING, true, doc -> doc
                .append("lastStartDate", oldStartDate)
                .append("attrs", new Document(HeartbeatWatchdog.RECOVERY, new Document("state", "REQUESTED"))));
        BizException invalidEx = assertThrows(BizException.class, () -> taskService.start(runningId, admin));
        assertThat(invalidEx.getErrorCode()).isEqualTo("Task.StartStatusInvalid");
        Document stillRunning = seed.findTaskDoc(runningId);
        assertThat(stillRunning.getLong("lastStartDate")).isEqualTo(oldStartDate);
        assertThat(((Document) stillRunning.get("attrs", Document.class).get(HeartbeatWatchdog.RECOVERY)).getString("state"))
                .isEqualTo("REQUESTED");

        String agentId = "it-agent-" + UUID.randomUUID().toString().substring(0, 8);
        seed.seedOnlineWorker(agentId, admin);
        ObjectId untransformedId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, false, doc -> doc
                .append("shareCache", true));
        TaskDto untransformedDto = taskService.findById(untransformedId, admin);
        BizException untransformedEx = assertThrows(BizException.class,
                () -> taskService.start(untransformedDto, admin, "00"));
        assertThat(untransformedEx.getErrorCode()).isEqualTo("Task.StartCheckModelFailed");
        assertThat(seed.findTaskDoc(untransformedId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);

        ObjectId casTaskId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, true, null);
        TaskDto casSnap1 = taskService.findById(casTaskId, admin);
        TaskDto casSnap2 = taskService.findById(casTaskId, admin);
        Object targetTaskService = AopTestUtils.getUltimateTargetObject(taskService);
        TaskScheduleService originalScheduler =
                (TaskScheduleService) ReflectionTestUtils.getField(targetTaskService, "taskScheduleService");
        AtomicInteger casScheduleCalls = new AtomicInteger(0);
        TaskScheduleService countingScheduler = mock(TaskScheduleService.class);
        doAnswer(inv -> {
            casScheduleCalls.incrementAndGet();
            return null;
        }).when(countingScheduler).scheduling(any(TaskDto.class), any(UserDetail.class), anyBoolean());
        ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", countingScheduler);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            Future<?> f1 = pool.submit(() -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                taskService.run(casSnap1, admin);
            });
            Future<?> f2 = pool.submit(() -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                taskService.run(casSnap2, admin);
            });
            f1.get(10, TimeUnit.SECONDS);
            f2.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", originalScheduler);
        }
        assertThat(casScheduleCalls.get()).isEqualTo(1);
        assertThat(seed.findTaskDoc(casTaskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);

        registerCompatibleAgent(agentId);
        ObjectId waitRunId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, true, doc -> doc
                .append("agentId", agentId));
        trackedThrottleTaskIds.add(waitRunId.toHexString());
        throttlePolicyService.updatePolicy("migrate", waitRunId.toHexString(),
                TaskThrottlePolicyUpdateRequest.builder()
                        .expectedVersion(0L)
                        .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                        .build(),
                admin);
        TaskDto waitRunDto = taskService.findById(waitRunId, admin);
        TaskThrottleExecutionGuardService.AuthorizationDecision authDecision =
                throttleGuardService.authorizeStartOrTakeover(waitRunDto, agentId);
        assertThat(authDecision.allowed()).isTrue();
        assertThat(authDecision.runEpoch()).isEqualTo(1L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", waitRunId),
                new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN)));

        taskService.pause(waitRunId, admin, true);

        Document stoppedDoc = seed.findTaskDoc(waitRunId);
        assertThat(stoppedDoc.getString("status")).isEqualTo(TaskDto.STATUS_STOP);
        TaskThrottlePolicyEntity afterForceStop = throttleGuardService.findPolicyByTaskId(waitRunId.toHexString());
        assertThat(afterForceStop).isNotNull();
        assertThat(afterForceStop.isProtectedRunActive()).isFalse();
        assertThat(afterForceStop.getStopGateStatus()).isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_NONE);
    }

    @Test
    @DisplayName("TM-02-05: 引擎状态上报 Fencing（(agentId, taskRecordId) 严格匹配与 deleting 忽略 stopped）")
    void tm02_05_shouldFenceStaleReportersAndIgnoreStoppedWhenDeleting() throws Exception {
        ObjectId taskId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_RUN, true, doc -> doc
                .append("agentId", "agent-new")
                .append("taskRecordId", "rec-new")
                .append("scheduleDate", System.currentTimeMillis() - 2_000L));

        mockMvc.perform(asUser(post("/api/Task/running/{id}", taskId.toHexString())
                        .param("agentId", "agent-old")
                        .param("taskRecordId", "rec-new"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        mockMvc.perform(asUser(post("/api/Task/running/{id}", taskId.toHexString())
                        .param("agentId", "agent-new")
                        .param("taskRecordId", "rec-old"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        mockMvc.perform(asUser(post("/api/Task/running/{id}", taskId.toHexString())
                        .param("agentId", "agent-new")
                        .param("taskRecordId", "rec-new"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(taskId.toHexString()));
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        ObjectId deletingId = seedBasicMigrateTask(TaskDto.STATUS_DELETING, true, doc -> doc
                .append("agentId", "agent-new")
                .append("taskRecordId", "rec-del"));
        mockMvc.perform(asUser(post("/api/Task/stopped/{id}", deletingId.toHexString())
                        .param("agentId", "agent-new")
                        .param("taskRecordId", "rec-del"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(deletingId.toHexString()));
        assertThat(seed.findTaskDoc(deletingId).getString("status")).isEqualTo(TaskDto.STATUS_DELETING);
    }

    @Test
    @DisplayName("TM-03.2-01: startInternal 6 个非允许态拒启抛 Task.StartStatusInvalid，不轮换 lastStartDate 与心跳恢复态")
    void tm032_01_shouldRejectSixDisallowedStatusesWithoutRotatingFencingToken() {
        List<String> disallowed = List.of(
                TaskDto.STATUS_RUNNING,
                TaskDto.STATUS_WAIT_RUN,
                TaskDto.STATUS_SCHEDULING,
                TaskDto.STATUS_STOPPING,
                TaskDto.STATUS_RENEWING,
                TaskDto.STATUS_RENEW_FAILED
        );
        for (String status : disallowed) {
            long presetLastStart = 1_700_000_000_123L;
            ObjectId taskId = seedBasicMigrateTask(status, true, doc -> doc
                    .append("lastStartDate", presetLastStart)
                    .append("attrs", new Document()
                            .append(HeartbeatWatchdog.HEALTH, new Document("reportedAt", 123456789L))
                            .append(HeartbeatWatchdog.RECOVERY, new Document("state", "STOPPING"))));

            BizException ex = assertThrows(BizException.class, () -> taskService.start(taskId, admin));
            assertThat(ex.getErrorCode()).as("status=%s", status).isEqualTo("Task.StartStatusInvalid");

            Document after = seed.findTaskDoc(taskId);
            assertThat(after.getString("status")).isEqualTo(status);
            assertThat(after.getLong("lastStartDate")).isEqualTo(presetLastStart);
            Document attrs = after.get("attrs", Document.class);
            assertThat(attrs.get(HeartbeatWatchdog.HEALTH, Document.class).getLong("reportedAt")).isEqualTo(123456789L);
            assertThat(attrs.get(HeartbeatWatchdog.RECOVERY, Document.class).getString("state")).isEqualTo("STOPPING");
        }
    }

    @Test
    @DisplayName("TM-03.2-02: startInternal 删除态（deleting/delete_failed）拒启精确抛 Task.Deleted")
    void tm032_02_shouldRejectDeletingAndDeleteFailedWithTaskDeleted() {
        for (String status : List.of(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)) {
            long presetLastStart = 1_700_000_000_456L;
            ObjectId taskId = seedBasicMigrateTask(status, true, doc -> doc
                    .append("lastStartDate", presetLastStart)
                    .append("attrs", new Document(HeartbeatWatchdog.RECOVERY, new Document("state", "VERIFYING"))));

            BizException ex = assertThrows(BizException.class, () -> taskService.start(taskId, admin));
            assertThat(ex.getErrorCode()).isEqualTo("Task.Deleted");

            Document after = seed.findTaskDoc(taskId);
            assertThat(after.getLong("lastStartDate")).isEqualTo(presetLastStart);
            assertThat(after.get("attrs", Document.class).get(HeartbeatWatchdog.RECOVERY, Document.class).getString("state"))
                    .isEqualTo("VERIFYING");
        }
    }

    @Test
    @DisplayName("TM-03.2-03: 连接心跳任务（connHeartbeat）处于 renew_failed 启动时静默跳过")
    void tm032_03_shouldSilentlySkipConnHeartbeatTaskInRenewFailed() {
        long presetLastStart = 1_700_000_000_789L;
        ObjectId taskId = seedTask(new Document()
                .append("name", seed.uniqueName("hb-renew-failed"))
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("type", "initial_sync+cdc")
                .append("status", TaskDto.STATUS_RENEW_FAILED)
                .append("lastStartDate", presetLastStart)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername()));

        assertDoesNotThrow(() -> taskService.start(taskId, admin));

        Document after = seed.findTaskDoc(taskId);
        assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_RENEW_FAILED);
        assertThat(after.getLong("lastStartDate")).isEqualTo(presetLastStart);
    }

    @Test
    @DisplayName("TM-03.2-04: startInternal 活跃重平衡门控（STOPPING/STARTING）抛 task.rebalance.taskRebalancing")
    void tm032_04_shouldBlockStartWhenBlockingRebalanceJobIsActive() {
        for (String jobStatus : List.of(TaskRebalanceJobStatus.STOPPING, TaskRebalanceJobStatus.STARTING)) {
            long presetLastStart = 1_700_000_111_000L;
            ObjectId taskId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, true, doc -> doc
                    .append("lastStartDate", presetLastStart)
                    .append("attrs", new Document(HeartbeatWatchdog.RECOVERY, new Document("state", "REQUESTED"))));

            ObjectId jobId = new ObjectId();
            mongoTemplate.getCollection(COLL_REBALANCE_JOB).insertOne(new Document("_id", jobId)
                    .append("rebalanceId", new ObjectId().toHexString())
                    .append("taskId", taskId.toHexString())
                    .append("taskName", "rebalance-target")
                    .append("status", jobStatus)
                    .append("beginAt", new Date())
                    .append("createTime", new Date())
                    .append("last_updated", new Date())
                    .append("user_id", admin.getUserId())
                    .append("customId", admin.getCustomerId()));
            trackedRebalanceJobs.add(jobId);

            BizException ex = assertThrows(BizException.class, () -> taskService.start(taskId, admin));
            assertThat(ex.getErrorCode()).isEqualTo("task.rebalance.taskRebalancing");

            Document after = seed.findTaskDoc(taskId);
            assertThat(after.getLong("lastStartDate")).isEqualTo(presetLastStart);
            assertThat(after.get("attrs", Document.class).get(HeartbeatWatchdog.RECOVERY, Document.class).getString("state"))
                    .isEqualTo("REQUESTED");
        }
    }

    @Test
    @DisplayName("TM-03.2-05: startInternal 未知节点类型门控抛 Task.UnknownNodeType 且零持久化变更")
    void tm032_05_shouldRejectUnknownNodeTypeBeforePersistingStart() {
        long presetLastStart = 1_700_000_222_000L;
        String dagJson = JsonUtil.toJsonUseJackson(Map.of(
                "nodes", List.of(
                        Map.of("id", "src-1", "type", "table", "tableName", "orders"),
                        Map.of("id", "unk-b", "type", "future_z_node"),
                        Map.of("id", "unk-a", "type", "future_a_node")
                ),
                "edges", List.of()
        ));
        DAG parsedDag = DAG.build(JsonUtil.parseJsonUseJackson(dagJson, Dag.class));

        ObjectId taskId = seedTask(new Document()
                .append("name", seed.uniqueName("unknown-node"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", "initial_sync")
                .append("status", TaskDto.STATUS_EDIT)
                .append("lastStartDate", presetLastStart)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername()));

        TaskDto taskDto = taskService.findById(taskId, admin);
        taskDto.setDag(parsedDag);

        BizException ex = assertThrows(BizException.class, () -> taskService.start(taskDto, admin, "00"));
        assertThat(ex.getErrorCode()).isEqualTo("Task.UnknownNodeType");
        assertThat(ex.getArgs()).containsExactly("future_a_node, future_z_node");

        Document after = seed.findTaskDoc(taskId);
        assertThat(after.getLong("lastStartDate")).isEqualTo(presetLastStart);
        assertThat(after.getString("taskRecordId")).isNull();
    }

    @Test
    @DisplayName("TM-03.2-06: startInternal 视图 CDC（非 polling）抛 Task.ViewCdcNotSupported 与非法正则抛 Task.TableExpressionInvalid")
    void tm032_06_shouldRejectViewCdcAndInvalidTableExpressionInRealMongo() {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("pg-src"), "Postgres", "pdk-pg", Map.of(), admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("pg-tgt"), "Postgres", "pdk-pg", Map.of(), admin);

        ObjectId viewMetaId = new ObjectId();
        Date now = new Date();
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", viewMetaId)
                .append("original_name", "v_orders_summary")
                .append("name", "v_orders_summary")
                .append("meta_type", "view")
                .append("sourceType", "SOURCE")
                .append("qualified_name", "V_" + srcConn.toHexString() + "_v_orders_summary")
                .append("source", new Document("_id", srcConn.toHexString()))
                .append("is_deleted", false)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createTime", now)
                .append("last_updated", now));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, viewMetaId);

        long presetLastStart = 1_700_000_333_000L;
        ObjectId viewTaskId = seed.seedSyncTask(
                seed.uniqueName("view-cdc"),
                TaskDto.STATUS_EDIT,
                srcConn, "v_orders_summary",
                tgtConn, "v_orders_copy",
                admin);
        trackedTaskIds.add(viewTaskId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", viewTaskId),
                new Document("$set", new Document("lastStartDate", presetLastStart)));

        BizException viewEx = assertThrows(BizException.class, () -> taskService.start(viewTaskId, admin));
        assertThat(viewEx.getErrorCode()).isEqualTo("Task.ViewCdcNotSupported");
        assertThat(viewEx.getArgs()).containsExactly("v_orders_summary");
        assertThat(seed.findTaskDoc(viewTaskId).getLong("lastStartDate")).isEqualTo(presetLastStart);

        DatabaseNode badExprSrc = new DatabaseNode();
        badExprSrc.setId("src-expr");
        badExprSrc.setName("src-expr");
        badExprSrc.setConnectionId(srcConn.toHexString());
        badExprSrc.setMigrateTableSelectType("expression");
        badExprSrc.setTableExpression("[invalid-regex");
        DatabaseNode tgtNode = new DatabaseNode();
        tgtNode.setId("tgt-expr");
        tgtNode.setName("tgt-expr");
        tgtNode.setConnectionId(tgtConn.toHexString());
        TaskDto exprTask = new TaskDto();
        exprTask.setId(viewTaskId);
        exprTask.setName("bad-expr-task");
        exprTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        exprTask.setType("initial_sync+cdc");
        exprTask.setStatus(TaskDto.STATUS_EDIT);
        exprTask.setLastStartDate(presetLastStart);
        DAG exprDag = DAG.build(new Dag(
                List.of(new Edge("src-expr", "tgt-expr")),
                List.of(badExprSrc, tgtNode)));
        exprTask.setDag(exprDag);

        BizException exprEx = assertThrows(BizException.class, () -> taskService.start(exprTask, admin, "00"));
        assertThat(exprEx.getErrorCode()).isEqualTo("Task.TableExpressionInvalid");
        assertThat(exprTask.getLastStartDate()).isEqualTo(presetLastStart);
        assertThat(seed.findTaskDoc(viewTaskId).getLong("lastStartDate")).isEqualTo(presetLastStart);
    }

    @Test
    @DisplayName("TM-03.2-07: startInternal License 管道限额门控抛 Task.LicenseScheduleLimit，零持久化与零 TaskRecord")
    void tm032_07_shouldBlockStartOnLicensePipelineLimitWithoutSideEffects() {
        long presetLastStart = 1_700_000_444_000L;
        ObjectId taskId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, true, doc -> doc
                .append("lastStartDate", presetLastStart));

        try (TestLicenseHarness harness = TestLicenseHarness.attach(taskService).denyAll()) {
            BizException ex = assertThrows(BizException.class, () -> taskService.start(taskId, admin));
            assertThat(ex.getErrorCode()).isEqualTo("Task.LicenseScheduleLimit");
            assertThat(harness.checkCount()).isEqualTo(1);
        }

        Document after = seed.findTaskDoc(taskId);
        assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);
        assertThat(after.getLong("lastStartDate")).isEqualTo(presetLastStart);
        assertThat(after.getString("taskRecordId")).isNull();
        long records = mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                .countDocuments(new Document("taskId", taskId.toHexString()));
        assertThat(records).isZero();
    }

    @Test
    @DisplayName("TM-03.2-08: startInternal 轮换 lastStartDate、清理旧心跳恢复、transformed 超时抛 StartCheckModelFailed 与非 migrate/sync 跳过等待")
    void tm032_08_shouldRotateFencingTokenCancelRecoveryWaitTransformedAndSkipForNonMigrateSync() {
        seed.forceBuildProfile("DAAS");
        seed.upsertSetting("Job", "task.start.transformWaitSeconds", "2");
        String agentId = "it-worker-" + UUID.randomUUID().toString().substring(0, 8);
        seed.seedOnlineWorker(agentId, admin);

        long oldLastStart = System.currentTimeMillis() - 300_000L;
        ObjectId migrateId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, false, doc -> doc
                .append("shareCache", true)
                .append("lastStartDate", oldLastStart)
                .append("attrs", new Document()
                        .append(HeartbeatWatchdog.HEALTH, new Document("reportedAt", System.currentTimeMillis()))
                        .append(HeartbeatWatchdog.RECOVERY, new Document("state", "REQUESTED"))));

        TaskDto migrateDto = taskService.findById(migrateId, admin);
        BizException timeoutEx = assertThrows(BizException.class, () -> taskService.start(migrateDto, admin, "00"));
        assertThat(timeoutEx.getErrorCode()).isEqualTo("Task.StartCheckModelFailed");

        Document afterTimeout = seed.findTaskDoc(migrateId);
        assertThat(afterTimeout.getLong("lastStartDate")).isGreaterThan(oldLastStart);
        assertThat(afterTimeout.getString("taskRecordId")).isNotBlank();
        assertThat(afterTimeout.getDate("startTime")).isNotNull();
        Document attrs = afterTimeout.get("attrs", Document.class);
        assertThat(attrs.containsKey(HeartbeatWatchdog.HEALTH)).isFalse();
        assertThat(attrs.get(HeartbeatWatchdog.RECOVERY, Document.class).getString("state")).isEqualTo("CANCELLED");

        Object targetTaskService = AopTestUtils.getUltimateTargetObject(taskService);
        TaskScheduleService originalScheduler =
                (TaskScheduleService) ReflectionTestUtils.getField(targetTaskService, "taskScheduleService");
        AtomicInteger scheduledCount = new AtomicInteger(0);
        TaskScheduleService stubScheduler = mock(TaskScheduleService.class);
        doAnswer(inv -> {
            scheduledCount.incrementAndGet();
            return null;
        }).when(stubScheduler).scheduling(any(TaskDto.class), any(UserDetail.class), anyBoolean());
        ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", stubScheduler);
        try {
            ObjectId logCollectorId = seedTask(new Document()
                    .append("name", seed.uniqueName("lc-skip-transform"))
                    .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                    .append("type", "cdc")
                    .append("status", TaskDto.STATUS_WAIT_START)
                    .append("transformed", false)
                    .append("shareCache", true)
                    .append("dag", new Document("nodes", List.of()).append("edges", List.of()))
                    .append("user_id", admin.getUserId())
                    .append("customId", admin.getCustomerId())
                    .append("createUser", admin.getUsername()));

            TaskDto lcDto = taskService.findById(logCollectorId, admin);
            assertDoesNotThrow(() -> taskService.start(lcDto, admin, "00"));
            assertThat(scheduledCount.get()).isEqualTo(1);
            assertThat(seed.findTaskDoc(logCollectorId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        } finally {
            ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", originalScheduler);
        }
    }

    @Test
    @DisplayName("TM-03.2-09: TaskServiceImpl#run 并发双点锁与 CAS 仅 1 胜，并实测 Criteria.where(\"id\") 在真 Mongo 下自动映射 _id")
    void tm032_09_shouldAllowOnlyOneWinnerOnConcurrentRunAndVerifyWhereIdMappingInRealMongo() throws Exception {
        seed.forceBuildProfile("DAAS");
        ObjectId taskId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, true, doc -> doc
                .append("isEdit", true)
                .append("restartFlag", true)
                .append("functionRetryStatus", "retrying")
                .append("stopRetryTimes", 5));

        TaskDto snap1 = taskService.findById(taskId, admin);
        TaskDto snap2 = taskService.findById(taskId, admin);

        Object targetTaskService = AopTestUtils.getUltimateTargetObject(taskService);
        TaskScheduleService originalScheduler =
                (TaskScheduleService) ReflectionTestUtils.getField(targetTaskService, "taskScheduleService");
        AtomicInteger schedulingCalls = new AtomicInteger(0);
        TaskScheduleService countingScheduler = mock(TaskScheduleService.class);
        doAnswer(inv -> {
            schedulingCalls.incrementAndGet();
            return null;
        }).when(countingScheduler).scheduling(any(TaskDto.class), any(UserDetail.class), anyBoolean());
        ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", countingScheduler);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            Future<?> f1 = pool.submit(() -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                taskService.run(snap1, admin);
            });
            Future<?> f2 = pool.submit(() -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                taskService.run(snap2, admin);
            });
            f1.get(10, TimeUnit.SECONDS);
            f2.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", originalScheduler);
        }

        assertThat(schedulingCalls.get()).isEqualTo(1);
        Document after = seed.findTaskDoc(taskId);
        assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        // Spring Data MongoDB maps Entity.id (@Id @Field("_id")) to "_id" automatically when entityClass=TaskEntity.class,
        // so Criteria.where("id") in TaskServiceImpl:5587 actually matches and updates all four reset fields.
        assertThat(after.getBoolean("isEdit")).isFalse();
        assertThat(after.getBoolean("restartFlag")).isFalse();
        assertThat(after.containsKey("functionRetryStatus")).isFalse();
        assertThat(after.getInteger("stopRetryTimes")).isEqualTo(0);
    }

    @Test
    @DisplayName("TM-03.2-10: pause() 优雅停/强停分支、wait_run vs 运行态限速 epoch 释放与 stop/stopping+restart 短路")
    void tm032_10_shouldHandleGracefulForcePauseEpochReleaseAndRestartShortCircuit() {
        String agentId = "it-pause-agent-" + UUID.randomUUID().toString().substring(0, 8);
        registerCompatibleAgent(agentId);

        ObjectId runningGracefulId = seedBasicMigrateTask(TaskDto.STATUS_RUNNING, true, doc -> doc
                .append("agentId", agentId)
                .append("stopRetryTimes", 4)
                .append("taskIncrementDelay", 999L)
                .append("taskIncrementDelayThreshold", 500L));
        trackedThrottleTaskIds.add(runningGracefulId.toHexString());
        mongoTemplate.insert(TaskThrottlePolicyEntity.builder()
                .id(TaskThrottlePolicyEntity.buildTaskKey(admin.getCustomerId(), "migrate", runningGracefulId.toHexString()))
                .tenantId(admin.getCustomerId())
                .taskKind("migrate")
                .taskId(runningGracefulId.toHexString())
                .desiredVersion(1L)
                .currentRunEpoch(1L)
                .currentAgentId(agentId)
                .protectedRunActive(true)
                .lazyActivatedAt(System.currentTimeMillis())
                .lazyActivatedTargetVersion(1L)
                .appliedVersion(0L)
                .stopGateStatus(TaskThrottlePolicyEntity.STOP_GATE_NONE)
                .build());

        taskService.pause(runningGracefulId, admin, false);
        Document afterGraceful = seed.findTaskDoc(runningGracefulId);
        assertThat(afterGraceful.getString("status")).isEqualTo(TaskDto.STATUS_STOPPING);
        assertThat(afterGraceful.getInteger("stopRetryTimes")).isEqualTo(0);
        assertThat(afterGraceful.containsKey("taskIncrementDelay")).isFalse();
        assertThat(throttleGuardService.findPolicyByTaskId(runningGracefulId.toHexString()).isProtectedRunActive()).isFalse();
        assertThat(seed.findMessageQueueDocs(agentId)).anySatisfy(mq -> {
            Document data = mq.get("data", Document.class);
            assertThat(data.getString("taskId")).isEqualTo(runningGracefulId.toHexString());
            assertThat(data.getString("opType")).isEqualTo("stop");
            assertThat(data.getBoolean("force")).isFalse();
        });

        ObjectId waitRunForceId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_START, true, doc -> doc.append("agentId", agentId));
        trackedThrottleTaskIds.add(waitRunForceId.toHexString());
        throttlePolicyService.updatePolicy("migrate", waitRunForceId.toHexString(),
                TaskThrottlePolicyUpdateRequest.builder()
                        .expectedVersion(0L)
                        .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder().enabled(true).eventsPerSec(100L).build()))
                        .build(),
                admin);
        throttleGuardService.authorizeStartOrTakeover(taskService.findById(waitRunForceId, admin), agentId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", waitRunForceId),
                new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN)));
        taskService.pause(waitRunForceId, admin, true);
        assertThat(seed.findTaskDoc(waitRunForceId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
        assertThat(throttleGuardService.findPolicyByTaskId(waitRunForceId.toHexString()).isProtectedRunActive()).isFalse();

        String quietAgent = "it-quiet-agent-" + UUID.randomUUID().toString().substring(0, 8);
        for (String alreadyStopping : List.of(TaskDto.STATUS_STOP, TaskDto.STATUS_STOPPING)) {
            ObjectId id = seedBasicMigrateTask(alreadyStopping, true, doc -> doc.append("agentId", quietAgent));
            taskService.pause(id, admin, false, true);
            Document after = seed.findTaskDoc(id);
            assertThat(after.getString("status")).isEqualTo(alreadyStopping);
            assertThat(after.getBoolean("restartFlag")).isTrue();
            assertThat(after.getString("restartUserId")).isEqualTo(admin.getUserId());
        }
        assertThat(seed.findMessageQueueDocs(quietAgent)).isEmpty();
    }

    @Test
    @DisplayName("TM-03.2-11: POST /api/Task/running/{id} Fencing、字段清理与重复上报幂等")
    void tm032_11_shouldFenceAndCleanupAndStayIdempotentOnRunningCallback() throws Exception {
        ObjectId taskId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_RUN, true, doc -> doc
                .append("agentId", "agent-r1")
                .append("taskRecordId", "rec-r1")
                .append("scheduleDate", System.currentTimeMillis() - 1000L)
                .append("functionRetryStatus", "retrying")
                .append("taskRetryStartTime", 999999L));

        mockMvc.perform(asUser(post("/api/Task/running/{id}", taskId.toHexString())
                        .param("agentId", "agent-stale")
                        .param("taskRecordId", "rec-r1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(seed.findTaskDoc(taskId).getString("functionRetryStatus")).isEqualTo("retrying");

        mockMvc.perform(asUser(post("/api/Task/running/{id}", taskId.toHexString())
                        .param("agentId", "agent-r1")
                        .param("taskRecordId", "rec-r1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(taskId.toHexString()));

        Document runningDoc = seed.findTaskDoc(taskId);
        assertThat(runningDoc.getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(runningDoc.get("scheduleDate")).isNull();
        assertThat(runningDoc.getString("functionRetryStatus")).isEqualTo(TaskDto.RETRY_STATUS_NONE);
        assertThat(runningDoc.get("taskRetryStartTime")).isEqualTo(0);

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("functionRetryStatus", "retrying").append("taskRetryStartTime", 777)));
        mockMvc.perform(asUser(post("/api/Task/running/{id}", taskId.toHexString())
                        .param("agentId", "agent-r1")
                        .param("taskRecordId", "rec-r1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(taskId.toHexString()));
        Document repeatedDoc = seed.findTaskDoc(taskId);
        assertThat(repeatedDoc.getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(repeatedDoc.getString("functionRetryStatus")).isEqualTo(TaskDto.RETRY_STATUS_NONE);
        assertThat(repeatedDoc.get("taskRetryStartTime")).isEqualTo(0);
    }

    @Test
    @DisplayName("TM-03.2-12: POST /api/Task/runError/{id} 与 complete/{id} Fencing 及合并表重建状态副作用")
    void tm032_12_shouldFenceRunErrorAndCompleteAndUpdateMergeTableRebuildStatus() throws Exception {
        ObjectId mergeTaskId = seedMergeTableRunningTask("agent-m1", "rec-m1");

        mockMvc.perform(asUser(post("/api/Task/runError/{id}", mergeTaskId.toHexString())
                        .param("agentId", "agent-old")
                        .param("taskRecordId", "rec-m1")
                        .param("errMsg", "stale error")
                        .param("errStack", "stale stack"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(mergeTaskId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        mockMvc.perform(asUser(post("/api/Task/runError/{id}", mergeTaskId.toHexString())
                        .param("agentId", "agent-m1")
                        .param("taskRecordId", "rec-m1")
                        .param("errMsg", "boom-error")
                        .param("errStack", "java.lang.RuntimeException: boom"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(mergeTaskId.toHexString()));

        Document erroredDoc = seed.findTaskDoc(mergeTaskId);
        assertThat(erroredDoc.getString("status")).isEqualTo(TaskDto.STATUS_ERROR);
        assertThat(erroredDoc.containsKey("errMsg")).isFalse();
        assertThat(erroredDoc.containsKey("errStack")).isFalse();
        TaskDto reloadedMergeTask = taskService.findById(mergeTaskId, admin);
        MergeTableNode mergeNode = (MergeTableNode) reloadedMergeTask.getDag().getNodes().stream()
                .filter(n -> n instanceof MergeTableNode)
                .findFirst()
                .orElseThrow();
        assertThat(mergeNode.getMergeProperties().get(0).getCacheRebuildStatus())
                .isEqualTo(com.tapdata.tm.commons.task.dto.CacheRebuildStatus.ERROR);

        ObjectId completeId = seedBasicMigrateTask(TaskDto.STATUS_RUNNING, true, doc -> doc
                .append("agentId", "agent-c1")
                .append("taskRecordId", "rec-c1"));
        mockMvc.perform(asUser(post("/api/Task/complete/{id}", completeId.toHexString())
                        .param("agentId", "agent-c1")
                        .param("taskRecordId", "rec-old"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(completeId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        mockMvc.perform(asUser(post("/api/Task/complete/{id}", completeId.toHexString())
                        .param("agentId", "agent-c1")
                        .param("taskRecordId", "rec-c1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(completeId.toHexString()));
        Document completedDoc = seed.findTaskDoc(completeId);
        assertThat(completedDoc.getString("status")).isEqualTo(TaskDto.STATUS_COMPLETE);
        assertThat(completedDoc.getDate("stopTime")).isNotNull();
        assertThat(completedDoc.getDate("finishTime")).isNotNull();
    }

    @Test
    @DisplayName("TM-03.2-13: POST /api/Task/stopped/{id} Fencing、deleting 忽略、字段清理与自动拉起投影缺陷锁证")
    void tm032_13_shouldFenceStoppedCleanupFieldsIgnoreDeletingAndExposeAutoRestartProjectionDefect() throws Exception {
        ObjectId stoppingId = seedBasicMigrateTask(TaskDto.STATUS_STOPPING, true, doc -> doc
                .append("agentId", "agent-s1")
                .append("taskRecordId", "rec-s1")
                .append("stopRetryTimes", 6)
                .append("stopedDate", System.currentTimeMillis() - 3_000L)
                .append("taskIncrementDelay", 1200L)
                .append("taskIncrementDelayThreshold", 500L)
                .append("functionRetryStatus", "retrying"));

        mockMvc.perform(asUser(post("/api/Task/stopped/{id}", stoppingId.toHexString())
                        .param("agentId", "agent-stale")
                        .param("taskRecordId", "rec-s1"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(stoppingId).getString("status")).isEqualTo(TaskDto.STATUS_STOPPING);

        Object targetTaskService = AopTestUtils.getUltimateTargetObject(taskService);
        LogCollectorService originalLogCollector =
                (LogCollectorService) ReflectionTestUtils.getField(targetTaskService, "logCollectorService");
        List<ObjectId> endedHeartbeatTaskIds = new ArrayList<>();
        LogCollectorService spyLogCollector = mock(LogCollectorService.class);
        doAnswer(inv -> {
            TaskDto dtoArg = inv.getArgument(1);
            if (dtoArg != null) {
                endedHeartbeatTaskIds.add(dtoArg.getId());
            }
            return null;
        }).when(spyLogCollector).endConnHeartbeat(any(UserDetail.class), any(TaskDto.class));
        ReflectionTestUtils.setField(targetTaskService, "logCollectorService", spyLogCollector);
        try {
            mockMvc.perform(asUser(post("/api/Task/stopped/{id}", stoppingId.toHexString())
                            .param("agentId", "agent-s1")
                            .param("taskRecordId", "rec-s1"), admin))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.successIds[0]").value(stoppingId.toHexString()));
        } finally {
            ReflectionTestUtils.setField(targetTaskService, "logCollectorService", originalLogCollector);
        }

        assertThat(endedHeartbeatTaskIds).containsExactly(stoppingId);

        Document stoppedDoc = seed.findTaskDoc(stoppingId);
        assertThat(stoppedDoc.getString("status")).isEqualTo(TaskDto.STATUS_STOP);
        assertThat(stoppedDoc.getInteger("stopRetryTimes")).isEqualTo(0);
        assertThat(stoppedDoc.containsKey("stopedDate")).isFalse();
        assertThat(stoppedDoc.containsKey("taskIncrementDelay")).isFalse();
        assertThat(stoppedDoc.containsKey("taskIncrementDelayThreshold")).isFalse();
        assertThat(stoppedDoc.containsKey("functionRetryStatus")).isFalse();

        for (String delState : List.of(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)) {
            ObjectId delId = seedBasicMigrateTask(delState, true, doc -> doc
                    .append("agentId", "agent-s1")
                    .append("taskRecordId", "rec-del"));
            mockMvc.perform(asUser(post("/api/Task/stopped/{id}", delId.toHexString())
                            .param("agentId", "agent-s1")
                            .param("taskRecordId", "rec-del"), admin))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.successIds[0]").value(delId.toHexString()));
            assertThat(seed.findTaskDoc(delId).getString("status")).isEqualTo(delState);
        }

        seed.forceBuildProfile("DAAS");
        seed.seedOnlineWorker("agent-auto-restart", admin);
        long oldLastStart = System.currentTimeMillis() - 60_000L;
        ObjectId restartId = seedBasicMigrateTask(TaskDto.STATUS_STOPPING, true, doc -> doc
                .append("shareCache", true)
                .append("agentId", "agent-auto-restart")
                .append("taskRecordId", "rec-restart")
                .append("lastStartDate", oldLastStart)
                .append("restartFlag", true));

        mockMvc.perform(asUser(post("/api/Task/stopped/{id}", restartId.toHexString())
                        .param("agentId", "agent-auto-restart")
                        .param("taskRecordId", "rec-restart"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(restartId.toHexString()));

        Document afterStopped = seed.findTaskDoc(restartId);
        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#14/TM-DEF-31",
                "TaskServiceImpl#stoppedInternal(L5952) 将 taskDto.getRestartFlag() 笔误写为废弃字段 getResetFlag() 导致自动拉起死代码",
                AssertionError.class,
                err -> err instanceof MultipleFailuresError mfe
                        && mfe.getFailures().size() == 2
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null
                                && f.getMessage().contains("auto-restart status")
                                && f.getMessage().contains("\"stop\""))
                        && mfe.getFailures().stream().anyMatch(f -> f.getMessage() != null
                                && f.getMessage().contains("auto-restart lastStartDate")),
                () -> assertAll(
                        () -> assertThat(afterStopped.getString("status"))
                                .as("auto-restart status must enter scheduling/wait_run/running")
                                .isIn(TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN, TaskDto.STATUS_RUNNING),
                        () -> assertThat(afterStopped.getLong("lastStartDate"))
                                .as("auto-restart lastStartDate must advance past oldLastStart")
                                .isGreaterThan(oldLastStart)
                )
        );
    }

    @Test
    @DisplayName("TM-03.2-14: isValidTaskStatusReporter 缺参兼容、DB taskRecordId 为空放行与单边失配拦截")
    void tm032_14_shouldHonorLegacyEmptyReporterCompatibilityAndMismatchBlocking() throws Exception {
        // 1. Both reportAgentId and reportTaskRecordId absent -> legacy compatibility allows transition
        ObjectId legacyId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_RUN, true, doc -> doc
                .append("agentId", "agent-legacy")
                .append("taskRecordId", "rec-legacy")
                .append("scheduleDate", System.currentTimeMillis() - 1000L));
        mockMvc.perform(asUser(post("/api/Task/running/{id}", legacyId.toHexString()), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(legacyId.toHexString()));
        assertThat(seed.findTaskDoc(legacyId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        // 2. DB task.taskRecordId blank -> non-empty reportTaskRecordId still passes when agentId matches
        ObjectId blankRecId = seedBasicMigrateTask(TaskDto.STATUS_WAIT_RUN, true, doc -> doc
                .append("agentId", "agent-blank-rec")
                .append("scheduleDate", System.currentTimeMillis() - 1000L));
        mockMvc.perform(asUser(post("/api/Task/running/{id}", blankRecId.toHexString())
                        .param("agentId", "agent-blank-rec")
                        .param("taskRecordId", "any-record-id"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds[0]").value(blankRecId.toHexString()));
        assertThat(seed.findTaskDoc(blankRecId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        // 3. Only reportAgentId provided and mismatched -> rejected
        ObjectId mismatchAgentId = seedBasicMigrateTask(TaskDto.STATUS_RUNNING, true, doc -> doc
                .append("agentId", "agent-expected")
                .append("taskRecordId", "rec-expected"));
        mockMvc.perform(asUser(post("/api/Task/complete/{id}", mismatchAgentId.toHexString())
                        .param("agentId", "agent-wrong"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(mismatchAgentId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);

        // 4. Both DB and reported taskRecordId non-empty and mismatched (even if reportAgentId blank) -> rejected
        mockMvc.perform(asUser(post("/api/Task/complete/{id}", mismatchAgentId.toHexString())
                        .param("taskRecordId", "rec-wrong"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.successIds").isEmpty());
        assertThat(seed.findTaskDoc(mismatchAgentId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
    }

    private ObjectId seedBasicMigrateTask(String status, boolean transformed, java.util.function.Consumer<Document> customizer) {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "pdk-mysql", Map.of(), admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "pdk-mysql", Map.of(), admin);
        ObjectId taskId = seed.seedMigrateTask(
                seed.uniqueName("tm032-" + status), status, srcConn, tgtConn, List.of("orders"), admin);
        trackedTaskIds.add(taskId);
        Document patch = new Document("transformed", transformed);
        if (customizer != null) {
            customizer.accept(patch);
        }
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", patch));
        return taskId;
    }

    private ObjectId seedMergeTableRunningTask(String agentId, String taskRecordId) {
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("m-src"), "Mysql", "pdk-mysql", Map.of(), admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("m-tgt"), "Mysql", "pdk-mysql", Map.of(), admin);

        Document srcNode = new Document("id", "src-m1")
                .append("type", "table")
                .append("name", "orders")
                .append("connectionId", srcConn.toHexString())
                .append("databaseType", "Mysql")
                .append("tableName", "orders");
        Document mergeProp = new Document("id", "src-m1")
                .append("tableName", "orders")
                .append("mergeType", MergeTableProperties.MergeType.updateOrInsert.name())
                .append("cacheRebuildStatus", "RUNNING");
        Document mergeNode = new Document("id", "merge-1")
                .append("type", "merge_table_processor")
                .append("name", "merge-node")
                .append("mergeProperties", List.of(mergeProp));
        Document tgtNode = new Document("id", "tgt-m1")
                .append("type", "table")
                .append("name", "orders_merged")
                .append("connectionId", tgtConn.toHexString())
                .append("databaseType", "Mysql")
                .append("tableName", "orders_merged");
        Document dag = new Document("nodes", List.of(srcNode, mergeNode, tgtNode))
                .append("edges", List.of(
                        new Document("source", "src-m1").append("target", "merge-1"),
                        new Document("source", "merge-1").append("target", "tgt-m1")));

        return seedTask(new Document()
                .append("name", seed.uniqueName("merge-err"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", "initial_sync+cdc")
                .append("status", TaskDto.STATUS_RUNNING)
                .append("agentId", agentId)
                .append("taskRecordId", taskRecordId)
                .append("transformed", true)
                .append("dag", dag)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername()));
    }

    private ObjectId seedTask(Document doc) {
        ObjectId id = seed.seedTask(doc);
        trackedTaskIds.add(id);
        return id;
    }

    private void registerCompatibleAgent(String agentId) {
        KeyPair kp = AgentThrottleSignature.generateKeyPair();
        String pub = AgentThrottleSignature.encodePublicKey(kp.getPublic());
        long now = System.currentTimeMillis();
        throttleGuardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(now)
                .publicKey(pub)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, now, pub)))
                .build());
        trackedAgentIds.add(agentId);
    }
}
