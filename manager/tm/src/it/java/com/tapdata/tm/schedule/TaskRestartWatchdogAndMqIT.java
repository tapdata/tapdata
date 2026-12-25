package com.tapdata.tm.schedule;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatRecoveryProtocol;
import com.tapdata.tm.commons.task.heartbeat.HeartbeatWatchdog;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.commons.websocket.ReturnCallback;
import com.tapdata.tm.commons.websocket.v1.MessageInfoV1;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalClusterClient;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.ws.endpoint.WebSocketClusterServer;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import com.tapdata.tm.ws.enums.MessageType;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Proxy;
import java.security.KeyPair;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

@Tag("tm-l2")
class TaskRestartWatchdogAndMqIT extends AbstractTmIntegrationTest {

    private static final String COLL_THROTTLE_POLICY = "TaskThrottlePolicy";
    private static final String COLL_THROTTLE_CAP = "AgentThrottleCapability";
    private static final String COLL_THROTTLE_LOG = "TaskThrottleChangeLog";
    private static final String COLL_MONITORING_LOGS = "monitoringLogs";

    @Autowired
    private TaskRestartSchedule taskRestartSchedule;

    @Autowired
    private TaskHeartbeatWatchdogSchedule watchdogSchedule;

    @Autowired
    private MessageQueueWatch messageQueueWatch;

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskThrottlePolicyService throttlePolicyService;

    @Autowired
    private TaskThrottleExecutionGuardService throttleGuardService;

    private UserDetail admin;
    private String suffix;
    private String originalThreadName;
    private final List<ObjectId> trackedTaskIds = new ArrayList<>();
    private final List<String> trackedThrottleAgents = new ArrayList<>();
    private final List<ObjectId> trackedMqIds = new ArrayList<>();

    @BeforeEach
    void setUpBase() {
        originalThreadName = Thread.currentThread().getName();
        seed.forceBuildProfile("DAAS");
        seed.clearScheduleLock("restartTask_lock");
        seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
        seed.clearScheduleLock("schedulingTask_lock");
        seed.clearScheduleLock("retrySchedulingFailedTask_lock");
        seed.clearScheduleLock("taskHeartbeatWatchdog");
        suffix = UUID.randomUUID().toString().substring(0, 8);
        admin = seed.seedAdminUser("it-tm035-" + suffix);
        trackedTaskIds.clear();
        trackedThrottleAgents.clear();
        trackedMqIds.clear();
    }

    @AfterEach
    void cleanExtra() {
        try {
            messageQueueWatch.setClock(Clock.systemUTC());
            resetRestartScheduleWarnThrottleCaches();
            for (ObjectId tid : trackedTaskIds) {
                mongoTemplate.getCollection(COLL_MONITORING_LOGS).deleteMany(new Document("taskId", tid.toHexString()));
                mongoTemplate.getCollection(COLL_THROTTLE_POLICY).deleteMany(new Document("taskId", tid.toHexString()));
                mongoTemplate.getCollection(COLL_THROTTLE_LOG).deleteMany(new Document("taskId", tid.toHexString()));
            }
            for (String aid : trackedThrottleAgents) {
                mongoTemplate.getCollection(COLL_THROTTLE_CAP).deleteOne(new Document("_id", aid));
            }
            for (ObjectId mqId : trackedMqIds) {
                mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteOne(new Document("_id", mqId));
            }
        } finally {
            if (originalThreadName != null) {
                Thread.currentThread().setName(originalThreadName);
            }
        }
    }

    @Test
    @DisplayName("TM-02-15: 引擎上线连入 /ws/agent 后自动重派发停靠 scheduling 任务并推送 WS start")
    void tm02_15_shouldRedispatchSchedulingTaskAndPushWsStartOnEngineOnline() throws Exception {
        String agentId = "it-0215-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        ObjectId taskId = seedSimpleTask("0215-online", TaskDto.STATUS_SCHEDULING, agentId, 0L);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            awaitUntil(Duration.ofSeconds(15), () -> {
                Document doc = seed.findTaskDoc(taskId);
                return doc != null && TaskDto.STATUS_WAIT_RUN.equals(doc.getString("status"))
                        && agentId.equals(doc.getString("agentId"));
            }, "引擎上线后 scheduling 任务应转为 wait_run 并归属 " + agentId);

            String msg = engine.awaitMessage(
                    m -> m.contains(taskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
            assertThat(msg).contains(taskId.toHexString()).contains("start");
        }
    }

    @Test
    @DisplayName("TM-02-16: stopping 超 30s 重发 7 次至 stopRetryTimes=7，第 8 次经 OVERTIME 收敛为 stop")
    void tm02_16_shouldResendStoppingSevenTimesAndTransitionOvertimeOnEighthScan() throws Exception {
        String agentId = "it-0216-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        ObjectId taskId = seedSimpleTask("0216-stop", TaskDto.STATUS_STOPPING, agentId, 0L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("stopRetryTimes", 0)));
        seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", Duration.ofSeconds(40));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            for (int i = 1; i <= 7; i++) {
                seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", Duration.ofSeconds(40));
                taskRestartSchedule.stoppingTask();
                Document doc = seed.findTaskDoc(taskId);
                assertThat(doc.getString("status")).isEqualTo(TaskDto.STATUS_STOPPING);
                assertThat(doc.getInteger("stopRetryTimes")).isEqualTo(i);
            }
            String taskHex = taskId.toHexString();
            awaitUntil(Duration.ofSeconds(10),
                    () -> engine.receivedMessages().stream().filter(m -> m.contains(taskHex) && m.contains("stop")).count() >= 7,
                    "stopping 重试 7 次均应向引擎推送 stop 指令");

            seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", Duration.ofSeconds(40));
            taskRestartSchedule.stoppingTask();
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                    () -> mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                            .countDocuments(new Document("taskId", taskHex).append("level", "WARN")) > 0,
                    "第 8 次 OVERTIME 应落 WARN 建议强停日志");
        }
    }

    @Test
    @DisplayName("TM-02-17: wait_run 超 JOB_HEART_TIMEOUT(>=25s) 经 OVERTIME 重调并释放未启动限速 epoch")
    void tm02_17_shouldRescheduleWaitRunOvertimeAndReleaseUnstartedThrottleEpoch() throws Exception {
        seed.upsertSetting("Job", "jobHeartTimeout", "25000");
        String agentId = "it-0217-eng-" + suffix;
        registerThrottleCapableAgent(agentId);
        ObjectId taskId = seedSimpleTask("0217-wrun", TaskDto.STATUS_SCHEDULING, agentId, 0L);
        enableThrottlePolicy(taskId.toHexString());

        TaskThrottleExecutionGuardService.AuthorizationDecision authDecision =
                throttleGuardService.authorizeStartOrTakeover(taskService.findById(taskId, admin), agentId);
        assertThat(authDecision.allowed()).isTrue();
        long initialEpoch = authDecision.runEpoch();
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("status", TaskDto.STATUS_WAIT_RUN)
                        .append("attrs.throttleRunEpoch", initialEpoch)
                        .append("attrs.throttleProtected", true)));
        seed.backdateField(TmTestData.COLL_TASK, taskId, "scheduledTime", Duration.ofSeconds(35));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            taskRestartSchedule.waitRunTask();

            Document after = seed.findTaskDoc(taskId);
            assertThat(after.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            Document attrs = after.get("attrs", Document.class);
            assertThat(attrs).isNotNull();
            assertThat(attrs.getLong("throttleRunEpoch")).isGreaterThan(initialEpoch);
            engine.awaitMessage(m -> m.contains(taskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
        }
    }

    @Test
    @DisplayName("TM-02-18: scheduling_failed 超 60s 非云自动重试调度，含 UnknownNode 直接转 error 防死循环")
    void tm02_18_shouldAutoRetrySchedulingFailedAfter60sAndMoveUnknownNodeToError() throws Exception {
        String agentId = "it-0218-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);

        ObjectId normalFailedId = seedSimpleTask("0218-ok", TaskDto.STATUS_SCHEDULE_FAILED, agentId, 0L);
        ObjectId unknownFailedId = seedUnknownNodeTask("0218-unk", TaskDto.STATUS_SCHEDULE_FAILED);
        seed.backdateField(TmTestData.COLL_TASK, normalFailedId, "last_updated", Duration.ofSeconds(75));
        seed.backdateField(TmTestData.COLL_TASK, unknownFailedId, "last_updated", Duration.ofSeconds(75));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            taskRestartSchedule.retrySchedulingFailedTask();

            assertThat(seed.findTaskDoc(normalFailedId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(normalFailedId).getString("agentId")).isEqualTo(agentId);
            engine.awaitMessage(m -> m.contains(normalFailedId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));

            assertThat(seed.findTaskDoc(unknownFailedId).getString("status")).isEqualTo(TaskDto.STATUS_ERROR);
            assertThat(engine.receivedMessages().stream().noneMatch(m -> m.contains(unknownFailedId.toHexString()))).isTrue();
        }
    }

    @Test
    @DisplayName("TM-02-19: 运行中任务心跳超时故障转移至备机，新鲜心跳任务受 isTaskActiveOnAgent 保护严防双跑")
    void tm02_19_shouldFailoverStaleHeartbeatTaskAndProtectFreshPingTaskFromDoubleRun() throws Exception {
        String deadEngine = "it-0219-dead-" + suffix;
        String liveEngine = "it-0219-live-" + suffix;
        seed.seedOfflineWorker(deadEngine, admin, System.currentTimeMillis() - 180_000L);
        seed.seedOnlineWorker(liveEngine, admin);

        try (MinimalEngineClient standby = MinimalEngineClient.connect(localPort, liveEngine, admin.getExternalUserId())) {
            ObjectId staleTaskId = seedSimpleTask("0219-stale", TaskDto.STATUS_RUNNING, deadEngine,
                    System.currentTimeMillis() - 600_000L);
            ObjectId freshTaskId = seedSimpleTask("0219-fresh", TaskDto.STATUS_RUNNING, deadEngine,
                    System.currentTimeMillis());

            seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
            taskRestartSchedule.engineRestartNeedStartTask();

            assertThat(seed.findTaskDoc(staleTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(staleTaskId).getString("agentId")).isEqualTo(liveEngine);
            standby.awaitMessage(m -> m.contains(staleTaskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));

            Document freshDoc = seed.findTaskDoc(freshTaskId);
            assertThat(freshDoc.getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(freshDoc.getString("agentId")).isEqualTo(deadEngine);
        }
    }

    @Test
    @DisplayName("TM-02-20: Watchdog 保护期（STOPPING/BLOCKED/活跃健康）拒绝盲切，失联残留 recovery 经 CAS 取消")
    void tm02_20_shouldBlockFailoverDuringWatchdogProtectionAndCasCancelOrphanRecovery() {
        String deadEngine = "it-0220-dead-" + suffix;
        String liveEngine = "it-0220-live-" + suffix;
        seed.seedOfflineWorker(deadEngine, admin, System.currentTimeMillis() - 180_000L);
        seed.seedOnlineWorker(liveEngine, admin);
        long stalePing = System.currentTimeMillis() - 600_000L;

        ObjectId stoppingRecId = seedWatchdogTask("0220-stopping", deadEngine, stalePing,
                "STOPPING", System.currentTimeMillis() - 600_000L);
        ObjectId blockedRecId = seedWatchdogTask("0220-blocked", deadEngine, stalePing,
                "BLOCKED", System.currentTimeMillis() - 600_000L);
        ObjectId orphanRecId = seedWatchdogTask("0220-orphan", deadEngine, stalePing,
                "REQUESTED", System.currentTimeMillis() - 600_000L);

        taskRestartSchedule.engineRestartNeedStartTask();

        assertThat(seed.findTaskDoc(stoppingRecId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(seed.findTaskDoc(stoppingRecId).getString("agentId")).isEqualTo(deadEngine);
        assertThat(seed.findTaskDoc(blockedRecId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(seed.findTaskDoc(blockedRecId).getString("agentId")).isEqualTo(deadEngine);

        Document orphanDoc = seed.findTaskDoc(orphanRecId);
        assertThat(orphanDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(orphanDoc.getString("agentId")).isEqualTo(liveEngine);
        Document orphanAttrs = orphanDoc.get("attrs", Document.class);
        assertThat(orphanAttrs.get(HeartbeatWatchdog.HEALTH)).isNull();
        assertThat(((Document) orphanAttrs.get(HeartbeatWatchdog.RECOVERY)).getString("state")).isEqualTo("CANCELLED");
    }

    @Test
    @DisplayName("TM-03.5-01: HeartbeatRecoveryProtocol 同 agentId 新 lastStartDate 轮次 CAS 拒旧")
    void tm035_01_shouldRejectHeartbeatRecoveryCasWhenLastStartDateRotated() {
        String agentId = "it-0351-eng-" + suffix;
        long oldRunStart = 1_700_000_000_000L;
        long newRunStart = 1_700_000_060_000L;
        ObjectId taskId = seedSimpleTask("0351-cas", TaskDto.STATUS_RUNNING, agentId, System.currentTimeMillis());
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("taskRecordId", "rec-0351")
                        .append("lastStartDate", newRunStart)
                        .append("attrs.heartbeatRecovery", new Document("id", "r1").append("state", "REQUESTED"))));

        TaskDto oldRunDto = new TaskDto();
        oldRunDto.setId(taskId);
        oldRunDto.setAgentId(agentId);
        oldRunDto.setTaskRecordId("rec-0351");
        oldRunDto.setLastStartDate(oldRunStart);

        Map<String, Object> prev = Map.of("id", "r1", "state", "REQUESTED");
        Map<String, Object> next = Map.of("id", "r1", "state", "CANCELLED");
        UpdateResult res = taskService.update(HeartbeatRecoveryProtocol.compare(oldRunDto, prev),
                HeartbeatRecoveryProtocol.write(next));

        assertThat(res.getModifiedCount()).isZero();
        Document persistedRec = seed.findTaskDoc(taskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY, Document.class);
        assertThat(persistedRec.getString("state")).isEqualTo("REQUESTED");
        assertThat(persistedRec.getString("id")).isEqualTo("r1");
    }

    @Test
    @DisplayName("TM-03.5-02: HeartbeatRecoveryProtocol 同轮次新 recovery.id 或新 state CAS 拒旧")
    void tm035_02_shouldRejectHeartbeatRecoveryCasWhenRecoveryIdOrStateAdvanced() {
        String agentId = "it-0352-eng-" + suffix;
        long runStart = 1_700_000_100_000L;
        ObjectId taskId = seedSimpleTask("0352-cas", TaskDto.STATUS_RUNNING, agentId, System.currentTimeMillis());
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("taskRecordId", "rec-0352")
                        .append("lastStartDate", runStart)
                        .append("attrs.heartbeatRecovery", new Document("id", "r2").append("state", "VERIFYING"))));

        TaskDto dto = new TaskDto();
        dto.setId(taskId);
        dto.setAgentId(agentId);
        dto.setTaskRecordId("rec-0352");
        dto.setLastStartDate(runStart);

        UpdateResult staleIdRes = taskService.update(
                HeartbeatRecoveryProtocol.compare(dto, Map.of("id", "r1", "state", "VERIFYING")),
                HeartbeatRecoveryProtocol.write(Map.of("id", "r1", "state", "CANCELLED")));
        assertThat(staleIdRes.getModifiedCount()).isZero();

        UpdateResult staleStateRes = taskService.update(
                HeartbeatRecoveryProtocol.compare(dto, Map.of("id", "r2", "state", "REQUESTED")),
                HeartbeatRecoveryProtocol.write(Map.of("id", "r2", "state", "CANCELLED")));
        assertThat(staleStateRes.getModifiedCount()).isZero();

        Document persistedRec = seed.findTaskDoc(taskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY, Document.class);
        assertThat(persistedRec.getString("id")).isEqualTo("r2");
        assertThat(persistedRec.getString("state")).isEqualTo("VERIFYING");
    }

    @Test
    @DisplayName("TM-03.5-03: HeartbeatRecoveryProtocol 嵌套文档字段序变化下点路径 CAS 准确命中")
    void tm035_03_shouldMatchHeartbeatRecoveryCasRegardlessOfNestedFieldOrder() {
        String agentId = "it-0353-eng-" + suffix;
        long runStart = 1_700_000_200_000L;
        ObjectId taskId = seedSimpleTask("0353-order", TaskDto.STATUS_RUNNING, agentId, System.currentTimeMillis());
        Document storedOrder = new Document("state", "REQUESTED")
                .append("id", "r1")
                .append("origin", "TM");
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("taskRecordId", "rec-0353")
                        .append("lastStartDate", runStart)
                        .append("attrs.heartbeatRecovery", storedOrder)));

        TaskDto dto = new TaskDto();
        dto.setId(taskId);
        dto.setAgentId(agentId);
        dto.setTaskRecordId("rec-0353");
        dto.setLastStartDate(runStart);

        Map<String, Object> differentOrder = new LinkedHashMap<>();
        differentOrder.put("origin", "TM");
        differentOrder.put("id", "r1");
        differentOrder.put("state", "REQUESTED");

        Map<String, Object> next = new LinkedHashMap<>(differentOrder);
        next.put("state", "STOPPING");

        UpdateResult res = taskService.update(
                HeartbeatRecoveryProtocol.compare(dto, differentOrder),
                HeartbeatRecoveryProtocol.write(next));
        assertThat(res.getModifiedCount()).isEqualTo(1L);
        assertThat(seed.findTaskDoc(taskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY, Document.class).getString("state")).isEqualTo("STOPPING");
    }

    @Test
    @DisplayName("TM-03.5-04: restartTask 定时拉起 restartFlag=true && status=stop 任务与单任务异常故障隔离")
    void tm035_04_shouldRestartFlaggedStoppedTasksWithPerTaskFaultIsolation() throws Exception {
        String agentId = "it-0354-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);

        ObjectId brokenTaskId = seedSimpleTask("0354-bad", TaskDto.STATUS_STOP, agentId, 0L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", brokenTaskId),
                new Document("$set", new Document("restartFlag", true).append("restartUserId", "invalid-oid")));

        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);
        ObjectId goodTaskId = seed.seedMigrateTask(
                seed.uniqueName("0354-good"), TaskDto.STATUS_STOP, srcConn, tgtConn, List.of("orders"), admin);
        trackedTaskIds.add(goodTaskId);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", goodTaskId),
                new Document("$set", new Document("agentId", agentId)
                        .append("restartFlag", true)
                        .append("restartUserId", admin.getUserId())));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            seed.clearScheduleLock("restartTask_lock");
            taskRestartSchedule.restartTask();

            assertThat(seed.findTaskDoc(brokenTaskId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
            assertThat(seed.findTaskDoc(goodTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            engine.awaitMessage(m -> m.contains(goodTaskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
        }
    }

    @Test
    @DisplayName("TM-03.5-05: schedulingTask 非云超 30s 重派与 TASK_ACTIVE_PING_WINDOW_MS=15s 新鲜心跳防误派")
    void tm035_05_shouldRedispatchStaleSchedulingTaskAndSkipFreshPingWithin15s() throws Exception {
        String agentId = "it-0355-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            // 先完成 WS 建连并静默度过初始自动重派，再播种待测 scheduling 任务，确保由手动 schedulingTask() 真正赢得 CAS
            awaitEngineOnlineRedispatchIdle(agentId);

            ObjectId staleSchedId = seedSimpleTask("0355-stale", TaskDto.STATUS_SCHEDULING, agentId,
                    System.currentTimeMillis() - 60_000L);
            ObjectId freshSchedId = seedSimpleTask("0355-fresh", TaskDto.STATUS_SCHEDULING, agentId,
                    System.currentTimeMillis() - 3_000L);
            seed.backdateField(TmTestData.COLL_TASK, staleSchedId, "schedulingTime", Duration.ofSeconds(45));
            seed.backdateField(TmTestData.COLL_TASK, freshSchedId, "schedulingTime", Duration.ofSeconds(45));

            taskRestartSchedule.schedulingTask();

            assertThat(seed.findTaskDoc(staleSchedId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            engine.awaitMessage(m -> m.contains(staleSchedId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));

            assertThat(seed.findTaskDoc(freshSchedId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
            assertThat(engine.receivedMessages().stream().noneMatch(m -> m.contains(freshSchedId.toHexString()))).isTrue();
        }
    }

    @Test
    @DisplayName("TM-03.5-06: schedulingTask 云版分支（未超 heartExpire 重派、超期转 SCHEDULE_FAILED、离线跳过）")
    void tm035_06_shouldHandleCloudSchedulingTaskWithinExpireOverExpireAndOfflineBranches() throws Exception {
        seed.forceBuildProfile("CLOUD");
        seed.upsertSetting("Job", "jobHeartTimeout", "60000");
        String onlineAgent = "it-0356-on-" + suffix;
        String offlineAgent = "it-0356-off-" + suffix;
        seed.seedOnlineWorker(onlineAgent, admin);
        seed.seedOfflineWorker(offlineAgent, admin, System.currentTimeMillis() - 60_000L);

        ObjectId withinExpireId = seedSimpleTask("0356-within", TaskDto.STATUS_SCHEDULING, onlineAgent, 0L);
        ObjectId overExpireId = seedSimpleTask("0356-over", TaskDto.STATUS_SCHEDULING, onlineAgent, 0L);
        ObjectId offlineId = seedSimpleTask("0356-off", TaskDto.STATUS_SCHEDULING, offlineAgent, 0L);

        seed.backdateField(TmTestData.COLL_TASK, withinExpireId, "schedulingTime", Duration.ofSeconds(40));
        seed.backdateField(TmTestData.COLL_TASK, overExpireId, "schedulingTime", Duration.ofSeconds(90));
        seed.backdateField(TmTestData.COLL_TASK, offlineId, "schedulingTime", Duration.ofSeconds(90));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, onlineAgent, admin.getExternalUserId())) {
            taskRestartSchedule.schedulingTask();

            assertThat(seed.findTaskDoc(withinExpireId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            engine.awaitMessage(m -> m.contains(withinExpireId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));

            assertThat(seed.findTaskDoc(overExpireId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);
            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                    () -> mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                            .countDocuments(new Document("taskId", overExpireId.toHexString()).append("level", "WARN")) > 0,
                    "云版超时转 SCHEDULE_FAILED 应落 WARN 日志");

            assertThat(seed.findTaskDoc(offlineId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        }
    }

    @Test
    @DisplayName("TM-03.5-07: reDispatchSchedulingTasksOf 归属过滤（认领本机/null/空串，不抢占他机）")
    void tm035_07_shouldReclaimOnlyOwnOrUnassignedSchedulingTasksOnEngineOnline() throws Exception {
        String agentA = "it-0357-a-" + suffix;
        String agentB = "it-0357-b-" + suffix;
        seed.seedOnlineWorker(agentA, admin);

        try (MinimalEngineClient clientA = MinimalEngineClient.connect(localPort, agentA, admin.getExternalUserId())) {
            // 先静默度过建连自动重派，再播种待测任务，确保由显式 reDispatchSchedulingTasksOf(agentA) 独占认领
            awaitEngineOnlineRedispatchIdle(agentA);

            ObjectId ownA = seedSimpleTask("0357-ownA", TaskDto.STATUS_SCHEDULING, agentA, 0L);
            ObjectId ownB = seedSimpleTask("0357-ownB", TaskDto.STATUS_SCHEDULING, agentB, 0L);
            ObjectId nullOwner = seedSimpleTask("0357-null", TaskDto.STATUS_SCHEDULING, null, 0L);
            ObjectId emptyOwner = seedSimpleTask("0357-empty", TaskDto.STATUS_SCHEDULING, "", 0L);

            int count = taskRestartSchedule.reDispatchSchedulingTasksOf(agentA);
            assertThat(count).isEqualTo(3);

            assertThat(seed.findTaskDoc(ownA).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(ownA).getString("agentId")).isEqualTo(agentA);
            assertThat(seed.findTaskDoc(nullOwner).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(nullOwner).getString("agentId")).isEqualTo(agentA);
            assertThat(seed.findTaskDoc(emptyOwner).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(emptyOwner).getString("agentId")).isEqualTo(agentA);

            Document docB = seed.findTaskDoc(ownB);
            assertThat(docB.getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
            assertThat(docB.getString("agentId")).isEqualTo(agentB);

            clientA.awaitMessage(m -> m.contains(ownA.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
            clientA.awaitMessage(m -> m.contains(nullOwner.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
            clientA.awaitMessage(m -> m.contains(emptyOwner.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
        }
    }

    @Test
    @DisplayName("TM-03.5-08: onEngineOnlineAsync 云版短路与非云版延迟首心跳有界重试（ENGINE_ONLINE_MAX_ATTEMPTS=6）")
    void tm035_08_shouldShortCircuitOnEngineOnlineInCloudAndRetryBoundedlyInNonCloud() throws Exception {
        seed.forceBuildProfile("CLOUD");
        String cloudAgent = "it-0358-cld-" + suffix;
        seed.seedOnlineWorker(cloudAgent, admin);
        ObjectId cloudTaskId = seedSimpleTask("0358-cloud", TaskDto.STATUS_SCHEDULING, cloudAgent, 0L);
        try (MinimalEngineClient ignored = MinimalEngineClient.connect(localPort, cloudAgent, admin.getExternalUserId())) {
            taskRestartSchedule.onEngineOnlineAsync(cloudAgent);
            ItAssertions.assertRemainsTrue(Duration.ofMillis(400), Duration.ofMillis(50),
                    () -> TaskDto.STATUS_SCHEDULING.equals(seed.findTaskDoc(cloudTaskId).getString("status")),
                    "云版 onEngineOnlineAsync 应短路不触发异步重派");
        }

        seed.forceBuildProfile("DAAS");
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).deleteMany(new Document("process_id", cloudAgent));
        String delayedAgent = "it-0358-dly-" + suffix;
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, delayedAgent, admin.getExternalUserId())) {
            awaitEngineOnlineRedispatchIdle(delayedAgent);

            ObjectId workerOid = seed.seedOfflineWorker(delayedAgent, admin, System.currentTimeMillis() - 120_000L);
            ObjectId retryTaskId = seedSimpleTask("0358-retry", TaskDto.STATUS_SCHEDULING, delayedAgent, 0L);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", retryTaskId),
                    new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                            .append("accessNodeProcessId", delayedAgent)
                            .append("accessNodeProcessIdList", List.of(delayedAgent))));

            long startedNanos = System.nanoTime();
            taskRestartSchedule.onEngineOnlineAsync(delayedAgent);

            // 刻意延迟 >=1000ms 再刷新 Worker 心跳，确保首轮 0ms 尝试因无在线 Worker 失败，必须走 2,000ms 有界重试才成功
            ItAssertions.assertRemainsTrue(Duration.ofMillis(1100), Duration.ofMillis(100),
                    () -> TaskDto.STATUS_SCHEDULING.equals(seed.findTaskDoc(retryTaskId).getString("status")),
                    "首轮无在线 Worker 时任务应在 >=1000ms 窗口内持续停留在 scheduling");

            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                    new Document("_id", workerOid),
                    new Document("$set", new Document("ping_time", System.currentTimeMillis())));

            awaitUntil(Duration.ofSeconds(12), () -> {
                Document d = seed.findTaskDoc(retryTaskId);
                return d != null && TaskDto.STATUS_WAIT_RUN.equals(d.getString("status"));
            }, "延迟刷新 Worker 心跳后有界重试应将任务推入 wait_run");
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
            assertThat(elapsedMs)
                    .as("onEngineOnlineAsync 必须经过至少 1 次 2,000ms 有界重试后才完成派发，实际耗时 %dms", elapsedMs)
                    .isGreaterThanOrEqualTo(1_500L);
            assertThat(seed.findTaskDoc(retryTaskId).getString("agentId")).isEqualTo(delayedAgent);
            engine.awaitMessage(m -> m.contains(retryTaskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
        }

        // 验证 ENGINE_ONLINE_MAX_ATTEMPTS=6 有界上限：持续无在线 Worker 时仅执行 6 次尝试即终止，耗尽后不再派发
        String cappedAgent = "it-0358-cap-" + suffix;
        ObjectId cappedWorkerOid = seed.seedOfflineWorker(cappedAgent, admin, System.currentTimeMillis() - 120_000L);
        ObjectId cappedTaskId = seedSimpleTask("0358-capped", TaskDto.STATUS_SCHEDULING, cappedAgent, 0L);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", cappedTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", cappedAgent)
                        .append("accessNodeProcessIdList", List.of(cappedAgent))));

        Object targetRestart = AopTestUtils.getUltimateTargetObject(taskRestartSchedule);
        ScheduledExecutorService origExecutor =
                (ScheduledExecutorService) ReflectionTestUtils.getField(targetRestart, "engineOnlineExecutor");
        ScheduledExecutorService fastDelegate = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "it-engine-online-bounded");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger scheduledAttempts = new AtomicInteger(0);
        ScheduledExecutorService countingExecutor = (ScheduledExecutorService) Proxy.newProxyInstance(
                ScheduledExecutorService.class.getClassLoader(),
                new Class<?>[]{ScheduledExecutorService.class},
                (proxy, method, args) -> {
                    if ("schedule".equals(method.getName()) && args != null && args.length == 3
                            && args[0] instanceof Runnable runnable && args[1] instanceof Long delay) {
                        scheduledAttempts.incrementAndGet();
                        long compressedDelay = delay > 0L ? 20L : 0L;
                        return fastDelegate.schedule(runnable, compressedDelay, TimeUnit.MILLISECONDS);
                    }
                    return method.invoke(fastDelegate, args);
                });
        ReflectionTestUtils.setField(targetRestart, "engineOnlineExecutor", countingExecutor);
        try {
            taskRestartSchedule.onEngineOnlineAsync(cappedAgent);
            awaitUntil(Duration.ofSeconds(5), () -> scheduledAttempts.get() >= 6,
                    "持续无在线 Worker 时应执行满 ENGINE_ONLINE_MAX_ATTEMPTS=6 次重试");
            ItAssertions.assertRemainsTrue(Duration.ofMillis(300), Duration.ofMillis(50),
                    () -> scheduledAttempts.get() == 6
                            && TaskDto.STATUS_SCHEDULING.equals(seed.findTaskDoc(cappedTaskId).getString("status")),
                    "达到 6 次有界上限后不得继续重试，任务应保持 scheduling");

            // 重试耗尽后再让 Worker 上线，不应再被已终止的 onEngineOnlineAsync 派发
            mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                    new Document("_id", cappedWorkerOid),
                    new Document("$set", new Document("ping_time", System.currentTimeMillis())));
            ItAssertions.assertRemainsTrue(Duration.ofMillis(300), Duration.ofMillis(50),
                    () -> scheduledAttempts.get() == 6
                            && TaskDto.STATUS_SCHEDULING.equals(seed.findTaskDoc(cappedTaskId).getString("status")),
                    "有界重试耗尽后即使 Worker 恢复在线也不应再自动重派");
        } finally {
            ReflectionTestUtils.setField(targetRestart, "engineOnlineExecutor", origExecutor);
            fastDelegate.shutdownNow();
        }
    }

    @Test
    @DisplayName("TM-03.5-09: getHeartExpire 缺省 300000ms 与下限 MIN_JOB_HEART_TIMEOUT_MS=25000ms 夹紧")
    void tm035_09_shouldDefaultHeartExpireTo300sAndClampBelow25sMinimum() {
        String deadEngine = "it-0359-dead-" + suffix;
        String liveEngine = "it-0359-live-" + suffix;
        seed.seedOfflineWorker(deadEngine, admin, System.currentTimeMillis() - 120_000L);
        seed.seedOnlineWorker(liveEngine, admin);

        seed.upsertSetting("Job", "jobHeartTimeout", null);
        mongoTemplate.getCollection(TmTestData.COLL_SETTINGS)
                .deleteMany(new Document("category", "Job").append("key", "jobHeartTimeout"));
        seed.evictAllCaches();

        ObjectId ping120sId = seedSimpleTask("0359-120s", TaskDto.STATUS_RUNNING, deadEngine,
                System.currentTimeMillis() - 120_000L);
        ObjectId ping320sId = seedSimpleTask("0359-320s", TaskDto.STATUS_RUNNING, deadEngine,
                System.currentTimeMillis() - 320_000L);
        seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
        taskRestartSchedule.engineRestartNeedStartTask();
        assertThat(seed.findTaskDoc(ping120sId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(seed.findTaskDoc(ping320sId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        seed.upsertSetting("Job", "jobHeartTimeout", "5000");
        ObjectId ping15sId = seedSimpleTask("0359-15s", TaskDto.STATUS_RUNNING, deadEngine,
                System.currentTimeMillis() - 15_000L);
        ObjectId ping30sId = seedSimpleTask("0359-30s", TaskDto.STATUS_RUNNING, deadEngine,
                System.currentTimeMillis() - 30_000L);
        seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
        taskRestartSchedule.engineRestartNeedStartTask();
        assertThat(seed.findTaskDoc(ping15sId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(seed.findTaskDoc(ping30sId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
    }

    @Test
    @DisplayName("TM-03.5-10: engineRestartNeedStartTask Watchdog 活跃监测跳过 vs 失联兜底 CAS 取消 VERIFYING recovery")
    void tm035_10_shouldSkipFailoverWhenWatchdogFreshAndCancelStalePendingRecoveryOnFallback() {
        String deadEngine = "it-03510-dead-" + suffix;
        String liveEngine = "it-03510-live-" + suffix;
        seed.seedOfflineWorker(deadEngine, admin, System.currentTimeMillis() - 180_000L);
        seed.seedOnlineWorker(liveEngine, admin);
        long stalePing = System.currentTimeMillis() - 600_000L;

        ObjectId activeWatchdogId = seedWatchdogTask("03510-fresh", deadEngine, stalePing,
                "REQUESTED", System.currentTimeMillis() - 5_000L);
        ObjectId staleVerifyingId = seedWatchdogTask("03510-verifying", deadEngine, stalePing,
                "VERIFYING", System.currentTimeMillis() - 600_000L);

        taskRestartSchedule.engineRestartNeedStartTask();

        assertThat(seed.findTaskDoc(activeWatchdogId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        assertThat(seed.findTaskDoc(activeWatchdogId).getString("agentId")).isEqualTo(deadEngine);

        Document fallbackDoc = seed.findTaskDoc(staleVerifyingId);
        assertThat(fallbackDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(fallbackDoc.getString("agentId")).isEqualTo(liveEngine);
        Document attrs = fallbackDoc.get("attrs", Document.class);
        assertThat(attrs.get(HeartbeatWatchdog.HEALTH)).isNull();
        assertThat(((Document) attrs.get(HeartbeatWatchdog.RECOVERY)).getString("state")).isEqualTo("CANCELLED");
    }

    @Test
    @DisplayName("TM-03.5-11: engineRestartNeedStartTask 限速保护（throttle_protected_requires_stop_evidence）防盲切")
    void tm035_11_shouldBlockTimeoutRescheduleWhenThrottleGuardProtectsTask() throws Exception {
        String deadEngine = "it-03511-dead-" + suffix;
        String liveEngine = "it-03511-live-" + suffix;
        registerThrottleCapableAgent(deadEngine);
        registerThrottleCapableAgent(liveEngine);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("process_id", deadEngine),
                new Document("$set", new Document("ping_time", System.currentTimeMillis() - 180_000L)));

        ObjectId protectedTaskId = seedSimpleTask("03511-prot", TaskDto.STATUS_RUNNING, deadEngine,
                System.currentTimeMillis() - 600_000L);
        enableThrottlePolicy(protectedTaskId.toHexString());
        mongoTemplate.getCollection(COLL_THROTTLE_POLICY).updateOne(
                new Document("taskId", protectedTaskId.toHexString()),
                new Document("$set", new Document("appliedVersion", 1L)
                        .append("protectedRunActive", true)
                        .append("currentRunEpoch", 1L)
                        .append("currentAgentId", deadEngine)));

        try (MinimalEngineClient standby = MinimalEngineClient.connect(localPort, liveEngine, admin.getExternalUserId())) {
            seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
            taskRestartSchedule.engineRestartNeedStartTask();

            Document doc = seed.findTaskDoc(protectedTaskId);
            assertThat(doc.getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(doc.getString("agentId")).isEqualTo(deadEngine);
            assertThat(standby.receivedMessages().stream()
                    .noneMatch(m -> m.contains(protectedTaskId.toHexString()))).isTrue();
        }
    }

    @Test
    @DisplayName("TM-03.5-12: restartInCloud 云版 4 分支（UnknownNode 转 error / 离线跳过 / 在线直推 start / 异常释 epoch）")
    void tm035_12_shouldHandleRestartInCloudUnknownNodeOfflineOnlineAndEpochRelease() throws Exception {
        seed.forceBuildProfile("CLOUD");
        String onlineAgent = "it-03512-on-" + suffix;
        String offlineAgent = "it-03512-off-" + suffix;
        registerThrottleCapableAgent(onlineAgent);
        seed.seedOfflineWorker(offlineAgent, admin, System.currentTimeMillis() - 60_000L);
        long stalePing = System.currentTimeMillis() - 600_000L;

        ObjectId unknownId = seedUnknownNodeTask("03512-unk", TaskDto.STATUS_RUNNING);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", unknownId),
                new Document("$set", new Document("agentId", onlineAgent).append("pingTime", stalePing)));
        ObjectId offlineId = seedSimpleTask("03512-off", TaskDto.STATUS_RUNNING, offlineAgent, stalePing);
        ObjectId onlineId = seedSimpleTask("03512-on", TaskDto.STATUS_RUNNING, onlineAgent, stalePing);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, onlineAgent, admin.getExternalUserId())) {
            seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
            taskRestartSchedule.engineRestartNeedStartTask();

            assertThat(seed.findTaskDoc(unknownId).getString("status")).isEqualTo(TaskDto.STATUS_ERROR);
            assertThat(seed.findTaskDoc(offlineId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(seed.findTaskDoc(onlineId).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            engine.awaitMessage(m -> m.contains(onlineId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
            assertThat(engine.receivedMessages().stream().noneMatch(m -> m.contains(offlineId.toHexString()))).isTrue();
        }

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", onlineId), new Document("$set", new Document("status", TaskDto.STATUS_STOP)));
        ObjectId releaseTaskId = seedSimpleTask("03512-rel", TaskDto.STATUS_RUNNING, onlineAgent, stalePing);
        enableThrottlePolicy(releaseTaskId.toHexString());
        Object target = AopTestUtils.getUltimateTargetObject(taskRestartSchedule);
        TaskScheduleService origSchedule = (TaskScheduleService) ReflectionTestUtils.getField(target, "taskScheduleService");
        TaskScheduleService spySchedule = spy(origSchedule);
        doThrow(new RuntimeException("cloud-send-fail"))
                .when(spySchedule).sendStartMsg(anyString(), anyString(), any(UserDetail.class));
        ReflectionTestUtils.setField(target, "taskScheduleService", spySchedule);
        try {
            seed.clearScheduleLock("engineRestartNeedStartTask_lock2");
            assertThrows(RuntimeException.class, () -> taskRestartSchedule.engineRestartNeedStartTask());
        } finally {
            ReflectionTestUtils.setField(target, "taskScheduleService", origSchedule);
        }
        Document polAfterFail = mongoTemplate.getCollection(COLL_THROTTLE_POLICY)
                .find(new Document("taskId", releaseTaskId.toHexString())).first();
        assertThat(polAfterFail).isNotNull();
        assertThat(polAfterFail.getBoolean("protectedRunActive")).isFalse();
    }

    @Test
    @DisplayName("TM-03.5-13: retrySchedulingFailedTask 云版跳过、未满 60s 不重试、无在线 Worker 不改态与有 Worker 重调")
    void tm035_13_shouldHandleRetrySchedulingFailedCloudSkip60sWindowAndNoOnlineWorker() throws Exception {
        ObjectId taskId = seedSimpleTask("03513-sf", TaskDto.STATUS_SCHEDULE_FAILED, null, 0L);
        seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", Duration.ofSeconds(75));

        seed.forceBuildProfile("CLOUD");
        String agentId = "it-03513-eng-" + suffix;
        ObjectId workerOid = seed.seedOnlineWorker(agentId, admin);
        seed.clearScheduleLock("retrySchedulingFailedTask_lock");
        taskRestartSchedule.retrySchedulingFailedTask();
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);

        seed.forceBuildProfile("DAAS");
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId), new Document("$set", new Document("last_updated", new Date())));
        seed.clearScheduleLock("retrySchedulingFailedTask_lock");
        taskRestartSchedule.retrySchedulingFailedTask();
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);

        seed.backdateField(TmTestData.COLL_TASK, taskId, "last_updated", Duration.ofSeconds(75));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerOid),
                new Document("$set", new Document("ping_time", System.currentTimeMillis() - 120_000L)));
        seed.clearScheduleLock("retrySchedulingFailedTask_lock");
        taskRestartSchedule.retrySchedulingFailedTask();
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);

        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", workerOid),
                new Document("$set", new Document("ping_time", System.currentTimeMillis())));
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            seed.clearScheduleLock("retrySchedulingFailedTask_lock");
            taskRestartSchedule.retrySchedulingFailedTask();
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            engine.awaitMessage(m -> m.contains(taskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
        }
    }

    @Test
    @DisplayName("TM-03.5-14: TaskHeartbeatWatchdogSchedule#inspect 无效 unit 禁用、停滞指纹判定、120s 取消与 3 次/h 熔断")
    void tm035_14_shouldInspectInvalidUnitsStagnantFingerprint120sCancelAndCircuitOpen() {
        String agentId = "it-03514-eng-" + suffix;
        long baseNow = 1_750_000_000_000L;

        ObjectId invalidUnitTaskId = seedSimpleTask("03514-inv", TaskDto.STATUS_RUNNING, agentId, baseNow);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", invalidUnitTaskId),
                new Document("$set", new Document("taskRecordId", "rec-inv")
                        .append("lastStartDate", baseNow)
                        .append("attrs.heartbeatWatchdog", new Document("enabled", true)
                                .append("units", List.of("missing-unit"))
                                .append("timeoutMs", 60_000L).append("graceMs", 15_000L))
                        .append("attrs.syncProgress", new Document("real-unit",
                                "{\"syncStage\":\"CDC\",\"streamOffset\":{\"lsn\":100}}"))));
        TaskDto invalidSnap = taskService.findById(invalidUnitTaskId, admin);
        watchdogSchedule.inspect(invalidSnap, baseNow);
        watchdogSchedule.inspect(invalidSnap, baseNow + 90_000L);
        assertThat(seed.findTaskDoc(invalidUnitTaskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY)).isNull();

        ObjectId stallTaskId = seedSimpleTask("03514-stall", TaskDto.STATUS_RUNNING, agentId, baseNow);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", stallTaskId),
                new Document("$set", new Document("taskRecordId", "rec-stall")
                        .append("lastStartDate", baseNow)
                        .append("attrs.heartbeatWatchdog", new Document("enabled", true)
                                .append("units", List.of("edge-1"))
                                .append("timeoutMs", 60_000L).append("graceMs", 15_000L))
                        .append("attrs.syncProgress", new Document("edge-1",
                                "{\"syncStage\":\"CDC\",\"eventTime\":1000,\"streamOffset\":{\"lsn\":42}}"))));

        watchdogSchedule.inspect(taskService.findById(stallTaskId, admin), baseNow);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", stallTaskId),
                new Document("$set", new Document("attrs.syncProgress.edge-1",
                        "{\"syncStage\":\"CDC\",\"eventTime\":9999,\"streamOffset\":{\"lsn\":42}}")));
        watchdogSchedule.inspect(taskService.findById(stallTaskId, admin), baseNow + 70_000L);

        Document rec1 = seed.findTaskDoc(stallTaskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY, Document.class);
        assertThat(rec1).isNotNull();
        assertThat(rec1.getString("state")).isEqualTo("REQUESTED");

        watchdogSchedule.inspect(taskService.findById(stallTaskId, admin), baseNow + 70_000L);
        watchdogSchedule.inspect(taskService.findById(stallTaskId, admin), baseNow + 70_000L + 125_000L);

        Document recCancelled = seed.findTaskDoc(stallTaskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY, Document.class);
        assertThat(recCancelled.getString("state")).isEqualTo("CANCELLED");
        assertThat((List<?>) recCancelled.get("attempts")).hasSize(1);

        long tCircuit = baseNow + 300_000L;
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", stallTaskId),
                new Document("$set", new Document("attrs.heartbeatRecovery.attempts",
                        List.of(tCircuit - 120_000L, tCircuit - 60_000L, tCircuit - 10_000L))));
        watchdogSchedule.inspect(taskService.findById(stallTaskId, admin), tCircuit);

        Document recOpen = seed.findTaskDoc(stallTaskId).get("attrs", Document.class)
                .get(HeartbeatWatchdog.RECOVERY, Document.class);
        assertThat(recOpen.getString("state")).isEqualTo("CIRCUIT_OPEN");
    }

    @Test
    @DisplayName("TM-03.5-15: MessageQueueWatch 多 TM 消息转发、$oid 归一化、时间窗不回放与 V1 RETURN_TYPE 本地回调路由")
    void tm035_15_shouldForwardMultiTmMessagesNormalizeOidRespectWindowAndRouteV1Returns() throws Exception {
        Instant now = Instant.now();
        messageQueueWatch.setClock(Clock.fixed(now, ZoneOffset.UTC));

        String engineReceiver = "it-03515-eng-" + suffix;
        String clusterReceiver = "it-03515-cls-" + suffix;
        String otherReceiver = "it-03515-other-" + suffix;

        ObjectId staleMsgId = insertRawMqDoc(MessageType.PIPE.getType(), engineReceiver,
                Date.from(now.minusSeconds(300)), new Document("type", "staleOld"));
        ObjectId otherMsgId = insertRawMqDoc(MessageType.PIPE.getType(), otherReceiver,
                Date.from(now.minusSeconds(2)), new Document("type", "forOther"));

        messageQueueWatch.fetchNewMessage();
        assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, otherMsgId)).isNotNull();

        String oidHex = new ObjectId().toHexString();
        ObjectId pipeOidMsgId = insertRawMqDoc(MessageType.PIPE.getType(), engineReceiver,
                Date.from(now.minusSeconds(1)),
                new Document("id", new Document("$oid", oidHex)).append("opType", "pipe-norm"));
        ObjectId testRunMsgId = insertRawMqDoc(MessageType.TEST_RUN.getType(), engineReceiver,
                Date.from(now.minusSeconds(1)),
                new Document("id", new Document("$oid", oidHex)).append("opType", "test-run-norm"));
        ObjectId clusterMsgId = insertRawMqDoc(MessageType.PIPE_CLUSTER.getType(), clusterReceiver,
                Date.from(now.minusSeconds(1)), "{\"clusterEvent\":\"ping-03515\"}");

        String matchedReqId = "req-hit-" + suffix;
        String unmatchedReqId = "req-miss-" + suffix;
        AtomicReference<String> callbackReceived = new AtomicReference<>();
        WebSocketManager.putResultCallback(matchedReqId, new ReturnCallback<String>() {
            @Override
            public void success(String data) {
                callbackReceived.set(data);
            }

            @Override
            public void error(String code, String message) {
                callbackReceived.set("ERR:" + code);
            }
        });
        ObjectId v1HitId = insertRawMqDoc(MessageInfoV1.VERSION, engineReceiver, Date.from(now.minusSeconds(1)),
                MessageInfoV1.VERSION + MessageInfoV1.DELIMITER + matchedReqId + MessageInfoV1.DELIMITER
                        + MessageInfoV1.RETURN_TYPE + MessageInfoV1.DELIMITER + "{\"code\":\"ok\",\"data\":\"pong-03515\"}");
        ObjectId v1MissId = insertRawMqDoc(MessageInfoV1.VERSION, engineReceiver, Date.from(now.minusSeconds(1)),
                MessageInfoV1.VERSION + MessageInfoV1.DELIMITER + unmatchedReqId + MessageInfoV1.DELIMITER
                        + MessageInfoV1.RETURN_TYPE + MessageInfoV1.DELIMITER + "{\"code\":\"ok\",\"data\":\"unmatched\"}");

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, engineReceiver, admin.getExternalUserId());
             MinimalClusterClient cluster = MinimalClusterClient.connect(localPort, admin.getExternalUserId())) {
            cluster.sendSigned("statusInfo", System.currentTimeMillis(), Map.of("data", Map.of(
                    "reportInterval", 60_000,
                    "systemInfo", Map.of("uuid", clusterReceiver, "process_id", clusterReceiver))));
            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                    () -> WebSocketClusterServer.agentMap.containsKey(clusterReceiver),
                    "集群客户端 statusInfo 应注册到 WebSocketClusterServer.agentMap");

            messageQueueWatch.fetchNewMessage();

            String pipeDelivered = engine.awaitMessage(m -> m.contains("pipe-norm"), Duration.ofSeconds(5));
            assertThat(pipeDelivered).contains(oidHex).doesNotContain("\"$oid\"");
            String testRunDelivered = engine.awaitMessage(m -> m.contains("test-run-norm"), Duration.ofSeconds(5));
            assertThat(testRunDelivered).contains(oidHex).doesNotContain("\"$oid\"");
            assertThat(engine.receivedMessages().stream().noneMatch(m -> m.contains("staleOld"))).isTrue();

            String clusterDelivered = cluster.awaitMessage(m -> m.contains("ping-03515"), Duration.ofSeconds(5));
            assertThat(clusterDelivered).contains("ping-03515");

            assertThat(callbackReceived.get()).isEqualTo("pong-03515");

            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, pipeOidMsgId)).isNull();
            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, testRunMsgId)).isNull();
            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, clusterMsgId)).isNull();
            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, v1HitId)).isNull();
            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, v1MissId)).isNull();
            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, staleMsgId)).isNotNull();
            assertThat(seed.findDocById(TmTestData.COLL_MESSAGE_QUEUE, otherMsgId)).isNotNull();
        } finally {
            WebSocketManager.getAndRemoveResultCallback(matchedReqId);
            WebSocketClusterServer.agentMap.remove(clusterReceiver);
            mongoTemplate.getCollection(TmTestData.COLL_CLUSTER_STATE)
                    .deleteMany(new Document("systemInfo.uuid", clusterReceiver));
        }
    }

    private ObjectId seedSimpleTask(String prefix, String status, String agentId, long pingTime) {
        Document emptyDag = new Document("nodes", List.of()).append("edges", List.of());
        Document doc = new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", "migrate")
                .append("type", "initial_sync+cdc")
                .append("status", status)
                .append("transformed", true)
                .append("pingTime", pingTime)
                .append("dag", emptyDag)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername());
        if (agentId != null) {
            doc.append("agentId", agentId);
        }
        ObjectId id = seed.seedTask(doc);
        trackedTaskIds.add(id);
        return id;
    }

    private ObjectId seedWatchdogTask(String prefix, String agentId, long pingTime, String recoveryState, long reportedAt) {
        ObjectId id = seedSimpleTask(prefix, TaskDto.STATUS_RUNNING, agentId, pingTime);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("taskRecordId", "rec-" + prefix)
                        .append("lastStartDate", 1_700_000_000_000L)
                        .append("attrs.heartbeatWatchdog", new Document("enabled", true)
                                .append("units", List.of("u1")).append("timeoutMs", 60_000L).append("graceMs", 15_000L))
                        .append("attrs.heartbeatHealth", new Document("reportedAt", reportedAt))
                        .append("attrs.heartbeatRecovery", new Document("id", "rec-id-" + prefix)
                                .append("state", recoveryState))));
        return id;
    }

    private ObjectId seedUnknownNodeTask(String prefix, String status) {
        UnknownNode unknown = new UnknownNode();
        unknown.setId("unk-035");
        unknown.setName("unk-035");
        unknown.setType("future_unsupported_node");
        Dag dag = new Dag(List.of(), List.<Node>of(unknown));
        ObjectId id = seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", "migrate")
                .append("type", "initial_sync+cdc")
                .append("status", status)
                .append("transformed", true)
                .append("dag", Document.parse(JsonUtil.toJsonUseJackson(dag)))
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername()));
        trackedTaskIds.add(id);
        return id;
    }

    private ObjectId insertRawMqDoc(String type, String receiver, Date createTime, Object data) {
        ObjectId id = new ObjectId();
        trackedMqIds.add(id);
        mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).insertOne(new Document("_id", id)
                .append("type", type)
                .append("receiver", receiver)
                .append("createTime", createTime)
                .append("data", data));
        return id;
    }

    private void registerThrottleCapableAgent(String agentId) {
        trackedThrottleAgents.add(agentId);
        ObjectId wId = seed.seedOnlineWorker(agentId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", wId),
                new Document("$set", new Document("singletonLock", "lock-" + agentId)
                        .append("startTime", System.currentTimeMillis() - 10_000L)));
        KeyPair kp = AgentThrottleSignature.generateKeyPair();
        long now = System.currentTimeMillis();
        String pub = AgentThrottleSignature.encodePublicKey(kp.getPublic());
        String sessionId = "sess-" + agentId;
        throttleGuardService.registerCapabilities(AgentThrottleCapabilities.builder()
                .agentId(agentId)
                .throttleSupported(true)
                .meterVersion(ThrottleConstants.METER_VERSION)
                .supportedTaskKinds(Set.of("sync", "migrate", "logCollector"))
                .reportedAt(now)
                .publicKey(pub)
                .processSessionId(sessionId)
                .registrationSignature(AgentThrottleSignature.sign(
                        kp.getPrivate(), AgentThrottleSignature.capabilityPayload(agentId, now, pub, sessionId)))
                .build(), admin);
    }

    private void awaitEngineOnlineRedispatchIdle(String agentId) throws Exception {
        ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(20),
                () -> WebSocketManager.getSessionByUid(agentId) != null,
                "WS 会话应注册至 WebSocketManager: " + agentId);
        Object targetRestart = AopTestUtils.getUltimateTargetObject(taskRestartSchedule);
        ScheduledExecutorService engineOnlineExecutor =
                (ScheduledExecutorService) ReflectionTestUtils.getField(targetRestart, "engineOnlineExecutor");
        assertThat(engineOnlineExecutor).isNotNull();
        engineOnlineExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
    }

    private void resetRestartScheduleWarnThrottleCaches() {
        Object targetRestart = AopTestUtils.getUltimateTargetObject(taskRestartSchedule);
        for (String field : List.of("lastSkipWarnAt", "lastMissingSettingWarnAt", "lastClampWarnAt")) {
            Object val = ReflectionTestUtils.getField(targetRestart, field);
            if (val instanceof AtomicLong counter) {
                counter.set(0L);
            }
        }
    }

    private void enableThrottlePolicy(String taskId) {
        throttlePolicyService.updatePolicy("migrate", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                        .enabled(true).eventsPerSec(100L).build()))
                .build(), admin);
    }
}
