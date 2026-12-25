package com.tapdata.tm.task.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.agent.dto.GroupDto;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.base.dto.MutiResponseMessage;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.task.dto.CheckTaskMemoryResult;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.throttle.AgentThrottleCapabilities;
import com.tapdata.tm.commons.throttle.AgentThrottleSignature;
import com.tapdata.tm.commons.throttle.ThrottleConstants;
import com.tapdata.tm.commons.throttle.ThrottlePhase;
import com.tapdata.tm.commons.throttle.ThrottlePhaseLimit;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.schedule.TaskRestartSchedule;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.throttle.dto.TaskThrottlePolicyUpdateRequest;
import com.tapdata.tm.throttle.entity.TaskThrottlePolicyEntity;
import com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService;
import com.tapdata.tm.throttle.service.TaskThrottlePolicyService;
import com.tapdata.tm.worker.dto.TcmInfo;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.service.WorkerServiceImpl;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import com.tapdata.tm.ws.endpoint.WebSocketManager;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpResponse;
import java.security.KeyPair;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@Tag("tm-l2")
class TaskAgentScheduleAndConcurrencyIT extends AbstractTmIntegrationTest {

    private static final String COLL_AGENT_GROUP = "AgentGroup";
    private static final String COLL_WORKER_EXPIRE = "WorkerExpire";
    private static final String COLL_TASK_COLLECTION_OBJ = "TaskCollectionObj";
    private static final String COLL_METADATA_DEF = "MetadataDefinition";
    private static final String COLL_THROTTLE_POLICY = "TaskThrottlePolicy";
    private static final String COLL_THROTTLE_CAP = "AgentThrottleCapability";
    private static final String COLL_THROTTLE_LOG = "TaskThrottleChangeLog";
    private static final String COLL_THROTTLE_EVIDENCE = "TaskThrottleStopEvidence";
    private static final String COLL_MONITORING_LOGS = "monitoringLogs";
    private static final Pattern TASK_ID_JSON = Pattern.compile("\"taskId\"\\s*:\\s*\"([0-9a-fA-F]{24})\"");
    private static final ObjectMapper JSON = new ObjectMapper();

    @Autowired
    private TaskScheduleServiceImpl taskScheduleService;

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private WorkerServiceImpl workerService;

    @Autowired
    private AgentGroupService agentGroupService;

    @Autowired
    private TaskThrottlePolicyService throttlePolicyService;

    @Autowired
    private TaskThrottleExecutionGuardService throttleGuardService;

    @Autowired
    private DataSourceService dataSourceService;

    @Autowired
    private TaskRestartSchedule taskRestartSchedule;

    private UserDetail admin;
    private String suffix;
    private final List<String> trackedGroupIds = new ArrayList<>();
    private final List<String> trackedWorkerExpireUserIds = new ArrayList<>();
    private final List<ObjectId> trackedTaskIds = new ArrayList<>();
    private final List<ObjectId> trackedMetadataDefIds = new ArrayList<>();
    private final List<String> trackedThrottleAgentIds = new ArrayList<>();

    @BeforeEach
    void setUpBase() {
        seed.forceBuildProfile("DAAS");
        suffix = UUID.randomUUID().toString().substring(0, 8);
        admin = seed.seedAdminUser("it-tm033-" + suffix);
        trackedGroupIds.clear();
        trackedWorkerExpireUserIds.clear();
        trackedTaskIds.clear();
        trackedMetadataDefIds.clear();
        trackedThrottleAgentIds.clear();
    }

    @AfterEach
    void cleanExtraCollections() {
        for (String groupId : trackedGroupIds) {
            mongoTemplate.getCollection(COLL_AGENT_GROUP).deleteMany(new Document("groupId", groupId));
        }
        for (String uid : trackedWorkerExpireUserIds) {
            mongoTemplate.getCollection(COLL_WORKER_EXPIRE).deleteMany(new Document("userId", uid));
        }
        for (ObjectId taskId : trackedTaskIds) {
            mongoTemplate.getCollection(COLL_TASK_COLLECTION_OBJ).deleteMany(new Document("_id", taskId));
            mongoTemplate.getCollection(COLL_MONITORING_LOGS).deleteMany(new Document("taskId", taskId.toHexString()));
            mongoTemplate.getCollection(COLL_THROTTLE_POLICY).deleteMany(new Document("taskId", taskId.toHexString()));
            mongoTemplate.getCollection(COLL_THROTTLE_LOG).deleteMany(new Document("taskId", taskId.toHexString()));
            mongoTemplate.getCollection(COLL_THROTTLE_EVIDENCE).deleteMany(new Document("taskId", taskId.toHexString()));
        }
        for (ObjectId defId : trackedMetadataDefIds) {
            mongoTemplate.getCollection(COLL_METADATA_DEF).deleteOne(new Document("_id", defId));
        }
        for (String aid : trackedThrottleAgentIds) {
            mongoTemplate.getCollection(COLL_THROTTLE_CAP).deleteOne(new Document("_id", aid));
        }
    }

    @Test
    @DisplayName("TM-02-06: 多连接 Agent 策略交集计算、priorityProcessId/安全窗口择优、无可用留 scheduling 与云版上限")
    void tm02_06_shouldComputeMultiConnectionIntersectionSafetyMarginAndCloudTaskLimit() {
        String agentA = "it-0206-a-" + suffix;
        String agentB = "it-0206-b-" + suffix;
        String agentC = "it-0206-c-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        seed.seedOnlineWorker(agentC, admin);

        String groupAB = seedAgentGroup("grp-ab-" + suffix, List.of(agentA, agentB), admin);
        String groupBC = seedAgentGroup("grp-bc-" + suffix, List.of(agentB, agentC), admin);
        ObjectId srcConn = seedConnectionWithGroup("src-ab", groupAB, agentA, admin);
        ObjectId tgtConn = seedConnectionWithGroup("tgt-bc", groupBC, agentB, admin);

        ObjectId taskId = seedMigrateTask("it-0206-inter", TaskDto.STATUS_SCHEDULING, srcConn, tgtConn, admin);
        TaskDto taskDto = taskService.findById(taskId, admin);
        taskScheduleService.scheduling(taskDto, admin, false);

        Document afterInter = seed.findTaskDoc(taskId);
        assertThat(afterInter.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(afterInter.getString("agentId")).isEqualTo(agentB);

        String offlineOnly = "it-0206-off-" + suffix;
        seed.seedOfflineWorker(offlineOnly, admin, System.currentTimeMillis() - 120_000L);
        ObjectId freeConn = seed.seedConnection(seed.uniqueName("free"), "Mysql", "mysql-pdk", null, admin);
        ObjectId noAgentTaskId = seedMigrateTask("it-0206-noagent", TaskDto.STATUS_SCHEDULING, freeConn, freeConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", noAgentTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", offlineOnly)
                        .append("accessNodeProcessIdList", List.of(offlineOnly))));

        taskScheduleService.scheduling(taskService.findById(noAgentTaskId, admin), admin, false);
        assertThat(seed.findTaskDoc(noAgentTaskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);

        seed.forceBuildProfile("CLOUD");
        String limitedAgent = "it-0206-lim-" + suffix;
        ObjectId limWorkerId = seed.seedOnlineWorker(limitedAgent, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", limWorkerId),
                new Document("$set", new Document("agentTags", List.of("limitScheduleTask:1"))));
        seedFillerRunningTask(limitedAgent, admin);
        seedFillerRunningTask(limitedAgent, admin);

        ObjectId limitTaskId = seedMigrateTask("it-0206-cloudlim", TaskDto.STATUS_SCHEDULING, freeConn, freeConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", limitTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", limitedAgent)
                        .append("accessNodeProcessIdList", List.of(limitedAgent))));

        BizException limitEx = assertThrows(BizException.class,
                () -> taskScheduleService.scheduling(taskService.findById(limitTaskId, admin), admin, false));
        assertThat(limitEx.getErrorCode()).isEqualTo("Task.ScheduleLimit");
        assertThat(seed.findTaskDoc(limitTaskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);
    }

    @Test
    @DisplayName("TM-02-07: 指定优先引擎 A 运行后经 taskService 真实保存改指引擎 B 重启精确切流至 B")
    void tm02_07_shouldSwitchEngineFromAToBAfterSaveAndRestart() throws Exception {
        String agentA = "it-0207-a-" + suffix;
        String agentB = "it-0207-b-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);
        ObjectId taskId = seedMigrateTask("it-0207-switch", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);

        TaskDto pinADto = taskService.findById(taskId, admin);
        pinADto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        pinADto.setAccessNodeProcessId(agentA);
        pinADto.setAccessNodeProcessIdList(List.of(agentA));
        taskService.updateById(pinADto, admin, false);

        try (MinimalEngineClient clientA = MinimalEngineClient.connect(localPort, agentA, admin.getExternalUserId());
             MinimalEngineClient clientB = MinimalEngineClient.connect(localPort, agentB, admin.getExternalUserId())) {
            awaitEngineOnlineRedispatchIdle(agentA);
            awaitEngineOnlineRedispatchIdle(agentB);

            taskService.start(taskId, admin);
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(taskId).getString("agentId")).isEqualTo(agentA);
            clientA.awaitMessage(msg -> msg.contains(taskId.toHexString()) && msg.contains("start"), Duration.ofSeconds(10));

            taskService.pause(taskId, admin, true);
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);

            TaskDto pinBDto = taskService.findById(taskId, admin);
            pinBDto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            pinBDto.setAccessNodeProcessId(agentB);
            pinBDto.setAccessNodeProcessIdList(List.of(agentB));
            taskService.updateById(pinBDto, admin, false);

            taskService.start(taskId, admin);
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(seed.findTaskDoc(taskId).getString("agentId")).isEqualTo(agentB);
            clientB.awaitMessage(msg -> msg.contains(taskId.toHexString()) && msg.contains("start"), Duration.ofSeconds(10));
        }
    }

    @Test
    @DisplayName("TM-02-08: 源连接经 dataSourceService 真实更新更换引擎组 Tag A → Tag B 后重置已有任务成功调度至 Tag B 引擎")
    void tm02_08_shouldSwitchToNewAgentGroupAfterConnectionChangesTagAndReset() {
        String agentA = "it-0208-a-" + suffix;
        String agentB = "it-0208-b-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        String groupA = seedAgentGroup("grp-tag-a-" + suffix, List.of(agentA), admin);
        String groupB = seedAgentGroup("grp-tag-b-" + suffix, List.of(agentB), admin);

        ObjectId srcConn = seedConnectionWithGroup("src-tag", groupA, null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);
        ObjectId taskId = seedMigrateTask("it-0208-retag", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);

        taskService.start(taskId, admin);
        assertThat(seed.findTaskDoc(taskId).getString("agentId")).isEqualTo(agentA);
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        taskService.pause(taskId, admin, true);
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);

        BatchUpdateAgentSettingsRequest.AgentSettings agentSettings = new BatchUpdateAgentSettingsRequest.AgentSettings();
        agentSettings.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
        agentSettings.setAccessNodeProcessId(groupB);
        BatchUpdateAgentSettingsRequest updateReq = new BatchUpdateAgentSettingsRequest();
        updateReq.setRequestId("it-0208-retag-" + suffix);
        updateReq.setConnectionIds(List.of(srcConn.toHexString()));
        updateReq.setSettings(agentSettings);
        BatchUpdateAgentSettingsResponse updateResp = dataSourceService.batchUpdateAgentSettings(updateReq, admin);
        assertThat(updateResp.getUpdatedCount()).isEqualTo(1L);
        assertThat(updateResp.getUpdatedConnectionIds()).containsExactly(srcConn.toHexString());

        taskService.renew(taskId, admin, false);
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_RENEWING);
        taskService.afterRenew(taskService.findById(taskId, admin), admin);
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);

        taskService.start(taskId, admin);
        Document finalDoc = seed.findTaskDoc(taskId);
        assertThat(finalDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(finalDoc.getString("agentId")).isEqualTo(agentB);
    }

    @Test
    @DisplayName("TM-02-14: 20 子表主从合并任务单次启动顺利进调度 & 大集合自动重启 OOM 风险仅 WARN 告警不阻断")
    void tm02_14_shouldStart20ChildTableMergeDagAndWarnWithoutBlockingOnLargeCollectionOom() throws Exception {
        String agentId = "it-0214-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src20"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt20"), "Mysql", "mysql-pdk", null, admin);

        List<Node> nodes = new ArrayList<>();
        List<Edge> edges = new ArrayList<>();
        MergeTableNode mergeNode = new MergeTableNode();
        mergeNode.setId("merge-root");
        mergeNode.setName("merge-20-children");
        nodes.add(mergeNode);
        for (int i = 1; i <= 20; i++) {
            TableNode child = new TableNode();
            child.setId("child-" + i);
            child.setName("child_table_" + i);
            child.setConnectionId(srcConn.toHexString());
            child.setTableName("child_table_" + i);
            nodes.add(child);
            edges.add(new Edge(child.getId(), mergeNode.getId()));
        }
        TableNode tgtNode = new TableNode();
        tgtNode.setId("merge-target");
        tgtNode.setName("merged_orders");
        tgtNode.setConnectionId(tgtConn.toHexString());
        tgtNode.setTableName("merged_orders");
        nodes.add(tgtNode);
        edges.add(new Edge(mergeNode.getId(), tgtNode.getId()));

        Dag dag20 = new Dag(edges, nodes);
        ObjectId mergeTaskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("merge-20"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", ParentTaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_WAIT_START)
                .append("transformed", true)
                .append("dag", Document.parse(JsonUtil.toJsonUseJackson(dag20)))
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId())
                .append("createUser", admin.getUsername()));
        trackedTaskIds.add(mergeTaskId);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            taskService.start(mergeTaskId, admin);
            assertThat(seed.findTaskDoc(mergeTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            engine.awaitMessage(msg -> msg.contains(mergeTaskId.toHexString()) && msg.contains("start"), Duration.ofSeconds(10));

            ObjectId oomTaskId = seedMigrateTask("it-0214-oom", TaskDto.STATUS_SCHEDULING, srcConn, tgtConn, admin);
            Object targetScheduler = AopTestUtils.getUltimateTargetObject(taskScheduleService);
            TaskService originalTaskService = (TaskService) ReflectionTestUtils.getField(targetScheduler, "taskService");
            CheckTaskMemoryResult unsafeResult = CheckTaskMemoryResult.builder()
                    .isSafe(false).batchSize(10_000L).avgSize("64.00MB").realFree("128.00MB").build();
            TaskService delegatingTaskService = mock(TaskService.class, delegatesTo(originalTaskService));
            doReturn(unsafeResult).when(delegatingTaskService)
                    .checkTaskMemoryHeap(any(TaskDto.class), anyBoolean(), any(UserDetail.class));
            ReflectionTestUtils.setField(targetScheduler, "taskService", delegatingTaskService);
            try {
                taskScheduleService.scheduling(taskService.findById(oomTaskId, admin), admin, true);
            } finally {
                ReflectionTestUtils.setField(targetScheduler, "taskService", originalTaskService);
            }

            assertThat(seed.findTaskDoc(oomTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            engine.awaitMessage(msg -> msg.contains(oomTaskId.toHexString()) && msg.contains("start"), Duration.ofSeconds(10));
            Document warnLog = mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                    .find(new Document("taskId", oomTaskId.toHexString()).append("level", "WARN"))
                    .first();
            assertThat(warnLog).isNotNull();
            assertThat(warnLog.getString("message")).contains("Potential memory risk detected");
        }
    }

    /**
     * 覆盖口径说明：真实引擎并发启动许可池位于 {@code iengine-app/TapdataTaskScheduler}，归属 Engine 域 {@code ENG-01.2} 覆盖；
     * 本 TM 侧 L2 用例仅验收 {@code TaskServiceImpl#batchStart} 批量并发派发、WS start 下发与单任务失败回报（HTTP {@code running}/{@code runError}）隔离。
     */
    @Test
    @DisplayName("TM-02-23: TM 侧批量派发与单任务失败隔离（batchStart 下发 WS start，失败任务 HTTP runError 落 error，其余收敛 running；引擎许可池归 ENG-01.2）")
    void tm02_23_shouldIsolateSingleTaskFailureInBatchStartDispatchAndStatusCallbacks() throws Exception {
        String agentId = "it-0223-pool-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        String token = seed.seedAccessToken(admin);
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);

        List<ObjectId> taskIds = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            taskIds.add(seedMigrateTask("it-0223-t" + i, TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin));
        }
        String failingTaskHex = taskIds.get(1).toHexString();
        ExecutorService engineWorkers = Executors.newFixedThreadPool(4);
        List<String> handledTasks = new CopyOnWriteArrayList<>();
        List<Future<?>> callbackFutures = new CopyOnWriteArrayList<>();
        CountDownLatch allCallbacksDone = new CountDownLatch(4);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            awaitEngineOnlineRedispatchIdle(agentId);
            engine.registerAutoResponder(
                    msg -> msg.contains("\"opType\":\"start\"") || msg.contains("\"start\""),
                    raw -> {
                        String tid = extractTaskId(raw);
                        if (tid != null && handledTasks.add(tid)) {
                            callbackFutures.add(engineWorkers.submit(() -> {
                                try {
                                    HttpResponse<String> runningResp = httpPostJson(
                                            "/api/Task/running/" + tid + "?agentId=" + agentId, "{}", agentBearerHeaders(token));
                                    assertThat(runningResp.statusCode()).isEqualTo(200);
                                    assertThat(JSON.readTree(runningResp.body()).path("code").asText())
                                            .as("running callback business code for task %s", tid)
                                            .isEqualTo("ok");
                                    if (failingTaskHex.equals(tid)) {
                                        HttpResponse<String> errResp = httpPostJson(
                                                "/api/Task/runError/" + tid + "?agentId=" + agentId + "&errMsg=batch-init-fail",
                                                "{}", agentBearerHeaders(token));
                                        assertThat(errResp.statusCode()).isEqualTo(200);
                                        assertThat(JSON.readTree(errResp.body()).path("code").asText())
                                                .as("runError callback business code for task %s", tid)
                                                .isEqualTo("ok");
                                    }
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                } finally {
                                    allCallbacksDone.countDown();
                                }
                            }));
                        }
                        return null;
                    });

            List<MutiResponseMessage> resp = taskService.batchStart(
                    taskIds, admin, new MockHttpServletRequest(), new MockHttpServletResponse());
            assertThat(resp).hasSize(4);
            assertThat(resp).allSatisfy(item -> assertThat(item.getCode()).isEqualTo("ok"));
            assertThat(allCallbacksDone.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(handledTasks).hasSize(4);
            assertThat(callbackFutures).hasSize(4);
            for (Future<?> f : callbackFutures) {
                f.get(15, TimeUnit.SECONDS);
            }

            assertThat(seed.findTaskDoc(taskIds.get(1)).getString("status")).isEqualTo(TaskDto.STATUS_ERROR);
            assertThat(seed.findTaskDoc(taskIds.get(0)).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(seed.findTaskDoc(taskIds.get(2)).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
            assertThat(seed.findTaskDoc(taskIds.get(3)).getString("status")).isEqualTo(TaskDto.STATUS_RUNNING);
        } finally {
            engineWorkers.shutdownNow();
        }
    }

    @Test
    @DisplayName("TM-03.3-01: 手动与自动策略清空旧 agentId 防绕过，且运行态结果不篡改持久化 accessNodeType/ProcessId")
    void tm033_01_shouldClearStaleAgentIdForManualAndAutoPoliciesWithoutMutatingPersistedConfig() {
        String agentA = "it-0331-a-" + suffix;
        String agentB = "it-0331-b-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);

        ObjectId manualTaskId = seedMigrateTask("it-0331-manual", TaskDto.STATUS_SCHEDULING, srcConn, tgtConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", manualTaskId),
                new Document("$set", new Document("agentId", agentA)
                        .append("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", agentB)
                        .append("accessNodeProcessIdList", List.of(agentB))));
        TaskDto manualDto = taskService.findById(manualTaskId, admin);
        CalculationEngineVo manualVo = taskScheduleService.cloudTaskLimitNum(manualDto, admin, false);
        assertThat(manualVo.getProcessId()).isEqualTo(agentB);
        assertThat(manualDto.getAgentId()).isEqualTo(agentB);

        String offlineStale = "it-0331-off-" + suffix;
        seed.seedOfflineWorker(offlineStale, admin, System.currentTimeMillis() - 120_000L);
        seedFillerRunningTask(agentA, admin);
        seedFillerRunningTask(agentA, admin);
        ObjectId autoTaskId = seedMigrateTask("it-0331-auto", TaskDto.STATUS_SCHEDULING, srcConn, tgtConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", autoTaskId),
                new Document("$set", new Document("agentId", offlineStale)
                        .append("accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())));
        TaskDto autoDto = taskService.findById(autoTaskId, admin);
        CalculationEngineVo autoVo = taskScheduleService.cloudTaskLimitNum(autoDto, admin, false);
        assertThat(autoVo.getProcessId()).isEqualTo(agentB);

        ObjectId stickyAutoId = seedMigrateTask("it-0331-sticky", TaskDto.STATUS_SCHEDULING, srcConn, tgtConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", stickyAutoId),
                new Document("$set", new Document("agentId", agentA)
                        .append("accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())));
        CalculationEngineVo stickyVo = taskScheduleService.cloudTaskLimitNum(
                taskService.findById(stickyAutoId, admin), admin, false);
        assertThat(stickyVo.getProcessId()).isEqualTo(agentA);

        String groupB = seedAgentGroup("grp-0331-b-" + suffix, List.of(agentB), admin);
        ObjectId connRestricted = seedConnectionWithGroup("conn-grp-b", groupB, null, admin);
        ObjectId inheritedTaskId = seedMigrateTask("it-0331-inherit", TaskDto.STATUS_SCHEDULING, connRestricted, tgtConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", inheritedTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name())));
        TaskDto inheritedDto = taskService.findById(inheritedTaskId, admin);
        taskScheduleService.scheduling(inheritedDto, admin, false);

        Document persisted = seed.findTaskDoc(inheritedTaskId);
        assertThat(persisted.getString("agentId")).isEqualTo(agentB);
        assertThat(persisted.getString("accessNodeType")).isEqualTo(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
        assertThat(persisted.get("accessNodeProcessId")).isNull();
    }

    @Test
    @DisplayName("TM-03.3-02: 多连接策略冲突区分（Task.SourceAgentConflict vs Task.AgentConflict）与 shareCache 跳过")
    void tm033_02_shouldDistinguishSourceAgentConflictFromAgentConflictAndSkipWhenShareCache() {
        String agentA = "it-0332-a-" + suffix;
        String agentB = "it-0332-b-" + suffix;
        String agentC = "it-0332-c-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        seed.seedOnlineWorker(agentC, admin);

        String groupA = seedAgentGroup("grp-332-a-" + suffix, List.of(agentA), admin);
        String groupB = seedAgentGroup("grp-332-b-" + suffix, List.of(agentB), admin);
        String groupAB = seedAgentGroup("grp-332-ab-" + suffix, List.of(agentA, agentB), admin);

        ObjectId connA = seedConnectionWithGroup("conn-only-A", groupA, null, admin);
        ObjectId connB = seedConnectionWithGroup("conn-only-B", groupB, null, admin);
        ObjectId connAB = seedConnectionWithGroup("conn-AB", groupAB, null, admin);

        ObjectId srcConflictTaskId = seedMigrateTask("it-0332-srcconf", TaskDto.STATUS_WAIT_START, connA, connB, admin);
        TaskDto srcConflictDto = taskService.findById(srcConflictTaskId, admin);
        BizException srcConflictEx = assertThrows(BizException.class,
                () -> taskScheduleService.validateConnectionAgentPolicy(srcConflictDto, admin));
        assertThat(srcConflictEx.getErrorCode()).isEqualTo("Task.SourceAgentConflict");
        assertThat(srcConflictEx.getArgs()).isNotEmpty();
        assertThat(String.valueOf(srcConflictEx.getArgs()[0])).contains("conn-only-A").contains("conn-only-B");

        ObjectId taskConflictId = seedMigrateTask("it-0332-taskconf", TaskDto.STATUS_WAIT_START, connAB, connA, admin);
        TaskDto taskConflictDto = taskService.findById(taskConflictId, admin);
        taskConflictDto.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
        taskConflictDto.setAccessNodeProcessId(agentC);
        BizException taskConflictEx = assertThrows(BizException.class,
                () -> taskScheduleService.validateConnectionAgentPolicy(taskConflictDto, admin));
        assertThat(taskConflictEx.getErrorCode()).isEqualTo("Task.AgentConflict");

        srcConflictDto.setShareCache(true);
        assertDoesNotThrow(() -> taskScheduleService.validateConnectionAgentPolicy(srcConflictDto, admin));

        srcConflictDto.setShareCache(false);
        srcConflictDto.setSyncType("mem_cache");
        assertThat(srcConflictDto.usesConnectionAgentPolicy()).isFalse();
        assertDoesNotThrow(() -> taskScheduleService.validateConnectionAgentPolicy(srcConflictDto, admin));
    }

    @Test
    @DisplayName("TM-03.3-03: 云版跨用户连接归属解析、不可解析组静默留等待与 priorityProcessId 严格择优序")
    void tm033_03_shouldResolveCloudCrossUserOwnerHandleUnresolvableGroupAndApplyPriorityOrder() {
        UserDetail connOwner = seed.seedAdminUser("it-tm033-owner-" + suffix);
        String agent1 = "it-0333-1-" + suffix;
        String agent2 = "it-0333-2-" + suffix;
        String agent3 = "it-0333-3-" + suffix;
        seed.seedOnlineWorker(agent1, admin);
        seed.seedOnlineWorker(agent2, admin);
        seed.seedOnlineWorker(agent3, admin);

        seed.forceBuildProfile("CLOUD");
        String ownerGroup = seedAgentGroup("owner-grp-" + suffix, List.of(agent1, agent2, agent3), connOwner);
        ObjectId ownerConn = seedConnectionWithGroup("owner-conn", ownerGroup, agent2, connOwner);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);

        ObjectId taskId = seedMigrateTask("it-0333-prio", TaskDto.STATUS_SCHEDULING, ownerConn, tgtConn, admin);

        TaskDto withTaskPriority = taskService.findById(taskId, admin);
        withTaskPriority.setPriorityProcessId(agent3);
        assertThat(taskScheduleService.cloudTaskLimitNum(withTaskPriority, admin, false).getProcessId()).isEqualTo(agent3);

        TaskDto withConnPriorityOnly = taskService.findById(taskId, admin);
        withConnPriorityOnly.setPriorityProcessId(null);
        assertThat(taskScheduleService.cloudTaskLimitNum(withConnPriorityOnly, admin, false).getProcessId()).isEqualTo(agent2);

        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", ownerConn), new Document("$unset", new Document("priorityProcessId", "")));
        TaskDto lexicographicalDto = taskService.findById(taskId, admin);
        lexicographicalDto.setPriorityProcessId(null);
        assertThat(taskScheduleService.cloudTaskLimitNum(lexicographicalDto, admin, false).getProcessId()).isEqualTo(agent1);

        seed.forceBuildProfile("DAAS");
        ObjectId missingGroupTaskId = seedMigrateTask("it-0333-nogrp", TaskDto.STATUS_SCHEDULING, tgtConn, tgtConn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", missingGroupTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                        .append("accessNodeProcessId", "non-existent-group-" + suffix)));
        TaskDto missingGroupDto = taskService.findById(missingGroupTaskId, admin);
        CalculationEngineVo missingGroupVo = taskScheduleService.cloudTaskLimitNum(missingGroupDto, admin, false);
        assertThat(missingGroupVo.getAvailable()).isZero();
        assertThat(missingGroupDto.getAgentId()).isNull();

        String emptyGroup = seedAgentGroup("empty-grp-" + suffix, List.of(), admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", missingGroupTaskId),
                new Document("$set", new Document("accessNodeProcessId", emptyGroup)));
        TaskDto emptyGroupDto = taskService.findById(missingGroupTaskId, admin);
        CalculationEngineVo emptyGroupVo = taskScheduleService.cloudTaskLimitNum(emptyGroupDto, admin, false);
        assertThat(emptyGroupVo.getAvailable()).isZero();
        assertThat(emptyGroupDto.getAgentId()).isNull();
    }

    @Test
    @DisplayName("TM-03.3-04: 无可用在线引擎保留 scheduling 写 WARN 与 scheduleFailed 手动/自动差异化错误码")
    void tm033_04_shouldKeepSchedulingWhenNoAvailableAgentAndDifferentiateScheduleFailedCodes() {
        String offlineAgent = "it-0334-off-" + suffix;
        seed.seedOfflineWorker(offlineAgent, admin, System.currentTimeMillis() - 120_000L);
        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);
        ObjectId taskId = seedMigrateTask("it-0334-wait", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", offlineAgent)
                        .append("accessNodeProcessIdList", List.of(offlineAgent))));

        taskScheduleService.scheduling(taskService.findById(taskId, admin), admin, false);

        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                () -> mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                        .countDocuments(new Document("taskId", taskId.toHexString()).append("level", "WARN")) > 0,
                "无可用引擎时应异步写入 WARN 级别监控日志");

        TaskDto manualSnap = taskService.findById(taskId, admin);
        BizException manualEx = assertThrows(BizException.class,
                () -> taskScheduleService.scheduleFailed(manualSnap, admin));
        assertThat(manualEx.getErrorCode()).isEqualTo("Task.SpecifyAgentOffline");
        assertThat(manualEx.getArgs()).contains(offlineAgent);
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);

        ObjectId autoTaskId = seedMigrateTask("it-0334-auto", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
        TaskDto autoSnap = taskService.findById(autoTaskId, admin);
        BizException autoEx = assertThrows(BizException.class,
                () -> taskScheduleService.scheduleFailed(autoSnap, admin));
        assertThat(autoEx.getErrorCode()).isEqualTo("Task.AgentNotFound");
        assertThat(seed.findTaskDoc(autoTaskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULE_FAILED);
    }

    @Test
    @DisplayName("TM-03.3-05: 先写 agentId 再转 wait_run 顺序不变量，并发离开 scheduling 或拒转零发消息并释 epoch")
    void tm033_05_shouldWriteAgentIdBeforeWaitRunAndReleaseEpochOnConcurrentSchedulingExit() throws Exception {
        String agentId = "it-0335-eng-" + suffix;
        registerThrottleCapableAgent(agentId);
        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);

        ObjectId exitedTaskId = seedMigrateTask("it-0335-exited", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
        enableThrottlePolicy(exitedTaskId.toHexString());
        TaskDto staleSchedulingSnap = taskService.findById(exitedTaskId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", exitedTaskId),
                new Document("$set", new Document("status", TaskDto.STATUS_STOP)));

        Object targetScheduler = AopTestUtils.getUltimateTargetObject(taskScheduleService);
        TaskThrottleExecutionGuardService originalGuard = (TaskThrottleExecutionGuardService) ReflectionTestUtils.getField(
                targetScheduler, "taskThrottleExecutionGuardService");
        AtomicBoolean observedActiveEpochBeforeRelease = new AtomicBoolean(false);
        TaskThrottleExecutionGuardService observingGuard = mock(TaskThrottleExecutionGuardService.class, delegatesTo(originalGuard));
        doAnswer(inv -> {
            TaskThrottleExecutionGuardService.AuthorizationDecision decision =
                    originalGuard.authorizeStartOrTakeover(inv.getArgument(0), inv.getArgument(1));
            TaskDto target = inv.getArgument(0);
            if (target != null && exitedTaskId.equals(target.getId())) {
                Document policyBeforeRelease = mongoTemplate.getCollection(COLL_THROTTLE_POLICY)
                        .find(new Document("taskId", exitedTaskId.toHexString())).first();
                assertThat(policyBeforeRelease).isNotNull();
                assertThat(policyBeforeRelease.getLong("currentRunEpoch")).isGreaterThan(0L);
                assertThat(policyBeforeRelease.getBoolean("protectedRunActive")).isTrue();
                observedActiveEpochBeforeRelease.set(true);
            }
            return decision;
        }).when(observingGuard).authorizeStartOrTakeover(any(TaskDto.class), any(String.class));

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            awaitEngineOnlineRedispatchIdle(agentId);
            ReflectionTestUtils.setField(targetScheduler, "taskThrottleExecutionGuardService", observingGuard);
            try {
                taskScheduleService.scheduling(staleSchedulingSnap, admin, false);
            } finally {
                ReflectionTestUtils.setField(targetScheduler, "taskThrottleExecutionGuardService", originalGuard);
            }

            assertThat(observedActiveEpochBeforeRelease.get()).isTrue();
            assertThat(seed.findTaskDoc(exitedTaskId).getString("status")).isEqualTo(TaskDto.STATUS_STOP);
            assertThat(engine.receivedMessages().stream().noneMatch(m -> m.contains(exitedTaskId.toHexString()))).isTrue();
            Document policyAfterExit = mongoTemplate.getCollection(COLL_THROTTLE_POLICY)
                    .find(new Document("taskId", exitedTaskId.toHexString())).first();
            assertThat(policyAfterExit).isNotNull();
            assertThat(policyAfterExit.getLong("currentRunEpoch")).isGreaterThan(0L);
            assertThat(policyAfterExit.getBoolean("protectedRunActive")).isFalse();
            assertThat(policyAfterExit.getString("stopGateStatus")).isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_NONE);

            ObjectId normalTaskId = seedMigrateTask("it-0335-normal", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
            taskScheduleService.scheduling(taskService.findById(normalTaskId, admin), admin, false);
            Document normalDoc = seed.findTaskDoc(normalTaskId);
            assertThat(normalDoc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(normalDoc.getString("agentId")).isEqualTo(agentId);
            engine.awaitMessage(m -> m.contains(normalTaskId.toHexString()) && m.contains("start"), Duration.ofSeconds(10));
        }
    }

    @Test
    @DisplayName("TM-03.3-06: 调度入口 rejectUnknownNodes 直接转 error 落 ERROR 日志，并发改态仅打 warn 不抛错")
    void tm033_06_shouldRejectUnknownNodesDirectlyToErrorAndSurviveConcurrentStatusChange() {
        String agentId = "it-0336-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        ObjectId taskId = seedUnknownNodeTask("it-0336-unk", TaskDto.STATUS_SCHEDULING);

        taskScheduleService.scheduling(taskService.findById(taskId, admin), admin, true);

        Document doc = seed.findTaskDoc(taskId);
        assertThat(doc.getString("status")).isEqualTo(TaskDto.STATUS_ERROR);
        Document errLog = mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                .find(new Document("taskId", taskId.toHexString()).append("level", "ERROR"))
                .first();
        assertThat(errLog).isNotNull();
        assertThat(errLog.getString("message")).contains("future_unsupported_node");

        ObjectId raceTaskId = seedUnknownNodeTask("it-0336-race", TaskDto.STATUS_SCHEDULING);
        TaskDto staleSnap = taskService.findById(raceTaskId, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", raceTaskId),
                new Document("$set", new Document("status", TaskDto.STATUS_DELETING)));

        try (LogCapture logs = LogCapture.start(TaskScheduleServiceImpl.class)) {
            boolean rejected = assertDoesNotThrow(() -> taskScheduleService.rejectUnknownNodes(staleSnap, admin));
            assertThat(rejected).isTrue();
            assertThat(logs.contains("WARN", "could not be set to error")).isTrue();
            assertThat(seed.findTaskDoc(raceTaskId).getString("status")).isEqualTo(TaskDto.STATUS_DELETING);
        }
    }

    @Test
    @DisplayName("TM-03.3-07: WorkerServiceImpl 安全边际时间窗排除临期节点与云版自有(99)/共享(1)权重及余量择优")
    void tm033_07_shouldApplySafetyMarginWindowAndCloudOwnedVsSharedWeightSelection() {
        seed.upsertSetting("Worker", "lastHeartbeat", 30);
        seed.upsertSetting("Worker", "workerScheduleSafetyMarginSeconds", 5);

        String borderlineAgent = "it-0337-border-" + suffix;
        String healthyAgent = "it-0337-health-" + suffix;
        seed.seedOfflineWorker(borderlineAgent, admin, System.currentTimeMillis() - 27_000L);
        seed.seedOnlineWorker(healthyAgent, admin);

        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);
        ObjectId taskId = seedMigrateTask("it-0337-margin", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
        CalculationEngineVo marginVo = workerService.calculationEngine(taskService.findById(taskId, admin), admin, "task");
        assertThat(marginVo.getProcessId()).isEqualTo(healthyAgent);

        seed.forceBuildProfile("CLOUD");
        UserDetail shareOwner = seed.seedAdminUser("it-0337-share-" + suffix);
        String sharedAgent = "it-0337-shared-" + suffix;
        String ownFullAgent = "it-0337-ownfull-" + suffix;
        String ownBusyAgent = "it-0337-ownbusy-" + suffix;
        String ownFreeAgent = "it-0337-ownfree-" + suffix;

        seed.seedOnlineWorker(sharedAgent, shareOwner);
        seedWorkerExpire(admin.getUserId(), shareOwner);

        ObjectId fullWorkerId = seed.seedOnlineWorker(ownFullAgent, admin);
        ObjectId busyWorkerId = seed.seedOnlineWorker(ownBusyAgent, admin);
        ObjectId freeWorkerId = seed.seedOnlineWorker(ownFreeAgent, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", fullWorkerId), new Document("$set", new Document("agentTags", List.of("limitScheduleTask:1"))));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", busyWorkerId), new Document("$set", new Document("agentTags", List.of("limitScheduleTask:5"))));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", freeWorkerId), new Document("$set", new Document("agentTags", List.of("limitScheduleTask:5"))));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).deleteMany(
                new Document("process_id", new Document("$in", List.of(borderlineAgent, healthyAgent))));

        seedFillerRunningTask(ownFullAgent, admin);
        seedFillerRunningTask(ownFullAgent, admin);
        seedFillerRunningTask(ownBusyAgent, admin);
        seedFillerRunningTask(ownBusyAgent, admin);

        CalculationEngineVo ownWinVo = workerService.calculationEngine(taskService.findById(taskId, admin), admin, "task");
        assertThat(ownWinVo.getProcessId()).isEqualTo(ownFreeAgent);
        assertThat(ownWinVo.getThreadLog()).anySatisfy(w -> {
            assertThat(w.getProcessId()).isEqualTo(ownFreeAgent);
            assertThat(w.getWeight()).isEqualTo(99);
        });
        assertThat(ownWinVo.getThreadLog()).anySatisfy(w -> {
            assertThat(w.getProcessId()).isEqualTo(sharedAgent);
            assertThat(w.getWeight()).isEqualTo(1);
        });
        assertThat(ownWinVo.getThreadLog()).noneMatch(w -> ownFullAgent.equals(w.getProcessId()));
    }

    @Test
    @DisplayName("TM-03.3-08: 云版 limitScheduleTask:N 解析、共享上限 2、strictAgent 拒回退与 > vs >= 边界语义")
    void tm033_08_shouldEnforceCloudLimitScheduleTaskTagsSharedLimit2StrictAgentAndBoundarySemantics() {
        WorkerDto ownWorker = new WorkerDto();
        ownWorker.setProcessId("w-own-" + suffix);
        ownWorker.setUserId(admin.getUserId());
        ownWorker.setAgentTags(List.of("limitScheduleTask:3"));
        assertThat(workerService.getLimitTaskNum(ownWorker, admin)).isEqualTo(Integer.MAX_VALUE);

        seed.forceBuildProfile("CLOUD");
        assertThat(workerService.getLimitTaskNum(ownWorker, admin)).isEqualTo(3);

        ownWorker.setAgentTags(List.of("limitScheduleTask:invalid"));
        assertThat(workerService.getLimitTaskNum(ownWorker, admin)).isEqualTo(Integer.MAX_VALUE);
        ownWorker.setAgentTags(List.of("limitScheduleTask:"));
        assertThat(workerService.getLimitTaskNum(ownWorker, admin)).isEqualTo(Integer.MAX_VALUE);
        ownWorker.setAgentTags(List.of());
        assertThat(workerService.getLimitTaskNum(ownWorker, admin)).isEqualTo(Integer.MAX_VALUE);

        WorkerDto sharedWorker = new WorkerDto();
        sharedWorker.setProcessId("w-shared-" + suffix);
        sharedWorker.setUserId(new ObjectId().toHexString());
        assertThat(workerService.getLimitTaskNum(sharedWorker, admin)).isEqualTo(2);

        String onlineBackup = "it-0338-bak-" + suffix;
        String offlinePinned = "it-0338-off-" + suffix;
        ObjectId bakWorkerId = seed.seedOnlineWorker(onlineBackup, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", bakWorkerId),
                new Document("$set", new Document("agentTags", List.of("limitScheduleTask:2"))));
        seed.seedOfflineWorker(offlinePinned, admin, System.currentTimeMillis() - 120_000L);

        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);
        ObjectId strictTaskId = seedMigrateTask("it-0338-strict", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
        TaskDto strictDto = taskService.findById(strictTaskId, admin);
        strictDto.setAgentId(offlinePinned);
        BizException strictEx = assertThrows(BizException.class,
                () -> workerService.scheduleTaskToEngineWithStrictAgent(strictDto, admin, "task", strictDto.getName()));
        assertThat(strictEx.getErrorCode()).isEqualTo("Task.AgentNotFound");

        seedFillerRunningTask(onlineBackup, admin);
        seedFillerRunningTask(onlineBackup, admin);
        ObjectId atLimitTaskId = seedMigrateTask("it-0338-eq", TaskDto.STATUS_WAIT_START, conn, conn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", atLimitTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", onlineBackup)
                        .append("accessNodeProcessIdList", List.of(onlineBackup))));

        BizException runEqEx = assertThrows(BizException.class,
                () -> taskService.run(taskService.findById(atLimitTaskId, admin), admin));
        assertThat(runEqEx.getErrorCode()).isEqualTo("Task.ScheduleLimit");

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", atLimitTaskId), new Document("$set", new Document("status", TaskDto.STATUS_WAIT_START)));
        List<MutiResponseMessage> batchEq = taskService.batchStart(
                List.of(atLimitTaskId), admin, new MockHttpServletRequest(), new MockHttpServletResponse());
        assertThat(batchEq).hasSize(1);
        assertThat(batchEq.get(0).getCode()).isEqualTo("Task.ScheduleLimit");

        CalculationEngineVo limitCheckEq = assertDoesNotThrow(
                () -> taskScheduleService.cloudTaskLimitNum(taskService.findById(atLimitTaskId, admin), admin, false));
        assertThat(limitCheckEq.getRunningNum()).isEqualTo(2);
        assertThat(limitCheckEq.getTaskLimit()).isEqualTo(2);
    }

    @Test
    @DisplayName("TM-03.3-09: 不同 syncType 连接策略收集范围与 handleScheduleLimit 错误码区分")
    void tm033_09_shouldScopeConnectionCollectionBySyncTypeAndDifferentiateHandleScheduleLimitErrors() {
        String agent1 = "it-0339-1-" + suffix;
        String agent2 = "it-0339-2-" + suffix;
        ObjectId w1 = seed.seedOnlineWorker(agent1, admin);
        ObjectId w2 = seed.seedOnlineWorker(agent2, admin);
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", w1), new Document("$set", new Document("tcm", new Document("agentName", "Engine-One"))));
        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).updateOne(
                new Document("_id", w2), new Document("$set", new Document("tcm", new Document("agentName", "Engine-Two"))));

        String group1 = seedAgentGroup("grp-339-1-" + suffix, List.of(agent1), admin);
        String group2 = seedAgentGroup("grp-339-2-" + suffix, List.of(agent2), admin);
        ObjectId connSrc = seedConnectionWithGroup("conn-src-339", group1, null, admin);
        ObjectId connTgt = seedConnectionWithGroup("conn-tgt-339", group2, null, admin);

        LogCollectorNode lcSource = new LogCollectorNode();
        lcSource.setId("lc-src");
        lcSource.setConnectionIds(List.of(connSrc.toHexString()));
        DatabaseNode lcTarget = new DatabaseNode();
        lcTarget.setId("lc-tgt");
        lcTarget.setConnectionId(connTgt.toHexString());
        TaskDto logCollectorTask = new TaskDto();
        logCollectorTask.setSyncType(TaskDto.SYNC_TYPE_LOG_COLLECTOR);
        logCollectorTask.setDag(DAG.build(new Dag(List.of(new Edge("lc-src", "lc-tgt")), List.of(lcSource, lcTarget))));
        assertThat(taskScheduleService.connectionAllowedAgents(logCollectorTask, admin, Map.of()))
                .containsExactly(agent1);

        DatabaseNode hbSrc = new DatabaseNode();
        hbSrc.setId("hb-src");
        hbSrc.setConnectionId(connSrc.toHexString());
        DatabaseNode hbTgt = new DatabaseNode();
        hbTgt.setId("hb-tgt");
        hbTgt.setConnectionId(connTgt.toHexString());
        TaskDto hbTask = new TaskDto();
        hbTask.setSyncType(TaskDto.SYNC_TYPE_CONN_HEARTBEAT);
        hbTask.setDag(DAG.build(new Dag(List.of(new Edge("hb-src", "hb-tgt")), List.of(hbSrc, hbTgt))));
        assertThat(taskScheduleService.connectionAllowedAgents(hbTask, admin, Map.of()))
                .containsExactly(agent2);

        ObjectId manualConn = seedConnectionPinned("conn-manual-339", agent1, admin);
        DatabaseNode manSrc = new DatabaseNode();
        manSrc.setId("man-src");
        manSrc.setConnectionId(manualConn.toHexString());
        DatabaseNode manTgt = new DatabaseNode();
        manTgt.setId("man-tgt");
        manTgt.setConnectionId(manualConn.toHexString());
        TaskDto manualConnTask = new TaskDto();
        manualConnTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        manualConnTask.setDag(DAG.build(new Dag(List.of(new Edge("man-src", "man-tgt")), List.of(manSrc, manTgt))));
        Set<String> manualConnAllowed = taskScheduleService.connectionAllowedAgents(manualConnTask, admin, Map.of());
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#15/TM-DEF-37",
                "TaskScheduleServiceImpl#resolveConnectionAgentPolicy(L486) 投影查 Connections 漏含 accessNodeProcessIdList，而 DataSourceEntity#getAccessNodeProcessId(L353) 对 MANUALLY_SPECIFIED_BY_THE_USER 读 accessNodeProcessIdList.get(0)，导致单机手动连接策略全部静默返回 null",
                "Expecting actual not to be null",
                () -> assertThat(manualConnAllowed)
                        .as("manual connection policy must resolve exactly [%s]", agent1)
                        .containsExactly(agent1)
        );

        WorkerDto targetW1 = new WorkerDto();
        targetW1.setProcessId(agent1);
        TcmInfo info = new TcmInfo();
        info.setAgentName("Engine-One");
        targetW1.setTcmInfo(info);
        BizException multiEx = assertThrows(BizException.class,
                () -> taskScheduleService.handleScheduleLimit(targetW1, admin));
        assertThat(multiEx.getErrorCode()).isEqualTo("Task.ManuallyScheduleLimit");
        assertThat(String.valueOf(multiEx.getArgs()[0])).contains("Engine-Two");

        mongoTemplate.getCollection(TmTestData.COLL_WORKERS).deleteOne(new Document("_id", w2));
        BizException singleSameEx = assertThrows(BizException.class,
                () -> taskScheduleService.handleScheduleLimit(targetW1, admin));
        assertThat(singleSameEx.getErrorCode()).isEqualTo("Task.ScheduleLimit");

        WorkerDto otherW = new WorkerDto();
        otherW.setProcessId("other-worker-" + suffix);
        BizException singleDiffEx = assertThrows(BizException.class,
                () -> taskScheduleService.handleScheduleLimit(otherW, admin));
        assertThat(singleDiffEx.getErrorCode()).isEqualTo("Task.ManuallyScheduleLimit");
        assertThat(singleDiffEx.getArgs()).contains(agent1);
    }

    @Test
    @DisplayName("TM-03.3-10: checkTaskMemoryHeap 跳过/解析/降级与 batchStart 优先级排序及 License 中断隔离")
    void tm033_10_shouldCheckTaskMemoryHeapSkipAndBatchStartPriorityAndLicenseAbort() {
        String agentId = "it-03310-eng-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        ObjectId srcConn = seed.seedConnection(seed.uniqueName("src"), "Mysql", "mysql-pdk", null, admin);
        ObjectId tgtConn = seed.seedConnection(seed.uniqueName("tgt"), "Mysql", "mysql-pdk", null, admin);

        ObjectId cdcTaskId = seedMigrateTask("it-03310-cdc", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        TaskDto cdcDto = taskService.findById(cdcTaskId, admin);
        cdcDto.setType(ParentTaskDto.TYPE_CDC);
        assertThat(taskService.checkTaskMemoryHeap(cdcDto, false, admin).getIsSafe()).isTrue();

        TaskDto progressDto = taskService.findById(cdcTaskId, admin);
        progressDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        progressDto.setAttrs(new HashMap<>(Map.of("syncProgress", Map.of("e1", "{}"))));
        assertThat(taskService.checkTaskMemoryHeap(progressDto, false, admin).getIsSafe()).isTrue();

        ObjectId rpcNumTaskId = seedMigrateTask("it-03310-rpc-num", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        TaskDto rpcNumDto = taskService.findById(rpcNumTaskId, admin);
        String numSrcNodeId = rpcNumDto.getDag().getSources().get(0).getId();
        ObjectId metaNumId = seedMetadataWithAvgObjSize(numSrcNodeId, srcConn, "t_num", 4096L);
        try {
            CheckTaskMemoryResult numResult = taskService.checkTaskMemoryHeap(rpcNumDto, false, admin);
            assertThat(numResult.getIsSafe()).isTrue();
            assertThat(seed.findTaskDoc(rpcNumTaskId).getBoolean("checkMemoryHeap")).isTrue();
        } finally {
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).deleteOne(new Document("_id", metaNumId));
        }

        ObjectId rpcStrTaskId = seedMigrateTask("it-03310-rpc-str", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        TaskDto rpcStrDto = taskService.findById(rpcStrTaskId, admin);
        String strSrcNodeId = rpcStrDto.getDag().getSources().get(0).getId();
        ObjectId metaStrId = seedMetadataWithAvgObjSize(strSrcNodeId, srcConn, "t_str", "8192");
        try {
            CheckTaskMemoryResult strResult = taskService.checkTaskMemoryHeap(rpcStrDto, false, admin);
            assertThat(strResult.getIsSafe()).isTrue();
            assertThat(seed.findTaskDoc(rpcStrTaskId).getBoolean("checkMemoryHeap")).isTrue();
        } finally {
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).deleteOne(new Document("_id", metaStrId));
        }

        ObjectId highTagId = seedPriorityTag("high-prio-" + suffix, 1);
        ObjectId midTagId = seedPriorityTag("mid-prio-" + suffix, 5);
        ObjectId lowTagId = seedPriorityTag("low-prio-" + suffix, 10);

        ObjectId lowTaskId = seedMigrateTask("it-03310-low", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        ObjectId badTaskId = seedMigrateTask("it-03310-bad", TaskDto.STATUS_RUNNING, srcConn, tgtConn, admin);
        ObjectId highTaskId = seedMigrateTask("it-03310-high", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        attachTag(lowTaskId, lowTagId, "low-prio-" + suffix);
        attachTag(badTaskId, midTagId, "mid-prio-" + suffix);
        attachTag(highTaskId, highTagId, "high-prio-" + suffix);

        List<MutiResponseMessage> batchResult = taskService.batchStart(
                List.of(lowTaskId, badTaskId, highTaskId), admin, new MockHttpServletRequest(), new MockHttpServletResponse());
        assertThat(batchResult).hasSize(3);
        assertThat(batchResult).extracting(MutiResponseMessage::getId)
                .containsExactly(highTaskId.toHexString(), badTaskId.toHexString(), lowTaskId.toHexString());
        assertThat(batchResult.get(0).getCode()).isEqualTo("ok");
        assertThat(batchResult.get(1).getCode()).isEqualTo("Task.StartStatusInvalid");
        assertThat(batchResult.get(2).getCode()).isEqualTo("ok");
        assertThat(seed.findTaskDoc(lowTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
        assertThat(seed.findTaskDoc(highTaskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);

        ObjectId licTask1 = seedMigrateTask("it-03310-lic1", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        ObjectId licTask2 = seedMigrateTask("it-03310-lic2", TaskDto.STATUS_WAIT_START, srcConn, tgtConn, admin);
        Object targetTaskService = AopTestUtils.getUltimateTargetObject(taskService);
        TaskScheduleService origTaskSchedule =
                (TaskScheduleService) ReflectionTestUtils.getField(targetTaskService, "taskScheduleService");
        TaskScheduleService licenseFailScheduler = mock(TaskScheduleService.class);
        doThrow(new BizException("Task.LicenseScheduleLimit"))
                .when(licenseFailScheduler).scheduling(any(TaskDto.class), any(UserDetail.class), anyBoolean());
        ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", licenseFailScheduler);
        try {
            BizException licEx = assertThrows(BizException.class, () -> taskService.batchStart(
                    List.of(licTask1, licTask2), admin, new MockHttpServletRequest(), new MockHttpServletResponse()));
            assertThat(licEx.getErrorCode()).isEqualTo("Task.LicenseScheduleLimit");
            assertThat(seed.findTaskDoc(licTask2).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);
        } finally {
            ReflectionTestUtils.setField(targetTaskService, "taskScheduleService", origTaskSchedule);
        }
    }

    @Test
    @DisplayName("TM-03.3-11: 双调度并发竞争下 WS start 接收者与库中 agentId 零错位，TaskCollectionObj 与 scheduleDate 完整落库")
    void tm033_11_shouldPreventAgentIdAndWsStartMismatchUnderConcurrentDoubleScheduling() throws Exception {
        String agentA = "it-03311-a-" + suffix;
        String agentB = "it-03311-b-" + suffix;
        seed.seedOnlineWorker(agentA, admin);
        seed.seedOnlineWorker(agentB, admin);
        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);
        ObjectId taskId = seedMigrateTask("it-03311-race", TaskDto.STATUS_EDIT, conn, conn, admin);
        String taskHex = taskId.toHexString();

        ExecutorService pool = Executors.newFixedThreadPool(2);
        Object targetScheduler = AopTestUtils.getUltimateTargetObject(taskScheduleService);
        StateMachineService origSm = (StateMachineService) ReflectionTestUtils.getField(targetScheduler, "stateMachineService");
        CountDownLatch t1ReachedStep2 = new CountDownLatch(1);
        CountDownLatch t2ReachedStep2OrExited = new CountDownLatch(1);
        CountDownLatch t1FinishedStep2OrExited = new CountDownLatch(1);
        AtomicBoolean t1EnteredStep2 = new AtomicBoolean(false);
        AtomicBoolean t2EnteredStep2 = new AtomicBoolean(false);
        AtomicBoolean t2WaitSucceeded = new AtomicBoolean(false);
        AtomicBoolean t1FinishWaitSucceeded = new AtomicBoolean(false);
        Set<String> schedulingThreads = ConcurrentHashMap.newKeySet();
        Set<String> step2Threads = ConcurrentHashMap.newKeySet();
        StateMachineService synchronizedSm = mock(StateMachineService.class, delegatesTo(origSm));
        doAnswer(inv -> {
            TaskDto dto = inv.getArgument(0);
            if (taskId.equals(dto.getId())) {
                step2Threads.add(Thread.currentThread().getName());
                if (agentA.equals(dto.getAgentId())) {
                    t1EnteredStep2.set(true);
                    t1ReachedStep2.countDown();
                    // 若未来修法在第一步 CAS 就淘汰 T2，f2 的 finally 会立即释放 t2ReachedStep2OrExited，不误报超时
                    t2WaitSucceeded.set(t2ReachedStep2OrExited.await(5, TimeUnit.SECONDS));
                    Object res = origSm.executeAboutTask(dto, DataFlowEvent.SCHEDULE_SUCCESS, inv.getArgument(2));
                    t1FinishedStep2OrExited.countDown();
                    return res;
                } else if (agentB.equals(dto.getAgentId())) {
                    t2EnteredStep2.set(true);
                    t2ReachedStep2OrExited.countDown();
                    t1FinishWaitSucceeded.set(t1FinishedStep2OrExited.await(5, TimeUnit.SECONDS));
                }
            }
            return origSm.executeAboutTask(dto, DataFlowEvent.SCHEDULE_SUCCESS, inv.getArgument(2));
        }).when(synchronizedSm).executeAboutTask(any(TaskDto.class), eq(DataFlowEvent.SCHEDULE_SUCCESS), any(UserDetail.class));

        try (MinimalEngineClient clientA = MinimalEngineClient.connect(localPort, agentA, admin.getExternalUserId());
             MinimalEngineClient clientB = MinimalEngineClient.connect(localPort, agentB, admin.getExternalUserId())) {
            // 彻底静默度过双 WS 建连触发的 engine-online-redispatch，再将任务切入 scheduling 发起纯双线程竞态
            awaitEngineOnlineRedispatchIdle(agentA);
            awaitEngineOnlineRedispatchIdle(agentB);

            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", taskId), new Document("$set", new Document("status", TaskDto.STATUS_SCHEDULING)));
            TaskDto snap1 = taskService.findById(taskId, admin);
            TaskDto snap2 = taskService.findById(taskId, admin);
            snap1.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            snap1.setAccessNodeProcessId(agentA);
            snap1.setAccessNodeProcessIdList(List.of(agentA));
            snap2.setAccessNodeType(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            snap2.setAccessNodeProcessId(agentB);
            snap2.setAccessNodeProcessIdList(List.of(agentB));

            ReflectionTestUtils.setField(targetScheduler, "stateMachineService", synchronizedSm);
            try {
                Future<?> f1 = pool.submit(() -> {
                    schedulingThreads.add(Thread.currentThread().getName());
                    try {
                        taskScheduleService.scheduling(snap1, admin, false);
                    } finally {
                        t1ReachedStep2.countDown();
                        t1FinishedStep2OrExited.countDown();
                    }
                });
                assertThat(t1ReachedStep2.await(5, TimeUnit.SECONDS))
                        .as("Thread 1 must either reach Step 2 or complete scheduling within 5s")
                        .isTrue();
                Future<?> f2 = pool.submit(() -> {
                    schedulingThreads.add(Thread.currentThread().getName());
                    try {
                        taskScheduleService.scheduling(snap2, admin, false);
                    } finally {
                        t2ReachedStep2OrExited.countDown();
                    }
                });
                f1.get(15, TimeUnit.SECONDS);
                f2.get(15, TimeUnit.SECONDS);
            } finally {
                ReflectionTestUtils.setField(targetScheduler, "stateMachineService", origSm);
            }

            assertThat(schedulingThreads)
                    .hasSize(2)
                    .noneMatch(name -> name.contains("engine-online-redispatch"));
            assertThat(step2Threads).noneMatch(name -> name.contains("engine-online-redispatch"));
            if (t1EnteredStep2.get() && t2EnteredStep2.get()) {
                assertThat(t2WaitSucceeded.get()).as("Thread 1 await for Thread 2 must succeed without timeout").isTrue();
                assertThat(t1FinishWaitSucceeded.get()).as("Thread 2 await for Thread 1 finish must succeed without timeout").isTrue();
                assertThat(step2Threads).hasSize(2);
            }

            Document doc = seed.findTaskDoc(taskId);
            assertThat(doc.getString("status")).isEqualTo(TaskDto.STATUS_WAIT_RUN);
            assertThat(doc.get("scheduleDate")).isNotNull();
            assertThat(mongoTemplate.getCollection(COLL_TASK_COLLECTION_OBJ)
                    .find(new Document("_id", taskId)).first()).isNotNull();

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
                long cA = clientA.receivedMessages().stream().filter(m -> m.contains(taskHex) && m.contains("start")).count();
                long cB = clientB.receivedMessages().stream().filter(m -> m.contains(taskHex) && m.contains("start")).count();
                return cA + cB >= 1L;
            }, "引擎 A 或 B 之一应收到唯一 WS start 派单");

            long countA = clientA.receivedMessages().stream().filter(m -> m.contains(taskHex) && m.contains("start")).count();
            long countB = clientB.receivedMessages().stream().filter(m -> m.contains(taskHex) && m.contains("start")).count();
            assertThat(countA + countB).isEqualTo(1L);
            String wsReceiver = countA == 1L ? agentA : agentB;
            String persistedAgentId = doc.getString("agentId");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#15/TM-DEF-36",
                    "TaskScheduleServiceImpl#scheduling(L148-181) 先写 agentId 与转态 wait_run 非原子且状态机 CAS 未校验 agentId，双调度并发下 T2 覆写 agentId=B 后 T1 赢下 wait_run 并向 A 推 start，导致库归属与 WS 派单目标错位",
                    "persisted agentId must match WS start receiver",
                    () -> assertThat(persistedAgentId)
                            .as("persisted agentId must match WS start receiver")
                            .isEqualTo(wsReceiver)
            );
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("TM-03.3-12: 限速保护阻断零派单写 WARN 日志与 sendStartMsg 异常释 epoch 闭环")
    void tm033_12_shouldBlockDispatchesWhenThrottleGuardDeniesAndReleaseEpochOnSendStartFailure() throws Exception {
        String incapableAgent = "it-03312-nocap-" + suffix;
        seed.seedOnlineWorker(incapableAgent, admin);
        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);

        ObjectId blockedTaskId = seedMigrateTask("it-03312-blk", TaskDto.STATUS_EDIT, conn, conn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", blockedTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", incapableAgent)
                        .append("accessNodeProcessIdList", List.of(incapableAgent))));
        enableThrottlePolicy(blockedTaskId.toHexString());

        try (MinimalEngineClient incapableClient = MinimalEngineClient.connect(localPort, incapableAgent, admin.getExternalUserId())) {
            // 先排空建连触发的 engine-online-redispatch，再切 scheduling 发起单次确定性阻断校验
            awaitEngineOnlineRedispatchIdle(incapableAgent);
            mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                    new Document("_id", blockedTaskId),
                    new Document("$set", new Document("status", TaskDto.STATUS_SCHEDULING)));

            taskScheduleService.scheduling(taskService.findById(blockedTaskId, admin), admin, false);
            assertThat(seed.findTaskDoc(blockedTaskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
            assertThat(incapableClient.receivedMessages().stream()
                    .noneMatch(m -> m.contains(blockedTaskId.toHexString()))).isTrue();
            assertThat(mongoTemplate.getCollection(COLL_MONITORING_LOGS)
                    .countDocuments(new Document("taskId", blockedTaskId.toHexString()).append("level", "WARN")))
                    .isGreaterThanOrEqualTo(1L);
        }

        String capableAgent = "it-03312-cap-" + suffix;
        registerThrottleCapableAgent(capableAgent);
        ObjectId failSendTaskId = seedMigrateTask("it-03312-sendfail", TaskDto.STATUS_SCHEDULING, conn, conn, admin);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", failSendTaskId),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", capableAgent)
                        .append("accessNodeProcessIdList", List.of(capableAgent))));
        enableThrottlePolicy(failSendTaskId.toHexString());

        Object targetScheduler = AopTestUtils.getUltimateTargetObject(taskScheduleService);
        MessageQueueService originalMq = (MessageQueueService) ReflectionTestUtils.getField(targetScheduler, "messageQueueService");
        AtomicBoolean observedActiveEpochBeforeSendFail = new AtomicBoolean(false);
        MessageQueueService failingMq = mock(MessageQueueService.class);
        doAnswer(inv -> {
            Document policyBeforeFail = mongoTemplate.getCollection(COLL_THROTTLE_POLICY)
                    .find(new Document("taskId", failSendTaskId.toHexString())).first();
            assertThat(policyBeforeFail).isNotNull();
            assertThat(policyBeforeFail.getLong("currentRunEpoch")).isGreaterThan(0L);
            assertThat(policyBeforeFail.getBoolean("protectedRunActive")).isTrue();
            observedActiveEpochBeforeSendFail.set(true);
            throw new RuntimeException("simulated-ws-mq-failure");
        }).when(failingMq).sendMessage(any());
        ReflectionTestUtils.setField(targetScheduler, "messageQueueService", failingMq);
        try {
            RuntimeException ex = assertThrows(RuntimeException.class,
                    () -> taskScheduleService.scheduling(taskService.findById(failSendTaskId, admin), admin, false));
            assertThat(ex.getMessage()).contains("simulated-ws-mq-failure");
            verify(failingMq).sendMessage(any());
        } finally {
            ReflectionTestUtils.setField(targetScheduler, "messageQueueService", originalMq);
        }

        assertThat(observedActiveEpochBeforeSendFail.get()).isTrue();
        Document policyAfterFail = mongoTemplate.getCollection(COLL_THROTTLE_POLICY)
                .find(new Document("taskId", failSendTaskId.toHexString())).first();
        assertThat(policyAfterFail).isNotNull();
        assertThat(policyAfterFail.getLong("currentRunEpoch")).isGreaterThan(0L);
        assertThat(policyAfterFail.getBoolean("protectedRunActive")).isFalse();
        assertThat(policyAfterFail.getString("stopGateStatus")).isEqualTo(TaskThrottlePolicyEntity.STOP_GATE_NONE);
    }

    /**
     * 覆盖口径说明：真实引擎并发启动许可池位于 {@code iengine-app/TapdataTaskScheduler}，归属 Engine 域 {@code ENG-01.2} 覆盖；
     * 本 TM 侧 L2 用例仅验收多任务连续派发至同一引擎后的 WS {@code start} 投递与 HTTP {@code running}/{@code runError} 单任务失败隔离闭环。
     */
    @Test
    @DisplayName("TM-03.3-13: TM 侧多任务派发与单任务异常状态隔离（WS start 全量下发，单任务 HTTP runError 落 error 不影响余任务 running；引擎许可池归 ENG-01.2）")
    void tm033_13_shouldIsolateSingleTaskRunErrorDuringMultiTaskDispatchToSameEngine() throws Exception {
        String agentId = "it-03313-sem-" + suffix;
        seed.seedOnlineWorker(agentId, admin);
        String token = seed.seedAccessToken(admin);
        ObjectId conn = seed.seedConnection(seed.uniqueName("c"), "Mysql", "mysql-pdk", null, admin);

        int totalTasks = 5;
        List<ObjectId> taskIds = new ArrayList<>();
        for (int i = 0; i < totalTasks; i++) {
            taskIds.add(seedMigrateTask("it-03313-t" + i, TaskDto.STATUS_WAIT_START, conn, conn, admin));
        }
        String failTaskHex = taskIds.get(2).toHexString();
        CountDownLatch allCallbacksDone = new CountDownLatch(totalTasks);
        ExecutorService executor = Executors.newFixedThreadPool(totalTasks);
        List<String> claimed = new CopyOnWriteArrayList<>();
        List<Future<?>> callbackFutures = new CopyOnWriteArrayList<>();

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, admin.getExternalUserId())) {
            awaitEngineOnlineRedispatchIdle(agentId);
            engine.registerAutoResponder(
                    msg -> msg.contains("\"opType\":\"start\"") || msg.contains("\"start\""),
                    raw -> {
                        String tid = extractTaskId(raw);
                        if (tid != null && claimed.add(tid)) {
                            callbackFutures.add(executor.submit(() -> {
                                try {
                                    HttpResponse<String> runningResp = httpPostJson(
                                            "/api/Task/running/" + tid + "?agentId=" + agentId, "{}", agentBearerHeaders(token));
                                    assertThat(runningResp.statusCode()).isEqualTo(200);
                                    assertThat(JSON.readTree(runningResp.body()).path("code").asText())
                                            .as("running callback business code for task %s", tid)
                                            .isEqualTo("ok");
                                    if (failTaskHex.equals(tid)) {
                                        HttpResponse<String> errResp = httpPostJson(
                                                "/api/Task/runError/" + tid + "?agentId=" + agentId + "&errMsg=init-fail",
                                                "{}", agentBearerHeaders(token));
                                        assertThat(errResp.statusCode()).isEqualTo(200);
                                        assertThat(JSON.readTree(errResp.body()).path("code").asText())
                                                .as("runError callback business code for task %s", tid)
                                                .isEqualTo("ok");
                                    }
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                } finally {
                                    allCallbacksDone.countDown();
                                }
                            }));
                        }
                        return null;
                    });

            for (ObjectId tid : taskIds) {
                taskService.start(tid, admin);
            }
            assertThat(allCallbacksDone.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(claimed).hasSize(totalTasks);
            assertThat(callbackFutures).hasSize(totalTasks);
            for (Future<?> f : callbackFutures) {
                f.get(15, TimeUnit.SECONDS);
            }

            for (ObjectId tid : taskIds) {
                String expected = failTaskHex.equals(tid.toHexString()) ? TaskDto.STATUS_ERROR : TaskDto.STATUS_RUNNING;
                assertThat(seed.findTaskDoc(tid).getString("status")).isEqualTo(expected);
            }
        } finally {
            executor.shutdownNow();
        }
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

    private static String extractTaskId(String rawWsMessage) {
        Matcher matcher = TASK_ID_JSON.matcher(rawWsMessage);
        return matcher.find() ? matcher.group(1) : null;
    }

    private String seedAgentGroup(String name, List<String> agentIds, UserDetail owner) {
        GroupDto req = new GroupDto();
        req.setName(name);
        String groupId = agentGroupService.createGroup(req, owner).getGroupId();
        mongoTemplate.getCollection(COLL_AGENT_GROUP).updateOne(
                new Document("groupId", groupId),
                new Document("$set", new Document("agentIds", agentIds)
                        .append("user_id", owner.getUserId())
                        .append("customId", owner.getCustomerId())));
        trackedGroupIds.add(groupId);
        return groupId;
    }

    private ObjectId seedConnectionWithGroup(String name, String groupId, String priorityProcessId, UserDetail owner) {
        ObjectId id = seed.seedConnection(name + "-" + suffix, "Mysql", "mysql-pdk", null, owner);
        Document set = new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name())
                .append("accessNodeProcessId", groupId)
                .append("accessNodeProcessIdList", List.of(groupId));
        if (priorityProcessId != null) {
            set.append("priorityProcessId", priorityProcessId);
        }
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(new Document("_id", id), new Document("$set", set));
        return id;
    }

    private ObjectId seedConnectionPinned(String name, String processId, UserDetail owner) {
        ObjectId id = seed.seedConnection(name + "-" + suffix, "Mysql", "mysql-pdk", null, owner);
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("accessNodeType", AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name())
                        .append("accessNodeProcessId", processId)
                        .append("accessNodeProcessIdList", List.of(processId))));
        return id;
    }

    private ObjectId seedMigrateTask(String prefix, String status, ObjectId srcConn, ObjectId tgtConn, UserDetail owner) {
        ObjectId id = seed.seedMigrateTask(seed.uniqueName(prefix), status, srcConn, tgtConn, List.of("orders"), owner);
        trackedTaskIds.add(id);
        return id;
    }

    private void seedFillerRunningTask(String agentId, UserDetail owner) {
        ObjectId id = seed.seedTask(new Document()
                .append("name", seed.uniqueName("filler"))
                .append("syncType", "migrate")
                .append("type", "initial_sync+cdc")
                .append("status", TaskDto.STATUS_RUNNING)
                .append("agentId", agentId)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername()));
        trackedTaskIds.add(id);
    }

    private ObjectId seedUnknownNodeTask(String prefix, String status) {
        UnknownNode unknown = new UnknownNode();
        unknown.setId("unk-1");
        unknown.setName("unk-1");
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

    private void seedWorkerExpire(String userId, UserDetail shareOwner) {
        trackedWorkerExpireUserIds.add(userId);
        mongoTemplate.getCollection(COLL_WORKER_EXPIRE).insertOne(new Document("_id", new ObjectId())
                .append("userId", userId)
                .append("shareUser", shareOwner.getUsername())
                .append("shareTmUserId", shareOwner.getUserId())
                .append("expireTime", new Date(System.currentTimeMillis() + 3_600_000L))
                .append("is_deleted", false));
    }

    private ObjectId seedMetadataWithAvgObjSize(String nodeId, ObjectId connId, String tableName, Object avgObjSize) {
        ObjectId id = new ObjectId();
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", id)
                .append("nodeId", nodeId)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("meta_type", "table")
                .append("qualified_name", "T_" + nodeId + "_" + tableName)
                .append("source", new Document("_id", connId.toHexString()))
                .append("tableAttr", new Document("avgObjSize", avgObjSize))
                .append("is_deleted", false)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));
        return id;
    }

    private ObjectId seedPriorityTag(String value, int priority) {
        ObjectId id = new ObjectId();
        trackedMetadataDefIds.add(id);
        mongoTemplate.getCollection(COLL_METADATA_DEF).insertOne(new Document("_id", id)
                .append("item_type", List.of("dataflow"))
                .append("value", value)
                .append("priority", priority)
                .append("is_deleted", false)
                .append("user_id", admin.getUserId())
                .append("customId", admin.getCustomerId()));
        return id;
    }

    private void attachTag(ObjectId taskId, ObjectId tagId, String tagValue) {
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", taskId),
                new Document("$set", new Document("listtags",
                        List.of(new Document("id", tagId.toHexString()).append("value", tagValue)))));
    }

    private void registerThrottleCapableAgent(String agentId) {
        trackedThrottleAgentIds.add(agentId);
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

    private void enableThrottlePolicy(String taskId) {
        throttlePolicyService.updatePolicy("migrate", taskId, TaskThrottlePolicyUpdateRequest.builder()
                .expectedVersion(0L)
                .phases(Map.of(ThrottlePhase.CDC, ThrottlePhaseLimit.builder()
                        .enabled(true).eventsPerSec(100L).build()))
                .build(), admin);
    }
}
