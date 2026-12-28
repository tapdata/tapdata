package com.tapdata.tm.statemachine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.audit.AuditFinalizer;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.behavior.BehaviorCode;
import com.tapdata.tm.behavior.entity.BehaviorEntity;
import com.tapdata.tm.behavior.service.BehaviorService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.statemachine.config.TaskStateMachineConfig;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.enums.TaskState;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.service.TaskService;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.opentest4j.MultipleFailuresError;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Tag("tm-l1")
class TaskStateMachineMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Autowired
    private StateMachineService stateMachineService;

    @Autowired
    private StateMachine<TaskState, DataFlowEvent> taskMachine;

    @Autowired
    private TaskStateMachineConfig taskStateMachineConfig;

    @Autowired
    private TaskService taskService;

    private UserDetail admin;
    private final List<ObjectId> createdTaskIds = new ArrayList<>();

    @BeforeEach
    void setUpUser() {
        admin = seed.seedAdminUser("it-fsm-" + UUID.randomUUID().toString().substring(0, 8));
        createdTaskIds.clear();
    }

    @AfterEach
    void cleanBehaviors() {
        for (ObjectId taskId : createdTaskIds) {
            mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR)
                    .deleteMany(new Document("attrs.id", taskId));
        }
    }

    @Test
    @DisplayName("TM-02-01: 主干流转 edit→wait_start→scheduling→wait_run→running→stopping→stop/complete 与时间戳落库")
    void tm02_01_shouldExecuteMainLifecycleChainAndPersistTimestamps() throws Exception {
        Date fixedStartTime = new Date(System.currentTimeMillis() - 60_000L);
        long fixedLastStartDate = System.currentTimeMillis() - 50_000L;

        ObjectId stopPathTaskId = seedTask(TaskDto.STATUS_EDIT, doc -> doc
                .append("startTime", fixedStartTime)
                .append("lastStartDate", fixedLastStartDate)
                .append("ldpNewTables", List.of("t_new")));

        assertHttpTransitionOk(stopPathTaskId, "confirm", "edit", "wait_start");
        assertHttpTransitionOk(stopPathTaskId, "start", "wait_start", "scheduling");
        assertHttpTransitionOk(stopPathTaskId, "schedule_success", "scheduling", "wait_run");
        assertHttpTransitionOk(stopPathTaskId, "running", "wait_run", "running");

        Document afterRunning = seed.findTaskDoc(stopPathTaskId);
        assertThat(afterRunning.getDate("schedulingTime")).isNotNull();
        assertThat(afterRunning.getDate("scheduledTime")).isNotNull();
        assertThat(afterRunning.getDate("runningTime")).isNotNull();
        assertThat(afterRunning.get("pingTime")).isInstanceOf(Long.class);
        assertThat(afterRunning.containsKey("ldpNewTables")).isFalse();
        assertThat(afterRunning.getDate("startTime")).isEqualTo(fixedStartTime);
        assertThat(afterRunning.getLong("lastStartDate")).isEqualTo(fixedLastStartDate);

        assertHttpTransitionOk(stopPathTaskId, "stop", "running", "stopping");
        assertHttpTransitionOk(stopPathTaskId, "stopped", "stopping", "stop");

        Document afterStop = seed.findTaskDoc(stopPathTaskId);
        assertThat(afterStop.getDate("stoppingTime")).isNotNull();
        assertThat(afterStop.getDate("stopTime")).isNotNull();
        assertThat(afterStop.getDate("finishTime")).isNull();

        ObjectId completePathTaskId = seedTask(TaskDto.STATUS_RUNNING, doc -> doc
                .append("startTime", fixedStartTime)
                .append("lastStartDate", fixedLastStartDate));
        assertHttpTransitionOk(completePathTaskId, "completed", "running", "complete");
        Document afterComplete = seed.findTaskDoc(completePathTaskId);
        assertThat(afterComplete.getDate("stopTime")).isNotNull();
        assertThat(afterComplete.getDate("finishTime")).isNotNull();
        assertThat(afterComplete.getDate("startTime")).isEqualTo(fixedStartTime);
        assertThat(afterComplete.getLong("lastStartDate")).isEqualTo(fixedLastStartDate);
    }

    @Test
    @DisplayName("TM-02-02: 异常与运维边流转（scheduling_failed/error/renewing/deleting/OVERTIME/FORCE_STOP）")
    void tm02_02_shouldExecuteExceptionAndOpsEdges() throws Exception {
        ObjectId schedFailId = seedTask(TaskDto.STATUS_SCHEDULING, null);
        assertHttpTransitionOk(schedFailId, "schedule_failed", "scheduling", TaskDto.STATUS_SCHEDULE_FAILED);
        assertHttpTransitionOk(schedFailId, "overtime", TaskDto.STATUS_SCHEDULE_FAILED, "scheduling");
        assertHttpTransitionOk(schedFailId, "schedule_success", "scheduling", "wait_run");
        assertHttpTransitionOk(schedFailId, "force_stop", "wait_run", "stop");

        ObjectId errAndRenewId = seedTask(TaskDto.STATUS_RUNNING, doc -> doc.append("scheduleDate", 123456L));
        assertHttpTransitionOk(errAndRenewId, "error", "running", "error");
        Document errDoc = seed.findTaskDoc(errAndRenewId);
        assertThat(errDoc.getDate("errorTime")).isNotNull();
        assertThat(errDoc.getDate("stopTime")).isNotNull();
        assertThat(errDoc.get("scheduleDate")).isNull();

        assertHttpTransitionOk(errAndRenewId, "renew", "error", "renewing");
        assertHttpTransitionOk(errAndRenewId, "renew_delete_failed", "renewing", "renew_failed");
        assertHttpTransitionOk(errAndRenewId, "delete", "renew_failed", "deleting");
        assertHttpTransitionOk(errAndRenewId, "overtime", "deleting", "delete_failed");
    }

    @Test
    @DisplayName("TM-02-03: 非法事件返 Transition.Not.Supported 且文档零修改；跨租户篡改拦截返回 Task.NotFound")
    void tm02_03_shouldRejectIllegalEventAndCrossTenantAccess() throws Exception {
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        ObjectId tenantATaskId = seedTaskForUser(TaskDto.STATUS_EDIT, tenants.tenantA().user(), null);
        Document before = seed.findTaskDoc(tenantATaskId);

        mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", tenantATaskId.toHexString(), "running"),
                        tenants.tenantA().user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Transition.Not.Supported"));
        assertThat(seed.findTaskDoc(tenantATaskId)).isEqualTo(before);

        mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", tenantATaskId.toHexString(), "confirm"),
                        tenants.tenantB().user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.NotFound"));
        assertThat(seed.findTaskDoc(tenantATaskId)).isEqualTo(before);
    }

    @Test
    @DisplayName("TM-03.1-09: WAIT_RUN / RUNNING 落库 Long 类型 pingTime 并彻底 $unset ldpNewTables")
    void tm031_09_shouldPersistEpochMillisPingTimeAndUnsetLdpNewTables() throws Exception {
        ObjectId taskId = seedTask(TaskDto.STATUS_SCHEDULING, doc -> doc.append("ldpNewTables", List.of("tbl_a", "tbl_b")));

        long beforeWaitRun = System.currentTimeMillis();
        assertHttpTransitionOk(taskId, "schedule_success", "scheduling", "wait_run");
        long afterWaitRun = System.currentTimeMillis();

        Document waitRunDoc = seed.findTaskDoc(taskId);
        assertThat(waitRunDoc.getDate("scheduledTime")).isNotNull();
        assertThat(waitRunDoc.get("pingTime")).isInstanceOf(Long.class);
        long waitRunPing = waitRunDoc.getLong("pingTime");
        assertThat(waitRunPing).isBetween(beforeWaitRun - 1000L, afterWaitRun + 1000L);
        assertThat(waitRunDoc.containsKey("ldpNewTables")).isTrue();

        long beforeRunning = System.currentTimeMillis();
        assertHttpTransitionOk(taskId, "running", "wait_run", "running");
        long afterRunning = System.currentTimeMillis();

        Document runningDoc = seed.findTaskDoc(taskId);
        assertThat(runningDoc.getDate("runningTime")).isNotNull();
        assertThat(runningDoc.get("pingTime")).isInstanceOf(Long.class);
        assertThat(runningDoc.getLong("pingTime")).isBetween(beforeRunning - 1000L, afterRunning + 1000L);
        assertThat(runningDoc.containsKey("ldpNewTables")).isFalse();
    }

    @Test
    @DisplayName("TM-03.1-10: ERROR / STOP / COMPLETE 落库时间戳对照且不修改 startTime / lastStartDate")
    void tm031_10_shouldPersistErrorStopCompleteTimestampsWithoutTouchingStartFields() throws Exception {
        Date fixedStart = new Date(System.currentTimeMillis() - 120_000L);
        long fixedLastStart = System.currentTimeMillis() - 90_000L;

        ObjectId errTask = seedTask(TaskDto.STATUS_RUNNING, doc -> doc
                .append("startTime", fixedStart)
                .append("lastStartDate", fixedLastStart)
                .append("scheduleDate", 999999L));
        assertHttpTransitionOk(errTask, "error", "running", "error");
        Document errDoc = seed.findTaskDoc(errTask);
        assertThat(errDoc.getDate("errorTime")).isNotNull();
        assertThat(errDoc.getDate("stopTime")).isNotNull();
        assertThat(errDoc.containsKey("scheduleDate")).isTrue();
        assertThat(errDoc.get("scheduleDate")).isNull();
        assertThat(errDoc.getDate("finishTime")).isNull();
        assertThat(errDoc.getDate("startTime")).isEqualTo(fixedStart);
        assertThat(errDoc.getLong("lastStartDate")).isEqualTo(fixedLastStart);

        ObjectId stopTask = seedTask(TaskDto.STATUS_STOPPING, doc -> doc
                .append("startTime", fixedStart)
                .append("lastStartDate", fixedLastStart)
                .append("scheduleDate", 888888L));
        assertHttpTransitionOk(stopTask, "stopped", "stopping", "stop");
        Document stopDoc = seed.findTaskDoc(stopTask);
        assertThat(stopDoc.getDate("stopTime")).isNotNull();
        assertThat(stopDoc.getDate("errorTime")).isNull();
        assertThat(stopDoc.getDate("finishTime")).isNull();
        assertThat(stopDoc.getLong("scheduleDate")).isEqualTo(888888L);
        assertThat(stopDoc.getDate("startTime")).isEqualTo(fixedStart);
        assertThat(stopDoc.getLong("lastStartDate")).isEqualTo(fixedLastStart);

        ObjectId completeTask = seedTask(TaskDto.STATUS_RUNNING, doc -> doc
                .append("startTime", fixedStart)
                .append("lastStartDate", fixedLastStart));
        assertHttpTransitionOk(completeTask, "completed", "running", "complete");
        Document completeDoc = seed.findTaskDoc(completeTask);
        assertThat(completeDoc.getDate("stopTime")).isNotNull();
        assertThat(completeDoc.getDate("finishTime")).isNotNull();
        assertThat(completeDoc.getDate("errorTime")).isNull();
        assertThat(completeDoc.getDate("startTime")).isEqualTo(fixedStart);
        assertThat(completeDoc.getLong("lastStartDate")).isEqualTo(fixedLastStart);
    }

    @Test
    @DisplayName("TM-03.1-11: STOPPING 全部 5 条收敛边落库（stopped/force_stop/overtime/completed/error）")
    void tm031_11_shouldConvergeAllFiveStoppingEdges() throws Exception {
        Date presetStoppingTime = new Date(System.currentTimeMillis() - 10_000L);

        for (String stopEvent : List.of("stopped", "force_stop", "overtime")) {
            ObjectId id = seedTask(TaskDto.STATUS_STOPPING, doc -> doc.append("stoppingTime", presetStoppingTime));
            assertHttpTransitionOk(id, stopEvent, "stopping", "stop");
            Document persisted = seed.findTaskDoc(id);
            assertThat(persisted.getDate("stopTime")).isNotNull();
            assertThat(persisted.getDate("finishTime")).isNull();
        }

        ObjectId completeId = seedTask(TaskDto.STATUS_STOPPING, doc -> doc.append("stoppingTime", presetStoppingTime));
        assertHttpTransitionOk(completeId, "completed", "stopping", "complete");
        Document completeDoc = seed.findTaskDoc(completeId);
        assertThat(completeDoc.getDate("stopTime")).isNotNull();
        assertThat(completeDoc.getDate("finishTime")).isNotNull();

        ObjectId errorId = seedTask(TaskDto.STATUS_STOPPING, doc -> doc
                .append("stoppingTime", presetStoppingTime)
                .append("scheduleDate", 555555L));
        assertHttpTransitionOk(errorId, "error", "stopping", "error");
        Document errorDoc = seed.findTaskDoc(errorId);
        assertThat(errorDoc.getDate("errorTime")).isNotNull();
        assertThat(errorDoc.getDate("stopTime")).isNotNull();
        assertThat(errorDoc.get("scheduleDate")).isNull();
    }

    @Test
    @DisplayName("TM-03.1-12: 全部 13 条自环幂等边落库与 running+running 刷新 pingTime / $unset ldpNewTables")
    void tm031_12_shouldVerifyAll13SelfLoopEdgesAndRunningPingRefresh() throws Exception {
        long oldPing = System.currentTimeMillis() - 30_000L;
        Date oldRunningTime = new Date(oldPing);
        ObjectId runningId = seedTask(TaskDto.STATUS_RUNNING, doc -> doc
                .append("pingTime", oldPing)
                .append("runningTime", oldRunningTime)
                .append("ldpNewTables", List.of("delta_tbl")));
        assertHttpTransitionOk(runningId, "running", "running", "running");
        Document refreshedRunning = seed.findTaskDoc(runningId);
        assertThat(refreshedRunning.getLong("pingTime")).isGreaterThan(oldPing);
        assertThat(refreshedRunning.getDate("runningTime")).isAfter(oldRunningTime);
        assertThat(refreshedRunning.containsKey("ldpNewTables")).isFalse();

        List<String[]> timestampedSelfLoops = List.of(
                new String[]{TaskDto.STATUS_ERROR, "confirm"},
                new String[]{TaskDto.STATUS_ERROR, "error"},
                new String[]{TaskDto.STATUS_STOP, "confirm"},
                new String[]{TaskDto.STATUS_STOP, "stopped"},
                new String[]{TaskDto.STATUS_STOP, "force_stop"},
                new String[]{TaskDto.STATUS_COMPLETE, "confirm"},
                new String[]{TaskDto.STATUS_COMPLETE, "completed"}
        );
        for (String[] pair : timestampedSelfLoops) {
            ObjectId id = seedTask(pair[0], null);
            assertHttpTransitionOk(id, pair[1], pair[0], pair[0]);
            assertThat(seed.findTaskDoc(id).getString("status")).isEqualTo(pair[0]);
        }

        List<String[]> noTimestampSelfLoops = List.of(
                new String[]{TaskDto.STATUS_WAIT_START, "confirm"},
                new String[]{TaskDto.STATUS_SCHEDULE_FAILED, "confirm"},
                new String[]{TaskDto.STATUS_SCHEDULE_FAILED, "schedule_failed"},
                new String[]{TaskDto.STATUS_RENEW_FAILED, "confirm"},
                new String[]{TaskDto.STATUS_RENEW_FAILED, "renew_delete_failed"}
        );
        List<Executable> selfLoopAssertions = new ArrayList<>();
        for (String[] pair : noTimestampSelfLoops) {
            ObjectId id = seedTask(pair[0], null);
            String body = mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", id.toHexString(), pair[1]), admin))
                    .andExpect(status().isOk())
                    .andReturn()
                    .getResponse()
                    .getContentAsString();
            assertThat(seed.findTaskDoc(id).getString("status")).isEqualTo(pair[0]);
            JsonNode root = JSON.readTree(body);
            String topCode = root.path("code").asText();
            JsonNode data = root.path("data");
            String dataCode = data.path("code").asText();
            String dataMsg = data.path("message").asText();
            String edgeLabel = pair[0] + "+" + pair[1];
            assertThat(data.path("before").asText()).as("%s before", edgeLabel).isEqualTo(pair[0]);
            assertThat(data.path("after").asText()).as("%s after", edgeLabel).isEqualTo(pair[0]);
            selfLoopAssertions.add(() -> {
                assertThat(topCode)
                        .as("self-loop [%s] HTTP code must be ok", edgeLabel)
                        .isEqualTo("ok");
                assertThat(dataCode)
                        .as("self-loop [%s] data.code must be ok (message=%s)", edgeLabel, dataMsg)
                        .isEqualTo("ok");
            });
        }
        ItAssertions.expectKnownDefect(
                "tapdata/tapdata-baseit#13/TM-DEF-30",
                "TaskStateMachineConfig#commonAction(L159) 对无时间戳自环边按 modifiedCount==0 误判 CAS 失败返回 fail",
                AssertionError.class,
                err -> err instanceof MultipleFailuresError mfe
                        && mfe.getFailures().size() == noTimestampSelfLoops.size()
                        && mfe.getFailures().stream().allMatch(f -> f.getMessage() != null
                                && f.getMessage().contains("data.code must be ok (message=update status failed)")
                                && f.getMessage().contains("expected: \"ok\"")
                                && f.getMessage().contains("but was: \"fail\"")),
                () -> assertAll("5 no-timestamp self-loop edges", selfLoopAssertions)
        );
    }

    @Test
    @DisplayName("TM-03.1-13: SCHEDULING 四类回落边与 error / schedule_success 落库全覆盖")
    void tm031_13_shouldCoverAllSchedulingOutboundEdges() throws Exception {
        for (String failEvent : List.of("stop", "force_stop", "schedule_failed", "overtime")) {
            ObjectId id = seedTask(TaskDto.STATUS_SCHEDULING, null);
            assertHttpTransitionOk(id, failEvent, "scheduling", TaskDto.STATUS_SCHEDULE_FAILED);
        }

        ObjectId errId = seedTask(TaskDto.STATUS_SCHEDULING, null);
        assertHttpTransitionOk(errId, "error", "scheduling", "error");

        ObjectId okId = seedTask(TaskDto.STATUS_SCHEDULING, null);
        assertHttpTransitionOk(okId, "schedule_success", "scheduling", "wait_run");
        Document waitRunDoc = seed.findTaskDoc(okId);
        assertThat(waitRunDoc.get("pingTime")).isInstanceOf(Long.class);
        assertThat(waitRunDoc.getDate("scheduledTime")).isNotNull();
    }

    @Test
    @DisplayName("TM-03.1-14: WAITING_RUN 与 RUNNING 重调度边落库（overtime/schedule_restart/exit）")
    void tm031_14_shouldCoverWaitingRunAndRunningRescheduleEdges() throws Exception {
        List<String[]> pairs = List.of(
                new String[]{TaskDto.STATUS_WAIT_RUN, "overtime"},
                new String[]{TaskDto.STATUS_WAIT_RUN, "schedule_restart"},
                new String[]{TaskDto.STATUS_RUNNING, "overtime"},
                new String[]{TaskDto.STATUS_RUNNING, "exit"}
        );
        for (String[] pair : pairs) {
            Date oldSchedulingTime = new Date(System.currentTimeMillis() - 60_000L);
            ObjectId id = seedTask(pair[0], doc -> doc.append("schedulingTime", oldSchedulingTime));
            assertHttpTransitionOk(id, pair[1], pair[0], "scheduling");
            assertThat(seed.findTaskDoc(id).getDate("schedulingTime")).isAfter(oldSchedulingTime);
        }
    }

    @Test
    @DisplayName("TM-03.1-15: RENEWING 与 RENEW_FAILED 重置子状态机全部合法边落库")
    void tm031_15_shouldCoverAllRenewingAndRenewFailedEdges() throws Exception {
        for (String source : List.of(
                TaskDto.STATUS_WAIT_START,
                TaskDto.STATUS_SCHEDULE_FAILED,
                TaskDto.STATUS_ERROR,
                TaskDto.STATUS_STOP,
                TaskDto.STATUS_COMPLETE)) {
            ObjectId id = seedTask(source, null);
            assertHttpTransitionOk(id, "renew", source, "renewing");
        }

        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEWING, null), "renew_delete_success", "renewing", "wait_start");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEWING, null), "renew_delete_failed", "renewing", "renew_failed");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEWING, null), "overtime", "renewing", "renew_failed");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEWING, null), "error", "renewing", "error");

        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEW_FAILED, null), "renew", "renew_failed", "renewing");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEW_FAILED, null), "delete", "renew_failed", "deleting");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_RENEW_FAILED, null), "error", "renew_failed", "error");
    }

    @Test
    @DisplayName("TM-03.1-16: DELETING 入边/出边与 DELETE_FAILED 全部 18 事件精确返 Transition.Not.Found")
    void tm031_16_shouldCoverDeletingEdgesAndDeleteFailed18NotFound() throws Exception {
        for (String deletableState : List.of(
                TaskDto.STATUS_EDIT,
                TaskDto.STATUS_WAIT_START,
                TaskDto.STATUS_SCHEDULE_FAILED,
                TaskDto.STATUS_ERROR,
                TaskDto.STATUS_STOP,
                TaskDto.STATUS_RENEW_FAILED,
                TaskDto.STATUS_COMPLETE)) {
            ObjectId id = seedTask(deletableState, null);
            assertHttpTransitionOk(id, "delete", deletableState, "deleting");
        }

        assertHttpTransitionOk(seedTask(TaskDto.STATUS_DELETING, null), "renew_delete_failed", "deleting", "delete_failed");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_DELETING, null), "overtime", "deleting", "delete_failed");
        assertHttpTransitionOk(seedTask(TaskDto.STATUS_DELETING, null), "error", "deleting", "error");

        ObjectId deleteFailedId = seedTask(TaskDto.STATUS_DELETE_FAILED, null);
        Document before = seed.findTaskDoc(deleteFailedId);
        int checked = 0;
        for (DataFlowEvent event : DataFlowEvent.values()) {
            mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", deleteFailedId.toHexString(), event.getName()), admin))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code").value("Transition.Not.Found"));
            checked++;
        }
        assertThat(checked).isEqualTo(18);
        assertThat(seed.findTaskDoc(deleteFailedId)).isEqualTo(before);
    }

    @Test
    @DisplayName("TM-03.1-17: 13 个有出边状态其余 165 个非法组合真 Mongo 全量回归零变动")
    void tm031_17_shouldRejectAll165IllegalTransitionsAcross13StatesInRealMongo() throws Exception {
        Map<TaskState, Set<DataFlowEvent>> validEvents = new EnumMap<>(TaskState.class);
        StateMachineExecutor<TaskState, DataFlowEvent> refExecutor = new StateMachineExecutor<>();
        refExecutor.initStateTransition(new TaskStateMachineConfig(), null);
        refExecutor.getStateTransitionMap().forEach((state, map) -> validEvents.put(state, map.keySet()));

        int illegalChecked = 0;
        for (TaskState state : TaskState.values()) {
            if (state == TaskState.DELETE_FAILED) {
                continue;
            }
            ObjectId taskId = seedTask(state.getName(), null);
            Document snapshotBefore = seed.findTaskDoc(taskId);
            Set<DataFlowEvent> allowed = validEvents.getOrDefault(state, Set.of());

            for (DataFlowEvent event : DataFlowEvent.values()) {
                if (allowed.contains(event)) {
                    continue;
                }
                mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", taskId.toHexString(), event.getName()), admin))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.code").value("Transition.Not.Supported"));
                illegalChecked++;
            }
            assertThat(seed.findTaskDoc(taskId)).as("state %s must remain untouched", state).isEqualTo(snapshotBefore);
        }
        assertThat(illegalChecked).isEqualTo(165);
    }

    @Test
    @DisplayName("TM-03.1-18: 未知事件名与不存在任务 ID 的精确错误码契约")
    void tm031_18_shouldReturnExactErrorsForUnknownEventAndMissingTask() throws Exception {
        ObjectId validTaskId = seedTask(TaskDto.STATUS_EDIT, null);

        BizException unknownEventEx = assertThrows(BizException.class,
                () -> stateMachineService.executeAboutTask(validTaskId.toHexString(), "unknown_event", admin));
        assertThat(unknownEventEx.getErrorCode()).isEqualTo("SystemError");
        assertThat(unknownEventEx.getMessage()).contains("task event[unknown_event] does not exist");

        mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", validTaskId.toHexString(), "unknown_event"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("SystemError"))
                .andExpect(jsonPath("$.message").value("System error: task event[unknown_event] does not exist"));

        ObjectId missingTaskId = new ObjectId();
        BizException missingEx = assertThrows(BizException.class,
                () -> stateMachineService.executeAboutTask(missingTaskId, DataFlowEvent.START, admin));
        assertThat(missingEx.getErrorCode()).isEqualTo("Task.NotFound");

        mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", missingTaskId.toHexString(), "start"), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("Task.NotFound"));
    }

    @Test
    @DisplayName("TM-03.1-19: 并发状态迁移 CAS 竞争仅 1 胜（modifiedCount=1 vs update status failed）")
    void tm031_19_shouldAllowOnlyOneWinnerOnConcurrentStartCas() throws Exception {
        ObjectId taskId = seedTask(TaskDto.STATUS_WAIT_START, null);
        TaskDto snapshot1 = taskService.findById(taskId, admin);
        TaskDto snapshot2 = taskService.findById(taskId, admin);
        assertThat(snapshot1).isNotNull();
        assertThat(snapshot2).isNotNull();

        CyclicBarrier barrier = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<StateMachineResult> f1 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return stateMachineService.executeAboutTask(snapshot1, DataFlowEvent.START, admin);
            });
            Future<StateMachineResult> f2 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return stateMachineService.executeAboutTask(snapshot2, DataFlowEvent.START, admin);
            });

            List<StateMachineResult> results = List.of(f1.get(10, TimeUnit.SECONDS), f2.get(10, TimeUnit.SECONDS));
            long okCount = results.stream().filter(StateMachineResult::isOk).count();
            long failCount = results.stream().filter(StateMachineResult::isFail).count();
            assertThat(okCount).isEqualTo(1);
            assertThat(failCount).isEqualTo(1);

            StateMachineResult winner = results.stream().filter(StateMachineResult::isOk).findFirst().orElseThrow();
            StateMachineResult loser = results.stream().filter(StateMachineResult::isFail).findFirst().orElseThrow();
            assertThat(winner.getModifiedCount()).isEqualTo(1L);
            assertThat(winner.getBefore()).isEqualTo(TaskDto.STATUS_WAIT_START);
            assertThat(winner.getAfter()).isEqualTo(TaskDto.STATUS_SCHEDULING);
            assertThat(loser.getMessage()).isEqualTo("update status failed");
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("TM-03.1-20: commonAction 租户隔离、BehaviorCode.taskStatusChange 记录源态且埋点异常不阻断落库")
    void tm031_20_shouldEnforceTenantIsolationAndSourceStatusBehaviorTraceAndSwallowTraceFailure() throws Exception {
        MultiTenantAuthFixture.TwoTenants tenants = auth.twoIsolatedTenants();
        ObjectId taskId = seedTaskForUser(TaskDto.STATUS_EDIT, tenants.tenantA().user(), null);

        BizException crossTenantEx = assertThrows(BizException.class,
                () -> stateMachineService.executeAboutTask(taskId, DataFlowEvent.CONFIRM, tenants.tenantB().user()));
        assertThat(crossTenantEx.getErrorCode()).isEqualTo("Task.NotFound");
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_EDIT);

        StateMachineResult ok = stateMachineService.executeAboutTask(taskId, DataFlowEvent.CONFIRM, tenants.tenantA().user());
        assertThat(ok.isOk()).isTrue();
        assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_WAIT_START);

        Document behaviorDoc = mongoTemplate.getCollection(TmTestData.COLL_BEHAVIOR)
                .find(new Document("attrs.id", taskId).append("code", BehaviorCode.taskStatusChange.name()))
                .first();
        assertThat(behaviorDoc).isNotNull();
        Document attrs = behaviorDoc.get("attrs", Document.class);
        assertThat(attrs.getString("status")).isEqualTo(TaskDto.STATUS_EDIT);

        Object targetConfig = AopTestUtils.getUltimateTargetObject(taskStateMachineConfig);
        BehaviorService originalBehaviorService =
                (BehaviorService) ReflectionTestUtils.getField(targetConfig, "behaviorService");
        BehaviorService throwingBehavior = mock(BehaviorService.class);
        doThrow(new RuntimeException("simulated behavior store outage"))
                .when(throwingBehavior).trace(any(BehaviorEntity.class), any());
        ReflectionTestUtils.setField(targetConfig, "behaviorService", throwingBehavior);
        try {
            StateMachineResult afterFailure = stateMachineService.executeAboutTask(
                    taskId, DataFlowEvent.START, tenants.tenantA().user());
            assertThat(afterFailure.isOk()).isTrue();
            assertThat(seed.findTaskDoc(taskId).getString("status")).isEqualTo(TaskDto.STATUS_SCHEDULING);
        } finally {
            ReflectionTestUtils.setField(targetConfig, "behaviorService", originalBehaviorService);
        }
    }

    @Test
    @DisplayName("TM-03.1-21: executeAboutTask 异步日志/审计与 updateTaskRecordStatus 成败契约")
    void tm031_21_shouldInvokeAsyncLogAuditAndRecordStatusOnSuccessAndRollbackOnCasFail() {
        MonitoringLogsService spyLogs = mock(MonitoringLogsService.class);
        AuditFinalizer spyAudit = mock(AuditFinalizer.class);
        TaskService spyTaskSvc = mock(TaskService.class);

        List<String> recordedStatuses = new CopyOnWriteArrayList<>();
        AtomicInteger logCalls = new AtomicInteger(0);
        doAnswer(inv -> {
            logCalls.incrementAndGet();
            return null;
        }).when(spyLogs).taskStateMachineLog(any(), any(), any(), any(), anyLong());
        doAnswer(inv -> {
            recordedStatuses.add(inv.getArgument(1));
            return null;
        }).when(spyTaskSvc).updateTaskRecordStatus(any(TaskDto.class), any(String.class), any(UserDetail.class));

        StateMachineService isolated = new StateMachineService();
        ReflectionTestUtils.setField(isolated, "taskMachine", taskMachine);
        ReflectionTestUtils.setField(isolated, "taskService", spyTaskSvc);
        ReflectionTestUtils.setField(isolated, "monitoringLogsService", spyLogs);
        ReflectionTestUtils.setField(isolated, "auditFinalizer", spyAudit);

        ObjectId taskId = seedTask(TaskDto.STATUS_WAIT_START, null);
        TaskDto liveDto = taskService.findById(taskId, admin);
        TaskDto staleDto = taskService.findById(taskId, admin);
        assertThat(liveDto).isNotNull();
        assertThat(staleDto).isNotNull();

        StateMachineResult successRes = isolated.executeAboutTask(liveDto, DataFlowEvent.START, admin);
        assertThat(successRes.isOk()).isTrue();
        ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                () -> logCalls.get() >= 1 && recordedStatuses.size() >= 1,
                "等待成功迁移异步回调完成");
        verify(spyLogs).taskStateMachineLog(eq(liveDto), eq(admin), eq(DataFlowEvent.START), eq(successRes), anyLong());
        verify(spyAudit).onTaskStatus("task", taskId.toHexString(), liveDto.getName(), TaskDto.STATUS_SCHEDULING);
        verify(spyAudit).onTaskStatus("live_cache", taskId.toHexString(), liveDto.getName(), TaskDto.STATUS_SCHEDULING);
        assertThat(recordedStatuses).containsExactly(TaskDto.STATUS_SCHEDULING);

        clearInvocations(spyAudit);
        StateMachineResult failRes = isolated.executeAboutTask(staleDto, DataFlowEvent.START, admin);
        assertThat(failRes.isFail()).isTrue();
        ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                () -> logCalls.get() >= 2 && recordedStatuses.size() >= 2,
                "等待 CAS 失败异步回调完成");
        verify(spyLogs).taskStateMachineLog(eq(staleDto), eq(admin), eq(DataFlowEvent.START), eq(failRes), anyLong());
        verifyNoInteractions(spyAudit);
        assertThat(recordedStatuses).containsExactly(TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_START);
    }

    private void assertHttpTransitionOk(ObjectId taskId, String event, String expectedBefore, String expectedAfter) throws Exception {
        mockMvc.perform(asUser(get("/api/state/task/{id}/{event}", taskId.toHexString(), event), admin))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value("ok"))
                .andExpect(jsonPath("$.data.code").value("ok"))
                .andExpect(jsonPath("$.data.before").value(expectedBefore))
                .andExpect(jsonPath("$.data.after").value(expectedAfter));
        Document persisted = seed.findTaskDoc(taskId);
        assertThat(persisted).isNotNull();
        assertThat(persisted.getString("status")).isEqualTo(expectedAfter);
    }

    private ObjectId seedTask(String status, java.util.function.Consumer<Document> customizer) {
        return seedTaskForUser(status, admin, customizer);
    }

    private ObjectId seedTaskForUser(String status, UserDetail owner, java.util.function.Consumer<Document> customizer) {
        Document doc = new Document()
                .append("name", seed.uniqueName("fsm-" + status))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", "initial_sync+cdc")
                .append("status", status)
                .append("user_id", owner.getUserId())
                .append("customId", owner.getCustomerId())
                .append("createUser", owner.getUsername());
        if (customizer != null) {
            customizer.accept(doc);
        }
        ObjectId id = seed.seedTask(doc);
        createdTaskIds.add(id);
        return id;
    }
}
