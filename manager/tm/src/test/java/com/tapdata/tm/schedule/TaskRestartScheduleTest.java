package com.tapdata.tm.schedule;

import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.constant.SyncStatus;
import com.tapdata.tm.task.service.TaskScheduleService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * @author <a href="mailto:harsen_lin@163.com">Harsen</a>
 * @version v1.0 2024/2/19 17:52 Create
 */
public class TaskRestartScheduleTest {

    TaskRestartSchedule taskRestartSchedule;

    @BeforeEach
    void setUp() {
        taskRestartSchedule = new TaskRestartSchedule();
    }

    @Nested
    class WaitRunTaskTest {
        @Test
        void testWaitRunTaskPositive() {
            String userId = "test-user-id";
            TaskDto taskDto = new TaskDto();
            taskDto.setUserId(userId);
            taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
            taskDto.setSyncStatus(SyncStatus.NORMAL);
            taskDto.setScheduledTime(new Date(System.currentTimeMillis() - 40000));
            List<TaskDto> all = new ArrayList<>();
            all.add(taskDto);

            SettingsService settingsService = mock(SettingsService.class);
            taskRestartSchedule.setSettingsService(settingsService);
            TaskService taskService = mock(TaskService.class);
            when(taskService.findAll(any(Query.class))).thenReturn(all);
            taskRestartSchedule.setTaskService(taskService);

            MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
            taskRestartSchedule.setMonitoringLogsService(monitoringLogsService);

            StateMachineService stateMachineService = mock(StateMachineService.class);
            taskRestartSchedule.setStateMachineService(stateMachineService);
            when(stateMachineService.executeAboutTask(any(TaskDto.class), any(), any())).thenReturn(StateMachineResult.ok());

            TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);
            taskRestartSchedule.setTaskScheduleService(taskScheduleService);

            UserService userService = mock(UserService.class);
            List<UserDetail> userDetails = new ArrayList<>();
            UserDetail userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn(userId);
            userDetails.add(userDetail);
            when(userService.getUserByIdList(anyList())).thenReturn(userDetails);
            taskRestartSchedule.setUserService(userService);

            // Test positive case
            // Verify that the taskScheduleService methods are called
            // Verify that the stateMachineService method is executed
            // Assert the correctness of the code logic
            taskRestartSchedule.waitRunTask();

            verify(stateMachineService, times(1)).executeAboutTask(any(TaskDto.class), any(DataFlowEvent.class), any(UserDetail.class));
            verify(taskScheduleService, times(1)).scheduling(any(), any(),any());
        }

        @Test
        void testWaitRunTaskReschedulesWhenAgentAlive() {
            // A wait_run task that exceeds the task heartbeat timeout should be rolled back
            // and rescheduled instead of resending START directly.
            String userId = "test-user-id";
            String agentId = "test-agent-id";

            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            taskDto.setUserId(userId);
            taskDto.setAgentId(agentId);
            taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
            taskDto.setSyncStatus(SyncStatus.NORMAL);
            taskDto.setScheduledTime(new Date(System.currentTimeMillis() - 40000));
            List<TaskDto> all = new ArrayList<>();
            all.add(taskDto);

            SettingsService settingsService = mock(SettingsService.class);
            taskRestartSchedule.setSettingsService(settingsService);
            TaskService taskService = mock(TaskService.class);
            when(taskService.findAll(any(Query.class))).thenReturn(all);
            taskRestartSchedule.setTaskService(taskService);

            MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
            taskRestartSchedule.setMonitoringLogsService(monitoringLogsService);

            StateMachineService stateMachineService = mock(StateMachineService.class);
            taskRestartSchedule.setStateMachineService(stateMachineService);
            when(stateMachineService.executeAboutTask(any(TaskDto.class), eq(DataFlowEvent.OVERTIME), any(UserDetail.class))).thenReturn(StateMachineResult.ok());

            TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);
            taskRestartSchedule.setTaskScheduleService(taskScheduleService);

            UserService userService = mock(UserService.class);
            List<UserDetail> userDetails = new ArrayList<>();
            UserDetail userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn(userId);
            userDetails.add(userDetail);
            when(userService.getUserByIdList(anyList())).thenReturn(userDetails);
            taskRestartSchedule.setUserService(userService);

            WorkerService workerService = mock(WorkerService.class);
            WorkerDto worker = new WorkerDto();
            worker.setProcessId(agentId);
            worker.setPingTime(System.currentTimeMillis() - 1000L);
            when(workerService.findByProcessId(eq(agentId), any(UserDetail.class), any(), any())).thenReturn(worker);
            when(workerService.isAgentTimeout(anyLong())).thenReturn(false);
            taskRestartSchedule.setWorkerService(workerService);

            taskRestartSchedule.waitRunTask();

            verify(stateMachineService, times(1)).executeAboutTask(taskDto, DataFlowEvent.OVERTIME, userDetail);
            verify(taskScheduleService, times(1)).scheduling(taskDto, userDetail, true);
            verify(taskScheduleService, never()).sendStartMsg(anyString(), anyString(), any(UserDetail.class));
        }

        @Test
        void testWaitRunTaskNegative() {
            List<TaskDto> all = new ArrayList<>();

            // waitRunTask reads getHeartExpire() at the top before checking the result list,
            // so settingsService must be present even when the list is empty.
            SettingsService settingsService = mock(SettingsService.class);
            taskRestartSchedule.setSettingsService(settingsService);

            TaskService taskService = mock(TaskService.class);
            when(taskService.findAll(any(Query.class))).thenReturn(all);
            taskRestartSchedule.setTaskService(taskService);

            MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
            taskRestartSchedule.setMonitoringLogsService(monitoringLogsService);

            StateMachineService stateMachineService = mock(StateMachineService.class);
            taskRestartSchedule.setStateMachineService(stateMachineService);

            TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);
            taskRestartSchedule.setTaskScheduleService(taskScheduleService);

            // Test negative case where the list is empty
            // Ensure that no methods are called
            taskRestartSchedule.waitRunTask();

            verifyNoInteractions(monitoringLogsService);
            verifyNoInteractions(stateMachineService);
            verifyNoInteractions(taskScheduleService);
        }
    }

    @Nested
    class skipCloudEngineOfflineTest {
        WorkerService workerService;

        @BeforeEach
        void setUp() {
            taskRestartSchedule = new TaskRestartSchedule();
            workerService = mock(WorkerService.class);
            taskRestartSchedule.setWorkerService(workerService);
        }

        @Test
        void testEngineOnline() {
            // 模拟数据
            String agentId = "test-agent-id";
            UserDetail user = mock(UserDetail.class);
            doReturn("online").when(workerService).checkUsedAgent(eq(agentId), eq(user));

            assertFalse(taskRestartSchedule.skipCloudEngineOffline(agentId, user));
        }

        @Test
        void testEngineOffline() {
            // 模拟数据
            String agentId = "test-agent-id";
            UserDetail user = mock(UserDetail.class);
            doReturn("offline").when(workerService).checkUsedAgent(eq(agentId), eq(user));

            assertTrue(taskRestartSchedule.skipCloudEngineOffline(agentId, user));
        }
    }

    @Nested
    class SchedulingTaskTest {
        String userId = "test-user-id";
        String agentId = "test-agent-id";
        UserDetail userDetail;
        TaskService taskService;
        TaskScheduleService taskScheduleService;
        StateMachineService stateMachineService;

        private TaskDto schedulingTask() {
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            taskDto.setUserId(userId);
            taskDto.setAgentId(agentId);
            taskDto.setStatus(TaskDto.STATUS_SCHEDULING);
            taskDto.setSyncStatus(SyncStatus.NORMAL);
            taskDto.setSchedulingTime(new Date(System.currentTimeMillis() - 40000));
            return taskDto;
        }

        // taskActiveCount: result of taskService.count(...) probing task.pingTime freshness.
        // 0 => engine is NOT executing the task; >0 => engine is actively pinging it.
        private void wire(TaskDto taskDto, long taskActiveCount) {
            List<TaskDto> all = new ArrayList<>();
            all.add(taskDto);

            // settingsService unstubbed: isCloud()->null->DAAS(non-cloud); getHeartExpire->default
            SettingsService settingsService = mock(SettingsService.class);
            taskRestartSchedule.setSettingsService(settingsService);

            taskService = mock(TaskService.class);
            when(taskService.findAll(any(Query.class))).thenReturn(all);
            when(taskService.count(any(Query.class))).thenReturn(taskActiveCount);
            taskRestartSchedule.setTaskService(taskService);

            MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
            taskRestartSchedule.setMonitoringLogsService(monitoringLogsService);

            stateMachineService = mock(StateMachineService.class);
            when(stateMachineService.executeAboutTask(any(TaskDto.class), any(), any())).thenReturn(StateMachineResult.ok());
            taskRestartSchedule.setStateMachineService(stateMachineService);

            taskScheduleService = mock(TaskScheduleService.class);
            taskRestartSchedule.setTaskScheduleService(taskScheduleService);

            TransformSchemaService transformSchema = mock(TransformSchemaService.class);
            taskRestartSchedule.setTransformSchema(transformSchema);

            UserService userService = mock(UserService.class);
            userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn(userId);
            List<UserDetail> userDetails = new ArrayList<>();
            userDetails.add(userDetail);
            when(userService.getUserByIdList(anyList())).thenReturn(userDetails);
            taskRestartSchedule.setUserService(userService);

            // The engine PROCESS is alive (this is the stuck scenario): worker heartbeat is fresh.
            WorkerService workerService = mock(WorkerService.class);
            WorkerDto worker = new WorkerDto();
            worker.setProcessId(agentId);
            worker.setPingTime(System.currentTimeMillis() - 1000L);
            when(workerService.findByProcessId(eq(agentId), any(UserDetail.class), any(), any())).thenReturn(worker);
            when(workerService.isAgentTimeout(anyLong())).thenReturn(false);
            taskRestartSchedule.setWorkerService(workerService);
        }

        @Test
        void testReschedulesWhenAgentAliveButNotRunningTask() {
            // Engine process alive but NOT executing the task (task.pingTime stale -> count 0):
            // TM must re-dispatch the task and must NOT mark it schedule_failed.
            TaskDto taskDto = schedulingTask();
            wire(taskDto, 0L);

            taskRestartSchedule.schedulingTask();

            verify(taskScheduleService, times(1)).scheduling(taskDto, userDetail, true);
            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), eq(DataFlowEvent.SCHEDULE_FAILED), any(UserDetail.class));
        }

        @Test
        void testSkipsWhenAgentRunningTask() {
            // Engine IS executing the task (fresh task.pingTime -> count > 0): do not re-dispatch.
            TaskDto taskDto = schedulingTask();
            wire(taskDto, 1L);

            taskRestartSchedule.schedulingTask();

            verify(taskScheduleService, never()).scheduling(any(), any(), any());
            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), eq(DataFlowEvent.SCHEDULE_FAILED), any(UserDetail.class));
        }
    }

    @Nested
    class EngineRestartNeedStartTaskTest {
        String userId = "test-user-id";
        String agentId = "test-agent-id";
        UserDetail userDetail;
        TaskService taskService;
        TaskScheduleService taskScheduleService;
        StateMachineService stateMachineService;

        private TaskDto runningTask() {
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            taskDto.setUserId(userId);
            taskDto.setAgentId(agentId);
            taskDto.setStatus(TaskDto.STATUS_RUNNING);
            taskDto.setSyncStatus(SyncStatus.NORMAL);
            return taskDto;
        }

        private void wire(TaskDto taskDto, long taskActiveCount) {
            List<TaskDto> all = new ArrayList<>();
            all.add(taskDto);

            SettingsService settingsService = mock(SettingsService.class);
            taskRestartSchedule.setSettingsService(settingsService);

            taskService = mock(TaskService.class);
            when(taskService.findAll(any(Query.class))).thenReturn(all);
            when(taskService.count(any(Query.class))).thenReturn(taskActiveCount);
            taskRestartSchedule.setTaskService(taskService);

            MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
            taskRestartSchedule.setMonitoringLogsService(monitoringLogsService);

            stateMachineService = mock(StateMachineService.class);
            when(stateMachineService.executeAboutTask(any(TaskDto.class), any(), any())).thenReturn(StateMachineResult.ok());
            taskRestartSchedule.setStateMachineService(stateMachineService);

            taskScheduleService = mock(TaskScheduleService.class);
            taskRestartSchedule.setTaskScheduleService(taskScheduleService);

            TransformSchemaService transformSchema = mock(TransformSchemaService.class);
            taskRestartSchedule.setTransformSchema(transformSchema);

            UserService userService = mock(UserService.class);
            userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn(userId);
            List<UserDetail> userDetails = new ArrayList<>();
            userDetails.add(userDetail);
            when(userService.getUserByIdList(anyList())).thenReturn(userDetails);
            taskRestartSchedule.setUserService(userService);

            // worker process alive AND available in the system (so a reschedule target exists)
            WorkerService workerService = mock(WorkerService.class);
            WorkerDto worker = new WorkerDto();
            worker.setProcessId(agentId);
            worker.setPingTime(System.currentTimeMillis() - 1000L);
            when(workerService.findByProcessId(eq(agentId), any(UserDetail.class), any(), any())).thenReturn(worker);
            when(workerService.isAgentTimeout(anyLong())).thenReturn(false);
            Worker availWorker = new Worker();
            availWorker.setUserId(userId);
            availWorker.setProcessId(agentId);
            List<Worker> avail = new ArrayList<>();
            avail.add(availWorker);
            when(workerService.findAvailableAgentBySystem(anyList())).thenReturn(avail);
            taskRestartSchedule.setWorkerService(workerService);

            MetadataDefinitionService metadataDefinitionService = mock(MetadataDefinitionService.class);
            when(metadataDefinitionService.orderTaskByTagPriority(anyList()))
                    .thenAnswer(invocation -> invocation.getArgument(0));
            taskRestartSchedule.setMetadataDefinitionService(metadataDefinitionService);
        }

        @Test
        void testReschedulesRunningTaskWhenAgentNotPingingTask() {
            // running task whose pingTime is stale (in the result set) and the engine is NOT
            // pinging it (count 0) -> must OVERTIME + reschedule even though the worker is alive.
            TaskDto taskDto = runningTask();
            wire(taskDto, 0L);

            taskRestartSchedule.engineRestartNeedStartTask();

            verify(stateMachineService, times(1)).executeAboutTask(taskDto, DataFlowEvent.OVERTIME, userDetail);
            verify(taskScheduleService, times(1)).scheduling(taskDto, userDetail, true);
            // No heartbeatRecovery attr at all -> nothing to cancel.
            verify(taskService, never()).update(any(Query.class), any(Update.class));
        }

        @Test
        void testOneSchedulingFailureDoesNotAbortTheRemainingTasks() {
            TaskDto firstTask = runningTask();
            TaskDto secondTask = runningTask();
            wire(firstTask, 0L);
            when(taskService.findAll(any(Query.class))).thenReturn(List.of(firstTask, secondTask));
            doThrow(new RuntimeException("source policy conflict"))
                    .doNothing()
                    .when(taskScheduleService).scheduling(any(TaskDto.class), eq(userDetail), eq(true));

            taskRestartSchedule.engineRestartNeedStartTask();

            verify(taskScheduleService).scheduling(same(secondTask), same(userDetail), eq(true));
        }

        @Test
        void testSkipsRunningTaskWhenAgentPingingTask() {
            // engine IS pinging this task (count > 0) -> genuinely running -> do not demote.
            TaskDto taskDto = runningTask();
            wire(taskDto, 1L);

            taskRestartSchedule.engineRestartNeedStartTask();

            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), eq(DataFlowEvent.OVERTIME), any(UserDetail.class));
            verify(taskScheduleService, never()).scheduling(any(), any(), any());
        }

        @Test
        void testSkipsWhenHeartbeatRecoveryPendingAndHealthFresh() {
            // A pending heartbeat recovery must defer to the CAS-fenced stop confirmation, but
            // ONLY while some engine watchdog is still demonstrably monitoring the task (fresh
            // attrs.heartbeatHealth.reportedAt). pingTime itself is stale (count 0), which would
            // otherwise trigger an OVERTIME reschedule.
            TaskDto taskDto = runningTask();
            Map<String, Object> recovery = new HashMap<>();
            recovery.put("state", "REQUESTED");
            Map<String, Object> health = new HashMap<>();
            health.put("reportedAt", System.currentTimeMillis());
            Map<String, Object> attrs = new HashMap<>();
            attrs.put("heartbeatRecovery", recovery);
            attrs.put("heartbeatHealth", health);
            taskDto.setAttrs(attrs);
            wire(taskDto, 0L);

            taskRestartSchedule.engineRestartNeedStartTask();

            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), eq(DataFlowEvent.OVERTIME), any(UserDetail.class));
            verify(taskScheduleService, never()).scheduling(any(), any(), any());
            // Must not touch a recovery an active engine watchdog may still be driving.
            verify(taskService, never()).update(any(Query.class), any(Update.class));
        }

        @Test
        void testUnconfirmedStopRemainsFencedWhenHealthStale() {
            // Stale health cannot prove that a partitioned old writer has exited.
            // BLOCKED must remain fenced until the owning engine confirms termination.
            TaskDto taskDto = runningTask();
            Map<String, Object> recovery = new HashMap<>();
            recovery.put("state", "BLOCKED");
            Map<String, Object> health = new HashMap<>();
            health.put("reportedAt", System.currentTimeMillis() - 3_600_000L);
            Map<String, Object> attrs = new HashMap<>();
            attrs.put("heartbeatRecovery", recovery);
            attrs.put("heartbeatHealth", health);
            taskDto.setAttrs(attrs);
            wire(taskDto, 0L);

            taskRestartSchedule.engineRestartNeedStartTask();

            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), any(), any());
            verify(taskScheduleService, never()).scheduling(any(), any(), any());
            verify(taskService, never()).update(any(Query.class), any(Update.class));
        }

        @Test
        void testCancelsUnclaimedRecoveryBeforeReschedulingAbandonedRun() {
            // An unclaimed REQUESTED has not attempted a stop and can be cancelled before
            // the existing stale-ping fallback. Never apply this to STOPPING/BLOCKED.
            TaskDto taskDto = runningTask();
            Map<String, Object> recovery = new HashMap<>();
            recovery.put("id", "req-1");
            recovery.put("state", "REQUESTED");
            Map<String, Object> health = new HashMap<>();
            health.put("reportedAt", System.currentTimeMillis() - 3_600_000L);
            Map<String, Object> attrs = new HashMap<>();
            attrs.put("heartbeatRecovery", recovery);
            attrs.put("heartbeatHealth", health);
            taskDto.setAttrs(attrs);
            wire(taskDto, 0L);

            taskRestartSchedule.engineRestartNeedStartTask();

            verify(stateMachineService, times(1)).executeAboutTask(taskDto, DataFlowEvent.OVERTIME, userDetail);
            verify(taskScheduleService, times(1)).scheduling(taskDto, userDetail, true);

            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            ArgumentCaptor<Update> updateCaptor = ArgumentCaptor.forClass(Update.class);
            verify(taskService, times(1)).update(queryCaptor.capture(), updateCaptor.capture());

            // Fenced to the exact abandoned run: same task id, agentId, taskRecordId, lastStartDate,
            // and the exact pending recovery id/state (CAS), not a blanket "any RUNNING task" update.
            Document queryDoc = queryCaptor.getValue().getQueryObject();
            assertEquals(taskDto.getId(), queryDoc.get("_id"));
            assertEquals(TaskDto.STATUS_RUNNING, queryDoc.get("status"));
            assertEquals(agentId, queryDoc.get("agentId"));
            assertEquals("req-1", queryDoc.get("attrs.heartbeatRecovery.id"));
            assertEquals("REQUESTED", queryDoc.get("attrs.heartbeatRecovery.state"));

            Document updateDoc = updateCaptor.getValue().getUpdateObject();
            Document set = (Document) updateDoc.get("$set");
            assertEquals("CANCELLED", ((Map<?, ?>) set.get("attrs.heartbeatRecovery")).get("state"));
            assertTrue(((Document) updateDoc.get("$unset")).containsKey("attrs.heartbeatHealth"));
        }
    }

    @Nested
    class ReDispatchSchedulingTasksOfTest {
        String userId = "test-user-id";
        String agentId = "test-agent-id";
        UserDetail userDetail;
        TaskService taskService;
        TaskScheduleService taskScheduleService;

        private TaskDto schedulingTask() {
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            taskDto.setUserId(userId);
            taskDto.setAgentId(agentId);
            taskDto.setStatus(TaskDto.STATUS_SCHEDULING);
            taskDto.setSyncStatus(SyncStatus.NORMAL);
            taskDto.setSchedulingTime(new Date(System.currentTimeMillis() - 40000));
            return taskDto;
        }

        private void wire(TaskDto taskDto, long taskActiveCount) {
            List<TaskDto> all = new ArrayList<>();
            all.add(taskDto);

            SettingsService settingsService = mock(SettingsService.class);
            taskRestartSchedule.setSettingsService(settingsService);

            taskService = mock(TaskService.class);
            when(taskService.findAll(any(Query.class))).thenReturn(all);
            when(taskService.count(any(Query.class))).thenReturn(taskActiveCount);
            taskRestartSchedule.setTaskService(taskService);

            MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
            taskRestartSchedule.setMonitoringLogsService(monitoringLogsService);

            taskScheduleService = mock(TaskScheduleService.class);
            taskRestartSchedule.setTaskScheduleService(taskScheduleService);

            TransformSchemaService transformSchema = mock(TransformSchemaService.class);
            taskRestartSchedule.setTransformSchema(transformSchema);

            UserService userService = mock(UserService.class);
            userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn(userId);
            List<UserDetail> userDetails = new ArrayList<>();
            userDetails.add(userDetail);
            when(userService.getUserByIdList(anyList())).thenReturn(userDetails);
            taskRestartSchedule.setUserService(userService);
        }

        @Test
        void testReDispatchesIdleParkedTask() {
            // A task parked in SCHEDULING for this agent that the engine is NOT running (count 0)
            // must be re-dispatched immediately when the engine comes back online.
            TaskDto taskDto = schedulingTask();
            wire(taskDto, 0L);

            int n = taskRestartSchedule.reDispatchSchedulingTasksOf(agentId);

            verify(taskScheduleService, times(1)).scheduling(taskDto, userDetail, true);
            org.junit.jupiter.api.Assertions.assertEquals(1, n);
        }

        @Test
        void testSkipsTaskTheEngineIsRunning() {
            // engine IS running it (fresh task.pingTime -> count > 0): do not re-dispatch.
            TaskDto taskDto = schedulingTask();
            wire(taskDto, 1L);

            int n = taskRestartSchedule.reDispatchSchedulingTasksOf(agentId);

            verify(taskScheduleService, never()).scheduling(any(), any(), any());
            org.junit.jupiter.api.Assertions.assertEquals(0, n);
        }

        @Test
        void testBlankAgentIdReturnsZeroWithoutQuery() {
            // No agentId -> nothing to do, must not touch services.
            wire(schedulingTask(), 0L);

            int n = taskRestartSchedule.reDispatchSchedulingTasksOf("  ");

            verify(taskScheduleService, never()).scheduling(any(), any(), any());
            org.junit.jupiter.api.Assertions.assertEquals(0, n);
        }

        @Test
        void testUsesTightActivePingWindowNotHeartExpire() {
            // getHeartExpire() defaults to 300000ms (5min) when settings are absent. The "is the
            // engine running this task" probe MUST use a far tighter recent-ping window, otherwise a
            // task the engine just stopped looks "active" for ~5min and is never re-dispatched —
            // exactly the observed "only recovers after the task times out" symptom.
            TaskDto taskDto = schedulingTask();
            wire(taskDto, 0L);
            ArgumentCaptor<Query> cap = ArgumentCaptor.forClass(Query.class);
            when(taskService.count(cap.capture())).thenReturn(0L);

            long before = System.currentTimeMillis();
            taskRestartSchedule.reDispatchSchedulingTasksOf(agentId);

            long gte = -1L;
            for (Query q : cap.getAllValues()) {
                Object pingTime = q.getQueryObject().get("pingTime");
                if (pingTime instanceof Document) {
                    Object g = ((Document) pingTime).get("$gte");
                    if (g instanceof Number) {
                        gte = ((Number) g).longValue();
                    }
                }
            }
            long windowMs = before - gte;
            org.junit.jupiter.api.Assertions.assertTrue(gte > 0 && windowMs <= 60_000L,
                    "active-ping window must be tight (<=60s) to detect a just-stopped task; was " + windowMs + "ms");
        }
    }

    @Test
    void cloudRestartAuthorizesAndAdvancesEpochBeforeSendingStartMsg() {
        TaskRestartSchedule schedule = new TaskRestartSchedule();
        TaskService taskService = mock(TaskService.class);
        TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);
        WorkerService workerService = mock(WorkerService.class);
        com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService guard =
                mock(com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService.class);
        org.springframework.test.util.ReflectionTestUtils.setField(schedule, "taskService", taskService);
        org.springframework.test.util.ReflectionTestUtils.setField(schedule, "taskScheduleService", taskScheduleService);
        org.springframework.test.util.ReflectionTestUtils.setField(schedule, "workerService", workerService);
        org.springframework.test.util.ReflectionTestUtils.setField(schedule, "taskThrottleExecutionGuardService", guard);

        ObjectId oid = new ObjectId();
        TaskDto taskDto = new TaskDto();
        taskDto.setId(oid);
        taskDto.setAgentId("agent-cloud-1");
        UserDetail user = mock(UserDetail.class);
        com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto policyDto =
                com.tapdata.tm.commons.throttle.TaskThrottlePolicyDto.builder()
                        .tenantId("t1").taskKind("sync").taskId(oid.toHexString()).desiredVersion(3L).build();
        when(taskScheduleService.rejectUnknownNodes(taskDto, user)).thenReturn(false);
        when(workerService.checkUsedAgent("agent-cloud-1", user)).thenReturn("online");
        when(guard.authorizeStartOrTakeover(taskDto, "agent-cloud-1"))
                .thenReturn(com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService.AuthorizationDecision.allowProtected(2L, policyDto));

        ArgumentCaptor<Query> queryCap = ArgumentCaptor.forClass(Query.class);
        ArgumentCaptor<org.springframework.data.mongodb.core.query.Update> updateCap =
                ArgumentCaptor.forClass(org.springframework.data.mongodb.core.query.Update.class);
        Boolean handled = org.springframework.test.util.ReflectionTestUtils.invokeMethod(schedule, "restartInCloud", true, taskDto, user);
        org.junit.jupiter.api.Assertions.assertEquals(Boolean.TRUE, handled);
        verify(guard, times(1)).authorizeStartOrTakeover(taskDto, "agent-cloud-1");
        verify(taskService, times(1)).update(queryCap.capture(), updateCap.capture());
        assertGuardedRunningThrottleAttrsQuery(queryCap.getValue(), oid, "agent-cloud-1", 2L);
        Document setDoc = updateCap.getValue().getUpdateObject().get("$set", Document.class);
        org.junit.jupiter.api.Assertions.assertNotNull(setDoc);
        org.junit.jupiter.api.Assertions.assertEquals(2L, setDoc.get("attrs.throttleRunEpoch"));
        org.junit.jupiter.api.Assertions.assertEquals(Boolean.TRUE, setDoc.get("attrs.throttleProtected"));
        org.junit.jupiter.api.Assertions.assertEquals(policyDto, setDoc.get("attrs.throttlePolicy"));
        org.junit.jupiter.api.Assertions.assertFalse(setDoc.containsKey("attrs.throttleProtectedRun"),
                "Must write canonical attrs.throttleProtected key rather than dead attrs.throttleProtectedRun");
        verify(taskScheduleService, times(1)).sendStartMsg(oid.toHexString(), "agent-cloud-1", user);

        // Unprotected restart clears stale throttle attrs from previous protected runs with symmetric epoch guard
        when(guard.authorizeStartOrTakeover(taskDto, "agent-cloud-1"))
                .thenReturn(com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService.AuthorizationDecision.allowUnprotected());
        Boolean handledUnprotected = org.springframework.test.util.ReflectionTestUtils.invokeMethod(schedule, "restartInCloud", true, taskDto, user);
        org.junit.jupiter.api.Assertions.assertEquals(Boolean.TRUE, handledUnprotected);
        verify(taskService, times(2)).update(queryCap.capture(), updateCap.capture());
        assertGuardedRunningThrottleAttrsQuery(queryCap.getValue(), oid, "agent-cloud-1", 2L);
        Document unsetDoc = updateCap.getValue().getUpdateObject().get("$unset", Document.class);
        org.junit.jupiter.api.Assertions.assertNotNull(unsetDoc);
        org.junit.jupiter.api.Assertions.assertTrue(unsetDoc.containsKey("attrs.throttleRunEpoch"));
        org.junit.jupiter.api.Assertions.assertTrue(unsetDoc.containsKey("attrs.throttleProtected"));
        org.junit.jupiter.api.Assertions.assertTrue(unsetDoc.containsKey("attrs.throttlePolicy"));
        verify(taskScheduleService, times(2)).sendStartMsg(oid.toHexString(), "agent-cloud-1", user);

        // Unprotected restart without prior throttleRunEpoch only matches missing/null epoch and skips sendStartMsg on mismatch
        Map<String, Object> staleFlagOnlyAttrs = new java.util.HashMap<>();
        staleFlagOnlyAttrs.put("throttleProtected", true);
        taskDto.setAttrs(staleFlagOnlyAttrs);
        when(taskService.update(any(Query.class), any(org.springframework.data.mongodb.core.query.Update.class)))
                .thenReturn(com.mongodb.client.result.UpdateResult.acknowledged(0L, 0L, null));
        Boolean handledUnsetMismatch = org.springframework.test.util.ReflectionTestUtils.invokeMethod(schedule, "restartInCloud", true, taskDto, user);
        org.junit.jupiter.api.Assertions.assertEquals(Boolean.TRUE, handledUnsetMismatch);
        verify(taskService, times(3)).update(queryCap.capture(), updateCap.capture());
        assertGuardedRunningThrottleAttrsQuery(queryCap.getValue(), oid, "agent-cloud-1", null);
        verify(taskScheduleService, times(2)).sendStartMsg(oid.toHexString(), "agent-cloud-1", user);

        // MatchedCount == 0 on attrs update (e.g. concurrent higher epoch or task deleted) releases advanced epoch without sending start msg
        when(guard.authorizeStartOrTakeover(taskDto, "agent-cloud-1"))
                .thenReturn(com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService.AuthorizationDecision.allowProtected(3L, policyDto));
        Boolean handledMissing = org.springframework.test.util.ReflectionTestUtils.invokeMethod(schedule, "restartInCloud", true, taskDto, user);
        org.junit.jupiter.api.Assertions.assertEquals(Boolean.TRUE, handledMissing);
        verify(guard, times(1)).releaseUnstartedEpoch(eq(oid.toHexString()), eq(3L), eq("agent-cloud-1"), anyString());
        verify(taskScheduleService, times(2)).sendStartMsg(oid.toHexString(), "agent-cloud-1", user);

        // Exception during attrs update also releases advanced epoch
        when(guard.authorizeStartOrTakeover(taskDto, "agent-cloud-1"))
                .thenReturn(com.tapdata.tm.throttle.service.TaskThrottleExecutionGuardService.AuthorizationDecision.allowProtected(4L, policyDto));
        when(taskService.update(any(Query.class), any(org.springframework.data.mongodb.core.query.Update.class)))
                .thenThrow(new RuntimeException("mongo write failure"));
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> org.springframework.test.util.ReflectionTestUtils.invokeMethod(schedule, "restartInCloud", true, taskDto, user));
        verify(guard, times(1)).releaseUnstartedEpoch(eq(oid.toHexString()), eq(4L), eq("agent-cloud-1"), anyString());
        verify(taskScheduleService, times(2)).sendStartMsg(oid.toHexString(), "agent-cloud-1", user);
    }

    @SuppressWarnings("unchecked")
    private static void assertGuardedRunningThrottleAttrsQuery(
            Query query, ObjectId expectedId, String expectedAgentId, Long expectedMaxEpoch) {
        Document qDoc = query.getQueryObject();
        List<Document> clauses = qDoc.get("$and", List.class);
        org.junit.jupiter.api.Assertions.assertNotNull(clauses, "Query must use explicit $and guard");
        org.junit.jupiter.api.Assertions.assertTrue(
                clauses.stream().anyMatch(c -> expectedId.equals(c.get("_id"))));
        org.junit.jupiter.api.Assertions.assertTrue(
                clauses.stream().anyMatch(c -> expectedAgentId.equals(c.get("agentId"))));
        org.junit.jupiter.api.Assertions.assertTrue(clauses.stream().anyMatch(c -> {
            Document st = c.get("status", Document.class);
            List<?> inList = st != null ? st.get("$in", List.class) : null;
            return inList != null && inList.contains(TaskDto.STATUS_RUNNING) && inList.contains(TaskDto.STATUS_WAIT_RUN);
        }));
        org.junit.jupiter.api.Assertions.assertTrue(clauses.stream().anyMatch(c -> {
            List<Document> orList = c.get("$or", List.class);
            if (orList == null) {
                return false;
            }
            boolean hasNotExists = orList.stream().anyMatch(d -> {
                Object val = d.get("attrs.throttleRunEpoch");
                return val instanceof Document inner && Boolean.FALSE.equals(inner.get("$exists"));
            });
            boolean hasNull = orList.stream().anyMatch(d ->
                    d.containsKey("attrs.throttleRunEpoch") && d.get("attrs.throttleRunEpoch") == null);
            boolean hasLte = orList.stream().anyMatch(d -> {
                Object val = d.get("attrs.throttleRunEpoch");
                return val instanceof Document inner && expectedMaxEpoch != null
                        && expectedMaxEpoch.equals(inner.get("$lte"));
            });
            if (expectedMaxEpoch == null) {
                return hasNotExists && hasNull && orList.size() == 2;
            }
            return hasNotExists && hasNull && hasLte && orList.size() == 3;
        }));
    }
}
