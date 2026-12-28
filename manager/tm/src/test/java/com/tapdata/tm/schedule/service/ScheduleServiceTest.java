package com.tapdata.tm.schedule.service;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.service.TaskRecordService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.utils.SpringContextHelper;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.MockedStatic;
import org.mockito.internal.verification.Times;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class ScheduleServiceTest {
    private ScheduleService scheduleService = new ScheduleService();
    private TaskRecordService taskRecordService;
    private TransformSchemaService transformSchema;
    @BeforeEach
    void beforeEach(){
        taskRecordService = mock(TaskRecordService.class);
        transformSchema = mock(TransformSchemaService.class);
        ReflectionTestUtils.setField(scheduleService, "taskRecordService", taskRecordService);
        ReflectionTestUtils.setField(scheduleService, "transformSchema", transformSchema);
    }
    @Nested
    class TestExecuteTask{
        final UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        private TaskDto taskDto;
        @BeforeEach
        void beforeEach(){
            taskDto = new TaskDto();
            taskDto.setId(mock(ObjectId.class));
            taskDto.setUserId("6393f084c162f518b18165c3");
            taskDto.setName("test");
            taskDto.setPlanStartDateFlag(true);
        }
        @Test
        void testExecuteTaskNotExceed(){
            final CalculationEngineVo calculationEngineVo=new CalculationEngineVo();
            calculationEngineVo.setProcessId("632327dd287a904778c0a13c-1gd0l7dvk");
            calculationEngineVo.setTaskLimit(2);
            calculationEngineVo.setRunningNum(2);
            UserService userService = mock(UserService.class);
            WorkerService workerService = mock(WorkerService.class);
            TaskService taskService = mock(TaskService.class);
            try(MockedStatic<SpringContextHelper> springContextHelperMockedStatic = mockStatic(SpringContextHelper.class);){
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(UserService.class))).thenReturn(userService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(WorkerService.class))).thenReturn(workerService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(TaskService.class))).thenReturn(taskService);
                when(userService.loadUserById(MongoUtils.toObjectId("6393f084c162f518b18165c3"))).thenReturn(user);
                when(workerService.scheduleTaskToEngine(taskDto, user, "task", taskDto.getName())).thenReturn(calculationEngineVo);
                scheduleService.executeTask(taskDto);
            }
        }
        @Test
        void testExecuteTaskExceed(){
            final CalculationEngineVo calculationEngineVo=new CalculationEngineVo();
            calculationEngineVo.setProcessId("632327dd287a904778c0a13c-1gd0l7dvk");
            calculationEngineVo.setTaskLimit(2);
            calculationEngineVo.setRunningNum(3);
            UserService userService = mock(UserService.class);
            WorkerService workerService = mock(WorkerService.class);
            TaskService taskService = mock(TaskService.class);
            try(MockedStatic<SpringContextHelper> springContextHelperMockedStatic = mockStatic(SpringContextHelper.class)){
                taskDto.setAgentId("632327dd287a904778c0a13c-1gd0l7dvk");
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(UserService.class))).thenReturn(userService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(WorkerService.class))).thenReturn(workerService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(TaskService.class))).thenReturn(taskService);
                when(userService.loadUserById(MongoUtils.toObjectId("6393f084c162f518b18165c3"))).thenReturn(user);
                when(workerService.scheduleTaskToEngine(taskDto, user, "task", taskDto.getName())).thenReturn(calculationEngineVo);
                when(taskService.subCronOrPlanNum(taskDto,3)).thenReturn(3);
                scheduleService.executeTask(taskDto);
                assertEquals("Task.ScheduleLimit",taskDto.getCrontabScheduleMsg());
            }
        }
        @Test
        void testExecuteTaskForInitial(){
            scheduleService = spy(scheduleService);
            final CalculationEngineVo calculationEngineVo=new CalculationEngineVo();
            calculationEngineVo.setProcessId("632327dd287a904778c0a13c-1gd0l7dvk");
            calculationEngineVo.setTaskLimit(2);
            calculationEngineVo.setRunningNum(3);
            UserService userService = mock(UserService.class);
            WorkerService workerService = mock(WorkerService.class);
            TaskService taskService = mock(TaskService.class);
            try(MockedStatic<SpringContextHelper> springContextHelperMockedStatic = mockStatic(SpringContextHelper.class);){
                taskDto.setAgentId("632327dd287a904778c0a13c-1gd0l7dvk");
                taskDto.setType("initial_sync");
                taskDto.setCrontabExpression("0 */1 * * * ?");
                taskDto.setCrontabExpressionFlag(true);
                taskDto.setStatus(TaskDto.STATUS_COMPLETE);
                taskDto.setScheduleDate(1724136420000L);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(UserService.class))).thenReturn(userService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(WorkerService.class))).thenReturn(workerService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(TaskService.class))).thenReturn(taskService);
                when(userService.loadUserById(MongoUtils.toObjectId("6393f084c162f518b18165c3"))).thenReturn(user);
                when(workerService.scheduleTaskToEngine(taskDto, user, "task", taskDto.getName())).thenReturn(calculationEngineVo);
                scheduleService.executeTask(taskDto);
                verify(scheduleService, new Times(1)).createTaskRecordForInitial(taskDto);
                verify(taskService, new Times(1)).update(any(Query.class),any(TaskDto.class));
            }
        }

        @Test
        void testExecuteTaskForInitialWaitRun(){
            scheduleService = spy(scheduleService);
            final CalculationEngineVo calculationEngineVo=new CalculationEngineVo();
            calculationEngineVo.setProcessId("632327dd287a904778c0a13c-1gd0l7dvk");
            calculationEngineVo.setTaskLimit(2);
            calculationEngineVo.setRunningNum(3);
            UserService userService = mock(UserService.class);
            WorkerService workerService = mock(WorkerService.class);
            TaskService taskService = mock(TaskService.class);
            try(MockedStatic<SpringContextHelper> springContextHelperMockedStatic = mockStatic(SpringContextHelper.class);){
                taskDto.setAgentId("632327dd287a904778c0a13c-1gd0l7dvk");
                taskDto.setType("initial_sync");
                taskDto.setCrontabExpression("0 */1 * * * ?");
                taskDto.setCrontabExpressionFlag(true);
                taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
                taskDto.setScheduleDate(1724136420000L);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(UserService.class))).thenReturn(userService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(WorkerService.class))).thenReturn(workerService);
                springContextHelperMockedStatic.when(()->SpringContextHelper.getBean(eq(TaskService.class))).thenReturn(taskService);
                when(userService.loadUserById(MongoUtils.toObjectId("6393f084c162f518b18165c3"))).thenReturn(user);
                when(workerService.scheduleTaskToEngine(taskDto, user, "task", taskDto.getName())).thenReturn(calculationEngineVo);
                scheduleService.executeTask(taskDto);
                verify(scheduleService, new Times(0)).createTaskRecordForInitial(taskDto);
                verify(taskService, new Times(0)).update(any(Query.class),any(TaskDto.class));
            }
        }

        @Test
        void testExecuteTaskRunningSpinTimeoutThrowsAndBlocksStart() {
            scheduleService.spinIntervalMs = 1L;
            CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
            calculationEngineVo.setTaskLimit(2);
            calculationEngineVo.setRunningNum(1);
            UserService userService = mock(UserService.class);
            WorkerService workerService = mock(WorkerService.class);
            TaskService taskService = mock(TaskService.class);
            ObjectId realId = new ObjectId();
            taskDto.setId(realId);
            taskDto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
            taskDto.setCrontabExpression("0 */1 * * * ?");
            taskDto.setCrontabExpressionFlag(true);
            taskDto.setStatus(TaskDto.STATUS_RUNNING);
            taskDto.setScheduleDate(1724136420000L);

            TaskDto stillStopping = new TaskDto();
            stillStopping.setStatus(TaskDto.STATUS_STOPPING);
            when(taskService.findByTaskId(realId, "status")).thenReturn(stillStopping);

            try (MockedStatic<SpringContextHelper> springContextHelperMockedStatic = mockStatic(SpringContextHelper.class)) {
                springContextHelperMockedStatic.when(() -> SpringContextHelper.getBean(eq(UserService.class))).thenReturn(userService);
                springContextHelperMockedStatic.when(() -> SpringContextHelper.getBean(eq(WorkerService.class))).thenReturn(workerService);
                springContextHelperMockedStatic.when(() -> SpringContextHelper.getBean(eq(TaskService.class))).thenReturn(taskService);
                when(userService.loadUserById(MongoUtils.toObjectId("6393f084c162f518b18165c3"))).thenReturn(user);
                when(workerService.scheduleTaskToEngine(taskDto, user, "task", taskDto.getName())).thenReturn(calculationEngineVo);

                CompletionException ex = assertThrows(CompletionException.class, () -> scheduleService.executeTask(taskDto));
                assertInstanceOf(IllegalStateException.class, ex.getCause());
                verify(taskService, times(1)).pause(realId, user, false, false, true);
                verify(taskService, never()).renew(eq(realId), eq(user), eq(true));
                verify(transformSchema, never()).transformSchemaBeforeDynamicTableName(any(), any());
                verify(taskService, never()).start(eq(realId), eq(user), eq(true));
            }
        }

        @Test
        void testExecuteTaskStopSpinInterruptedThrowsAndBlocksStart() {
            scheduleService.spinIntervalMs = 5000L;
            CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
            calculationEngineVo.setTaskLimit(2);
            calculationEngineVo.setRunningNum(1);
            UserService userService = mock(UserService.class);
            WorkerService workerService = mock(WorkerService.class);
            TaskService taskService = mock(TaskService.class);
            ObjectId realId = new ObjectId();
            taskDto.setId(realId);
            taskDto.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
            taskDto.setCrontabExpression("0 */1 * * * ?");
            taskDto.setCrontabExpressionFlag(true);
            taskDto.setStatus(TaskDto.STATUS_STOP);
            taskDto.setScheduleDate(1724136420000L);

            when(taskService.findByTaskId(realId, "status")).thenAnswer(inv -> {
                Thread.currentThread().interrupt();
                TaskDto dto = new TaskDto();
                dto.setStatus(TaskDto.STATUS_RENEWING);
                return dto;
            });

            try (MockedStatic<SpringContextHelper> springContextHelperMockedStatic = mockStatic(SpringContextHelper.class)) {
                springContextHelperMockedStatic.when(() -> SpringContextHelper.getBean(eq(UserService.class))).thenReturn(userService);
                springContextHelperMockedStatic.when(() -> SpringContextHelper.getBean(eq(WorkerService.class))).thenReturn(workerService);
                springContextHelperMockedStatic.when(() -> SpringContextHelper.getBean(eq(TaskService.class))).thenReturn(taskService);
                when(userService.loadUserById(MongoUtils.toObjectId("6393f084c162f518b18165c3"))).thenReturn(user);
                when(workerService.scheduleTaskToEngine(taskDto, user, "task", taskDto.getName())).thenReturn(calculationEngineVo);

                CompletionException ex = assertThrows(CompletionException.class, () -> scheduleService.executeTask(taskDto));
                assertInstanceOf(IllegalStateException.class, ex.getCause());
                verify(taskService, times(1)).renew(realId, user, true);
                verify(transformSchema, never()).transformSchemaBeforeDynamicTableName(any(), any());
                verify(taskService, never()).start(eq(realId), eq(user), eq(true));
            } finally {
                Thread.interrupted();
            }
        }
    }

}
