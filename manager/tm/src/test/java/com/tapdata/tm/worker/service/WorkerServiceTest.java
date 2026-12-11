package com.tapdata.tm.worker.service;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.Settings.constant.KeyEnum;
import com.tapdata.tm.Settings.constant.SettingUtil;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.reporitory.BaseRepository;
import com.tapdata.tm.cluster.service.ClusterStateService;
import com.tapdata.tm.commons.base.dto.SchedulableDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.service.DataPermissionService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.HttpUtils;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.worker.dto.WorkerDto;
import com.tapdata.tm.worker.dto.WorkerExpireDto;
import com.tapdata.tm.worker.dto.WorkerProcessInfoDto;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.entity.WorkerExpire;
import com.tapdata.tm.worker.repository.WorkerRepository;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import org.bson.BsonValue;
import org.junit.jupiter.api.*;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class WorkerServiceTest {
    private WorkerService workerService;
    private WorkerRepository workerRepository;
    private SettingsService settingsService;

    private TaskService taskService;

    private ClusterStateService clusterStateService;
    private IDataPermissionHelper dataPermissionHelper;
    @BeforeEach
    void buildWorkService(){
        dataPermissionHelper = mock(IDataPermissionHelper.class);
        new DataPermissionHelper(dataPermissionHelper); //when repository.find call methods in DataPermissionHelper class this line is need
        workerRepository = mock(WorkerRepository.class);
        workerService = spy(new WorkerServiceImpl(workerRepository));
        settingsService = mock(SettingsService.class);
        taskService = mock(TaskService.class);
        clusterStateService = mock(ClusterStateService.class);
        ReflectionTestUtils.setField(workerService,"settingsService",settingsService);
        ReflectionTestUtils.setField(workerService,"taskService",taskService);
        ReflectionTestUtils.setField(workerService,"clusterStateService",clusterStateService);
    }
    @Test
    void testQueryWorkerByProcessIdWithoutId(){
        String processId = "  ";
        assertThrows(IllegalArgumentException.class,()->workerService.queryWorkerByProcessId(processId));
    }
    @Test
    void testQueryWorkerByProcessIdWithId(){
        String processId = "111";
        WorkerDto workerDto = mock(WorkerDto.class);
        Query query = Query.query(Criteria.where("process_id").is(processId).and("worker_type").is("connector"));
        doReturn(workerDto).when(workerService).findOne(query);
        WorkerDto actual = workerService.queryWorkerByProcessId(processId);
        assertEquals(workerDto,actual);
    }
    @Test
    void testQueryAllBindWorker(){
        List<Worker> excepted = new ArrayList<>();
        Query query = Query.query(Criteria.where("worker_type").is("connector").and("licenseBind").is(true));
        BaseRepository repository = mock(BaseRepository.class);
        when(repository.findAll(query)).thenReturn(excepted);
        List<Worker> actual = workerService.queryAllBindWorker();
        assertEquals(excepted,actual);
    }
    @Test
    void testBindByProcessIdWithoutId(){
        WorkerDto workerDto = mock(WorkerDto.class);
        UserDetail userDetail = mock(UserDetail.class);
        String processId = "  ";
        assertThrows(IllegalArgumentException.class,()->workerService.bindByProcessId(workerDto,processId,userDetail));
    }
    @Test
    void testBindByProcessIdWithId(){
        String processId = "111";
        WorkerDto workerDto = mock(WorkerDto.class);
        UserDetail userDetail = mock(UserDetail.class);
        Query query = Query.query(Criteria.where("process_id").is(processId).and("worker_type").is("connector"));
        Update update = Update.update("licenseBind", true);
        UpdateResult result = new UpdateResult() {
            @Override
            public boolean wasAcknowledged() {
                return false;
            }
            @Override
            public long getMatchedCount() {
                return 1;
            }
            @Override
            public long getModifiedCount() {
                return 1;
            }
            @Override
            public BsonValue getUpsertedId() {
                return null;
            }
        };
        doReturn(workerDto).when(workerService).queryWorkerByProcessId(processId);
        doReturn(result).when(workerRepository).update(query,update);
        boolean actual = workerService.bindByProcessId(workerDto, processId, userDetail);
        assertEquals(true,actual);
    }
    @Test
    void testBindByProcessIdWithNullResult(){
        String processId = "111";
        WorkerDto workerDto = mock(WorkerDto.class);
        UserDetail userDetail = mock(UserDetail.class);
        Query query = Query.query(Criteria.where("process_id").is(processId).and("worker_type").is("connector"));
        Update update = Update.update("licenseBind", true);
        doReturn(workerDto).when(workerService).queryWorkerByProcessId(processId);
        doReturn(null).when(workerRepository).update(query,update);
        boolean actual = workerService.bindByProcessId(workerDto, processId, userDetail);
        assertEquals(false,actual);
    }
    @Test
    void testBindByProcessIdWithCount(){
        String processId = "111";
        WorkerDto workerDto = mock(WorkerDto.class);
        UserDetail userDetail = mock(UserDetail.class);
        Query query = Query.query(Criteria.where("process_id").is(processId).and("worker_type").is("connector"));
        Update update = Update.update("licenseBind", true);
        UpdateResult result = new UpdateResult() {
            @Override
            public boolean wasAcknowledged() {
                return false;
            }
            @Override
            public long getMatchedCount() {
                return 1;
            }
            @Override
            public long getModifiedCount() {
                return 0;
            }
            @Override
            public BsonValue getUpsertedId() {
                return null;
            }
        };
        doReturn(workerDto).when(workerService).queryWorkerByProcessId(processId);
        doReturn(result).when(workerRepository).update(query,update);
        boolean actual = workerService.bindByProcessId(workerDto, processId, userDetail);
        assertEquals(false,actual);
    }
    @Test
    void testBindByProcessIdWithIdSave(){
        String processId = "111";
        WorkerDto workerDto = mock(WorkerDto.class);
        UserDetail userDetail = mock(UserDetail.class);
        Query query = Query.query(Criteria.where("process_id").is(processId).and("worker_type").is("connector"));
        Update update = Update.update("licenseBind", true);
        UpdateResult result = new UpdateResult() {
            @Override
            public boolean wasAcknowledged() {
                return false;
            }
            @Override
            public long getMatchedCount() {
                return 1;
            }
            @Override
            public long getModifiedCount() {
                return 1;
            }
            @Override
            public BsonValue getUpsertedId() {
                return null;
            }
        };
        doReturn(null).when(workerService).queryWorkerByProcessId(processId);
        doReturn(workerDto).when(workerService).save(workerDto,userDetail);
        doReturn(result).when(workerRepository).update(query,update);
        boolean actual = workerService.bindByProcessId(workerDto, processId, userDetail);
        assertEquals(true,actual);
    }
    @Test
    void testUnbindByProcessIdWithoutId(){
        String processId = "  ";
        assertThrows(IllegalArgumentException.class,()->workerService.unbindByProcessId(processId));
    }
    @Test
    void testUnbindByProcessIdWithId(){
        String processId = "111";
        Query query = Query.query(Criteria.where("process_id").is(processId).and("worker_type").is("connector"));
        Update update = Update.update("licenseBind", false);
        UpdateResult result = new UpdateResult() {
            @Override
            public boolean wasAcknowledged() {
                return false;
            }
            @Override
            public long getMatchedCount() {
                return 1;
            }
            @Override
            public long getModifiedCount() {
                return 1;
            }
            @Override
            public BsonValue getUpsertedId() {
                return null;
            }
        };
        when(workerRepository.update(query,update)).thenReturn(result);
        boolean actual = workerService.unbindByProcessId(processId);
        assertEquals(true,actual);
    }

    @Test
    void testCalculationEngine(){
        SchedulableDto mockSchedulable = new SchedulableDto();
        UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class);
             MockedStatic<SettingUtil> settingUtilMockedStatic = Mockito.mockStatic(SettingUtil.class)) {
            when(settingsService.isCloud()).thenReturn(false);
            Settings settings = new Settings();
            settings.setValue("1000");
            when(settingsService.getByCategoryAndKey(CategoryEnum.WORKER, KeyEnum.WORKER_HEART_TIMEOUT)).thenReturn(settings);
            // calculationEngine now reads WORKER_HEART_OVERTIME and WORKER_SCHEDULE_SAFETY_MARGIN_S
            // via SettingUtil (post-Apr 29 SettingsEnum migration); mock both to keep this unit test
            // independent of SettingUtil's static settingsService field.
            settingUtilMockedStatic.when(() -> SettingUtil.getValue(CategoryEnum.WORKER.getValue(), KeyEnum.WORKER_HEART_TIMEOUT.getValue())).thenReturn("1000");
            settingUtilMockedStatic.when(() -> SettingUtil.getValue(CategoryEnum.WORKER.getValue(), "workerScheduleSafetyMarginSeconds")).thenReturn("5");
            serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
            Worker worker = new Worker();
            worker.setUserId("6393f084c162f518b18165c3");
            worker.setProcessId("test");
            List<Worker> workers = Arrays.asList(worker);
            int expected = 5;
            when(workerRepository.findAll(any(Query.class))).thenReturn(workers);
            when(taskService.runningTaskNum("test",user)).thenReturn(expected);
            when(taskService.runningTaskNum(user)).thenReturn(expected);
            CalculationEngineVo calculationEngineVo = workerService.calculationEngine(mockSchedulable,user,null);
            assertEquals(expected,calculationEngineVo.getRunningNum());
        }
    }

    @Test
    void strictAgentSchedulingDoesNotFallbackToAnotherAgent() {
        when(settingsService.isCloud()).thenReturn(false);
        UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password",
                "customerType", "accessCode", false, false, false, false,
                Arrays.asList(new SimpleGrantedAuthority("role")));
        TaskDto task = new TaskDto();
        task.setAgentId("requested-agent");

        doReturn(null).when(workerService).findOne(any(Query.class));

        try (MockedStatic<SettingUtil> settingUtilMockedStatic = Mockito.mockStatic(SettingUtil.class)) {
            settingUtilMockedStatic.when(() -> SettingUtil.getValue(CategoryEnum.WORKER.getValue(), KeyEnum.WORKER_HEART_TIMEOUT.getValue()))
                    .thenReturn("30");
            settingUtilMockedStatic.when(() -> SettingUtil.getValue(CategoryEnum.WORKER.getValue(), "workerScheduleSafetyMarginSeconds"))
                    .thenReturn("5");
            assertThrows(BizException.class,
                    () -> workerService.scheduleTaskToEngineWithStrictAgent(task, user, "task", "shared"));
        }
        verify(workerRepository, never()).findAll(any(Query.class));
    }

    @Test
    void test_getLastCheckAvailableAgentCount(){
        try(MockedStatic<SettingUtil> mockedStatic = mockStatic(SettingUtil.class)){
            mockedStatic.when(()->SettingUtil.getValue(anyString(),anyString())).thenReturn("300");
            Long except = 100L;
            when(workerRepository.count(any(Query.class))).thenReturn(except);
            Long result = workerService.getLastCheckAvailableAgentCount();
            assertEquals(except,result);
        }
    }
    private void stubProcessInfoWorkersAndTasks(List<TaskDto> mockTaskList) {
        List<Worker> mockWorkers = new ArrayList<>();
        Worker mockWorker = new Worker();
        mockWorker.setProcessId("test");
        mockWorkers.add(mockWorker);
        when(workerRepository.findAll(Query.query(Criteria.where("workerType").is("connector").and("process_id").in("test")))).thenReturn(mockWorkers);
        when(taskService.findAll(any(Query.class))).thenReturn(mockTaskList);
    }

    private List<TaskDto> mockRunningTasks() {
        List<TaskDto> mockTaskList = new ArrayList<>();
        TaskDto taskDto = new TaskDto();
        taskDto.setSyncType("sync");
        taskDto.setId(MongoUtils.toObjectId("64ce7d3794076a1af015e50c"));
        taskDto.setName("test");
        mockTaskList.add(taskDto);
        return mockTaskList;
    }

    @Test
    void test_getProcessInfo(){
        try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class)){
            serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
            stubProcessInfoWorkersAndTasks(mockRunningTasks());
            Map<String, WorkerProcessInfoDto> result =  workerService.getProcessInfo(Arrays.asList("test"),mock(UserDetail.class));
            assertEquals(1,result.get("test").getRunningNum());
        }
    }

    @Test
    void test_getProcessInfo_adminDoesNotFilterUserId() {
        stubProcessInfoWorkersAndTasks(mockRunningTasks());
        UserDetail admin = mock(UserDetail.class);
        when(admin.isRoot()).thenReturn(true);
        when(admin.getUserId()).thenReturn("admin-1");
        ArgumentCaptor<Query> captor = ArgumentCaptor.forClass(Query.class);
        when(taskService.findAll(captor.capture())).thenReturn(mockRunningTasks());
        workerService.getProcessInfo(Arrays.asList("test"), admin);
        Assertions.assertFalse(captor.getValue().getQueryObject().toJson().contains("user_id"));
    }

    @Test
    void test_getProcessInfo_normalUserFiltersUserId() {
        when(settingsService.isCloud()).thenReturn(true);
        when(dataPermissionHelper.setFilterConditions(anyBoolean(), any(Query.class), any(UserDetail.class))).thenReturn(false);
        stubProcessInfoWorkersAndTasks(mockRunningTasks());
        UserDetail user = mock(UserDetail.class);
        when(user.isRoot()).thenReturn(false);
        when(user.getUserId()).thenReturn("user-1");
        ArgumentCaptor<Query> captor = ArgumentCaptor.forClass(Query.class);
        when(taskService.findAll(captor.capture())).thenReturn(mockRunningTasks());
        workerService.getProcessInfo(Arrays.asList("test"), user);
        Assertions.assertTrue(captor.getValue().getQueryObject().toJson().contains("user-1"));
    }

    @Test
    void test_getProcessInfo_daasCountsAllAndFiltersDataFlowsByPermission() {
        when(settingsService.isCloud()).thenReturn(false);
        TaskDto ownTask = new TaskDto();
        ownTask.setId(new org.bson.types.ObjectId());
        ownTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        ownTask.setName("own-task");
        ownTask.setUserId("user-1");
        TaskDto otherTask = new TaskDto();
        otherTask.setId(new org.bson.types.ObjectId());
        otherTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        otherTask.setName("secret-task");
        otherTask.setUserId("user-2");
        List<TaskDto> allTasks = List.of(ownTask, otherTask);
        stubProcessInfoWorkersAndTasks(allTasks);

        UserDetail user = mock(UserDetail.class);
        when(user.isRoot()).thenReturn(false);
        when(user.getUserId()).thenReturn("user-1");
        ArgumentCaptor<Query> captor = ArgumentCaptor.forClass(Query.class);
        when(taskService.findAll(captor.capture())).thenReturn(allTasks);

        Map<String, WorkerProcessInfoDto> result = workerService.getProcessInfo(Arrays.asList("test"), user);
        Assertions.assertFalse(captor.getValue().getQueryObject().toJson().contains("user_id"));
        assertEquals(2, result.get("test").getRunningNum());
        assertEquals(1L, result.get("test").getRunningTaskNum().get(TaskDto.SYNC_TYPE_MIGRATE));
        assertEquals(1L, result.get("test").getRunningTaskNum().get(TaskDto.SYNC_TYPE_SYNC));
        assertEquals(1, result.get("test").getDataFlows().size());
        assertEquals("own-task", result.get("test").getDataFlows().get(0).getName());
    }

    @Test
    void test_getProcessInfo_dataPermissionSkipsUserId() {
        when(dataPermissionHelper.setFilterConditions(anyBoolean(), any(Query.class), any(UserDetail.class))).thenReturn(true);
        stubProcessInfoWorkersAndTasks(mockRunningTasks());
        UserDetail user = mock(UserDetail.class);
        when(user.isRoot()).thenReturn(false);
        when(user.getUserId()).thenReturn("user-1");
        ArgumentCaptor<Query> captor = ArgumentCaptor.forClass(Query.class);
        when(taskService.findAll(captor.capture())).thenReturn(mockRunningTasks());
        workerService.getProcessInfo(Arrays.asList("test"), user);
        Assertions.assertFalse(captor.getValue().getQueryObject().toJson().contains("user_id"));
    }
    @Nested
    class GetWorkerCurrentTimeTest{
        @DisplayName("Test main process")
        @Test
        void test() throws ParseException {
            String date = "2024-04-26 11:00:00";
            SimpleDateFormat simpleDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            List<Worker> workerList = new ArrayList<>();
            Worker worker = new Worker();
            worker.setWorkerDate(simpleDateFormat.parse(date));
            workerList.add(worker);
            doReturn(workerList).when(workerService).findAvailableAgent(any());
            String result = workerService.getWorkerCurrentTime(mock(UserDetail.class));
            Assertions.assertEquals(date,result);
        }

        @DisplayName("workerDate is null")
        @Test
        void test1(){
            List<Worker> workerList = new ArrayList<>();
            Worker worker = new Worker();
            workerList.add(worker);
            doReturn(workerList).when(workerService).findAvailableAgent(any());
            String result = workerService.getWorkerCurrentTime(mock(UserDetail.class));
            Assertions.assertNotNull(result);
        }

    }
    @Nested
    class checkEngineVersionTest{
        @DisplayName("Test main process")
        @Test
        void test(){
            when(settingsService.isCloud()).thenReturn(true);
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setVersion("v3.7.0-65db776b");
            Worker worker2 = new Worker();
            worker2.setVersion("v3.5.11-65db776b");
            workers.add(worker1);
            workers.add(worker2);
            doReturn(workers).when(workerService).findAvailableAgent(any());
            Assertions.assertFalse(workerService.checkEngineVersion(mock(UserDetail.class)));
        }

        @DisplayName("Test version matching")
        @Test
        void testEngineVersionIsCloud(){
            when(settingsService.isCloud()).thenReturn(true);
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setVersion("v3.8.0-65db776b");
            workers.add(worker1);
            doReturn(workers).when(workerService).findAvailableAgent(any());
            Assertions.assertTrue(workerService.checkEngineVersion(mock(UserDetail.class)));
        }

        @DisplayName("Test version mismatch")
        @Test
        void testEngineVersionMismatch(){
            when(settingsService.isCloud()).thenReturn(true);
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setVersion("v3.8.0-65db776b");
            Worker worker2 = new Worker();
            worker2.setVersion("v3.5.11-65db776b");
            workers.add(worker1);
            workers.add(worker2);
            doReturn(workers).when(workerService).findAvailableAgent(any());
            Assertions.assertFalse(workerService.checkEngineVersion(mock(UserDetail.class)));
        }

        @DisplayName("Test version Worker is Null")
        @Test
        void testWorkerIsNull(){
            when(settingsService.isCloud()).thenReturn(true);
            List<Worker> workers = new ArrayList<>();
            doReturn(workers).when(workerService).findAvailableAgent(any());
            Assertions.assertFalse(workerService.checkEngineVersion(mock(UserDetail.class)));
        }

        @DisplayName("Test version Worker version is null")
        @Test
        void testWorkerVersionIsNull(){
            when(settingsService.isCloud()).thenReturn(true);
            List<Worker> workers = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setVersion(null);
            workers.add(worker1);
            doReturn(workers).when(workerService).findAvailableAgent(any());
            Assertions.assertFalse(workerService.checkEngineVersion(mock(UserDetail.class)));
        }

        @DisplayName("Test version is DASS")
        @Test
        void testEngineVersionDASS(){
            when(settingsService.isCloud()).thenReturn(false);
            Assertions.assertTrue(workerService.checkEngineVersion(mock(UserDetail.class)));
        }
    }
    @Nested
    class createShareWorkerTest {
        private WorkerExpireDto workerExpireDto;
        private UserDetail loginUser;
        private UserService userService;
        private MongoTemplate mongoTemplate;
        @BeforeEach
        public void setUp() {
            workerExpireDto = new WorkerExpireDto();
            workerExpireDto.setUserId("testUser");
            workerExpireDto.setSubscribeId("subscribe123");

            loginUser = mock(UserDetail.class);
            loginUser.setUserId("loginUser");
            loginUser.setUsername("loginUsername");
            mongoTemplate = mock(MongoTemplate.class);
            userService = mock(UserService.class);
            ReflectionTestUtils.setField(workerService, "userService", userService);
            ReflectionTestUtils.setField(workerService, "mongoTemplate", mongoTemplate);
            doCallRealMethod().when(workerService).createShareWorker(workerExpireDto, loginUser);
        }

        @Test
        public void testCreateShareWorker_Success() {
            when(settingsService.getValueByCategoryAndKey(CategoryEnum.SYSTEM, KeyEnum.SHARE_AGENT_EXPRIRE_DAYS))
                    .thenReturn("30");
            when(settingsService.getValueByCategoryAndKey(CategoryEnum.SYSTEM, KeyEnum.SHARE_AGENT_CREATE_USER))
                    .thenReturn("agentUser1,agentUser2");

            UserDetail sharedUserDetail = mock(UserDetail.class);
            sharedUserDetail.setUserId("sharedUserId");
            sharedUserDetail.setTcmUserId("sharedTcmUserId");
            when(userService.loadUserByUsername(anyString()))
                    .thenReturn(sharedUserDetail);
            when(mongoTemplate.findOne(any(), eq(WorkerExpire.class)))
                    .thenReturn(null);
            workerService.createShareWorker(workerExpireDto, loginUser);
            verify(mongoTemplate, times(1)).insert(any(WorkerExpire.class));
            verify(userService, times(1)).loadUserByUsername(anyString());
        }

        @Test
        public void testCreateShareWorker_UserAlreadyExists() {
            WorkerExpire existingWorkerExpire = new WorkerExpire();
            when(mongoTemplate.findOne(any(), eq(WorkerExpire.class)))
                    .thenReturn(existingWorkerExpire);
            BizException exception = assertThrows(BizException.class, () -> {
                workerService.createShareWorker(workerExpireDto, loginUser);
            });

            assertEquals("SHARE_AGENT_USER_EXISTED", exception.getErrorCode());
            assertEquals("have applied for a public agent", exception.getMessage());
            verify(mongoTemplate, never()).insert(any(WorkerExpire.class));
        }

        @Test
        public void testCreateShareWorker_UserNotFound() {
            when(settingsService.getValueByCategoryAndKey(CategoryEnum.SYSTEM, KeyEnum.SHARE_AGENT_EXPRIRE_DAYS))
                    .thenReturn("30");
            when(settingsService.getValueByCategoryAndKey(CategoryEnum.SYSTEM, KeyEnum.SHARE_AGENT_CREATE_USER))
                    .thenReturn("agentUser1,agentUser2");
            when(userService.loadUserByUsername(anyString()))
                    .thenReturn(null);
            IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
                workerService.createShareWorker(workerExpireDto, loginUser);
            });

            assertEquals("userDetail is null", exception.getMessage());
            verify(mongoTemplate, never()).insert(any(WorkerExpire.class));
        }
    }
}
