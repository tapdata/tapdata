package com.tapdata.tm.base.aop;

import com.google.common.collect.Maps;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.service.AlarmSettingService;
import com.tapdata.tm.alarm.constant.AlarmComponentEnum;
import com.tapdata.tm.alarm.constant.AlarmStatusEnum;
import com.tapdata.tm.alarm.constant.AlarmTypeEnum;
import com.tapdata.tm.alarm.entity.AlarmInfo;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmRuleDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.message.constant.Level;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.MongoUtils;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.common.sample.request.SampleRequest;
import org.aspectj.lang.JoinPoint;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class MeasureAOPTest {
    @Nested
    class TaskIncrementDelayAlarmTest{
        private TaskService taskService;
        private AlarmService alarmService;
        private UserService userService;
        private AlarmSettingService alarmSettingService;
        Map<String, Map<String, AtomicInteger>> obsMap = Maps.newConcurrentMap();
        String taskId = "66837fb973828322f83f7074";
        List<AlarmInfo> alarmInfos=new ArrayList<>();

        @BeforeEach
        void setUp() {
            taskService = mock(TaskService.class);
            alarmService = mock(AlarmService.class);
            userService = mock(UserService.class);
            alarmSettingService = mock(AlarmSettingService.class);
            Map<String,AtomicInteger> infoMap=new HashMap<>();
            infoMap.put(taskId+"-replicateLag",new AtomicInteger(50000));
            obsMap.put(taskId,infoMap);
            AlarmInfo alarmInfo = AlarmInfo.builder().component(AlarmComponentEnum.FE).status(AlarmStatusEnum.ING).type(AlarmTypeEnum.SYNCHRONIZATIONTASK_ALARM).metric(AlarmKeyEnum.TASK_INCREMENT_DELAY).firstOccurrenceTime(new Date(System.currentTimeMillis()-50000)).build();
            alarmInfos.add(alarmInfo);
            when(alarmService.find(anyString(), any(), eq(AlarmKeyEnum.TASK_INCREMENT_DELAY))).thenReturn(alarmInfos);
        }
        @DisplayName("test taskIncrementDelayAlarm method when equalsFlag is greater and replicateLag not greater alarmRule ms then taskReplicateLagCount is less than alarmRule point")
        @Test
        void test1(){
            AlarmRuleDto alarmRuleDto = getAlarmRuleDto();
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId(taskId));
            taskDto.setCurrentEventTimestamp(System.currentTimeMillis());
            MeasureAOP measureAOP = new MeasureAOP(taskService, alarmService, userService,alarmSettingService);
            ReflectionTestUtils.setField(measureAOP, "obsMap", obsMap);
            doAnswer(invocationOnMock -> {
                AlarmInfo alarmInfo = (AlarmInfo)invocationOnMock.getArgument(0);
                assertEquals(Level.RECOVERY,alarmInfo.getLevel());
                assertEquals(AlarmStatusEnum.RECOVER,alarmInfo.getStatus());
                assertEquals("TASK_INCREMENT_DELAY_RECOVER",alarmInfo.getSummary());
                return null;
            }).when(alarmService).save(any());
            measureAOP.taskIncrementDelayAlarm(taskDto,taskId,10,alarmRuleDto);

        }
        @DisplayName("test taskIncrementDelayAlarm method when equalsFlag is greater and replicateLag greater alarmRule ms and taskReplicateLagCount is greater than alarmRule point")
        @Test
        void test2(){
            AlarmRuleDto alarmRuleDto = getAlarmRuleDto();
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId(taskId));
            taskDto.setCurrentEventTimestamp(System.currentTimeMillis());
            MeasureAOP measureAOP = new MeasureAOP(taskService, alarmService, userService,alarmSettingService);
            ReflectionTestUtils.setField(measureAOP, "obsMap", obsMap);
            doAnswer(invocationOnMock -> {
                AlarmInfo alarmInfo = (AlarmInfo)invocationOnMock.getArgument(0);
                assertEquals(Level.WARNING,alarmInfo.getLevel());
                assertEquals(AlarmStatusEnum.ING,alarmInfo.getStatus());
                Map<String, Object> param = alarmInfo.getParam();
                String flag = param.get("flag").toString();
                assertEquals(MeasureAOP.GREATER,flag);
                return null;
            }).when(alarmService).save(any());
            measureAOP.taskIncrementDelayAlarm(taskDto, taskId, 500000, alarmRuleDto);
        }
        @DisplayName("test taskIncrementDelayAlarm method when equalsFlag is greater and replicateLag greater alarmRule ms and and info map is null ,so taskReplicateLagCount is less than alarmRule point")
        @Test
        void test3(){
            AlarmRuleDto alarmRuleDto = getAlarmRuleDto();
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId(taskId));
            taskDto.setCurrentEventTimestamp(System.currentTimeMillis());
            MeasureAOP measureAOP = new MeasureAOP(taskService, alarmService, userService,alarmSettingService);
            doAnswer(invocationOnMock -> {
                AlarmInfo alarmInfo = (AlarmInfo)invocationOnMock.getArgument(0);
                assertEquals(Level.RECOVERY,alarmInfo.getLevel());
                assertEquals(AlarmStatusEnum.RECOVER,alarmInfo.getStatus());
                assertEquals("TASK_INCREMENT_DELAY_RECOVER",alarmInfo.getSummary());
                return null;
            }).when(alarmService).save(any());
            measureAOP.taskIncrementDelayAlarm(taskDto, taskId, 500000, alarmRuleDto);
        }
        @DisplayName("test taskIncrementDelayAlarm method when equalsFlag is less and replicateLag less alarmRule ms and and info map is not null ,so taskReplicateLagCount is greater than alarmRule point")
        @Test
        void test4(){
            AlarmRuleDto alarmRuleDto = getAlarmRuleDto();
            alarmRuleDto.setEqualsFlag(-1);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId(taskId));
            taskDto.setCurrentEventTimestamp(System.currentTimeMillis());
            MeasureAOP measureAOP = new MeasureAOP(taskService, alarmService, userService,alarmSettingService);
            ReflectionTestUtils.setField(measureAOP, "obsMap", obsMap);
            doAnswer(invocationOnMock -> {
                AlarmInfo alarmInfo = (AlarmInfo)invocationOnMock.getArgument(0);
                assertEquals(Level.WARNING,alarmInfo.getLevel());
                assertEquals(AlarmStatusEnum.ING,alarmInfo.getStatus());
                Map<String, Object> param = alarmInfo.getParam();
                String flag = param.get("flag").toString();
                assertEquals(MeasureAOP.LESS,flag);
                return null;
            }).when(alarmService).save(any());
            measureAOP.taskIncrementDelayAlarm(taskDto, taskId, 3, alarmRuleDto);
        }
        @DisplayName("test taskIncrementDelayAlarm method when equalsFlag is less and replicateLag less alarmRule ms and and info map is not null ,so taskReplicateLagCount is greater than alarmRule point and continueTime greater 1 MINUTE")
        @Test
        void test5(){
            AlarmInfo listAlarmInfo = alarmInfos.get(0);
            listAlarmInfo.setFirstOccurrenceTime(new Date(System.currentTimeMillis()-1000000000));
            AlarmRuleDto alarmRuleDto = getAlarmRuleDto();
            alarmRuleDto.setEqualsFlag(-1);
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId(taskId));
            taskDto.setCurrentEventTimestamp(System.currentTimeMillis());
            MeasureAOP measureAOP = new MeasureAOP(taskService, alarmService, userService,alarmSettingService);
            ReflectionTestUtils.setField(measureAOP, "obsMap", obsMap);
            doAnswer(invocationOnMock -> {
                AlarmInfo alarmInfo = (AlarmInfo)invocationOnMock.getArgument(0);
                assertEquals(Level.WARNING,alarmInfo.getLevel());
                assertEquals(AlarmStatusEnum.ING,alarmInfo.getStatus());
                Map<String, Object> param = alarmInfo.getParam();
                String flag = param.get("flag").toString();
                assertEquals(MeasureAOP.LESS,flag);
                assertEquals("TASK_INCREMENT_DELAY_ALWAYS",alarmInfo.getSummary());
                return null;
            }).when(alarmService).save(any());
            measureAOP.taskIncrementDelayAlarm(taskDto, taskId, 3, alarmRuleDto);
        }
    }
    @Nested
    class AddAgentMeasurementTest{
        private TaskService taskService;
        private AlarmService alarmService;
        private UserService userService;
        private AlarmSettingService alarmSettingService;
        private MeasureAOP measureAOP;
        private TaskDto taskDto;
        UserDetail userDetail;

        AlarmRuleDto alarmRuleDto;

        public String taskId = "6682d405494d8d2a5c957f38";
        public String userId = "testUserId";


        @BeforeEach
        void setUp() {
            taskService = mock(TaskService.class);
            alarmService = mock(AlarmService.class);
            userService = mock(UserService.class);
            measureAOP = mock(MeasureAOP.class);
            alarmSettingService = mock(AlarmSettingService.class);
            ReflectionTestUtils.setField(measureAOP, "taskService", taskService);
            ReflectionTestUtils.setField(measureAOP, "alarmService", alarmService);
            ReflectionTestUtils.setField(measureAOP, "userService", userService);
            ReflectionTestUtils.setField(measureAOP, "alarmSettingService", alarmSettingService);

            taskDto = new TaskDto();
            taskDto.setId(MongoUtils.toObjectId(taskId));
            taskDto.setUserId("6682d405494d8d2a5c957f39");
            taskDto.setCurrentEventTimestamp(System.currentTimeMillis());
            when(taskService.findAll(any(Query.class))).thenReturn(Collections.singletonList(taskDto));
            alarmRuleDto = getAlarmRuleDto();
            List<AlarmRuleDto> alarmRuleDtoList=new ArrayList<>();
            alarmRuleDtoList.add(alarmRuleDto);

            Map<String, List<AlarmRuleDto>> ruleMap=new HashMap<>();
            ruleMap.put(taskId,alarmRuleDtoList);
            ruleMap.put("test", alarmRuleDtoList);
            when(alarmService.getAlarmRuleDtos(any())).thenReturn(ruleMap);

            userDetail = mock(UserDetail.class);
            when(userDetail.getUserId()).thenReturn(userId);
            when(userService.loadUserById(any())).thenReturn(userDetail);
            when(alarmSettingService.findAllAlarmSetting(userDetail)).thenReturn(Collections.emptyList());
        }
        @DisplayName("test addAgentMeasurement when sample type is task and have alarmRule is TASK_INCREMENT_DELAY")
        @Test
        void test1(){
            when(alarmService.checkOpen(any(),any(),any(),any(),anyList())).thenReturn(true);
            List<SampleRequest> list = new ArrayList<>();
            SampleRequest sampleRequest=new SampleRequest();

            Map<String, String> tags =new HashMap<>();
            tags.put("type","task");
            tags.put("taskId",taskId);
            sampleRequest.setTags(tags);

            Map<String,Number> vs=new HashMap<>();
            vs.put("replicateLag",20000);
            Sample sample=new Sample();
            sample.setVs(vs);
            sampleRequest.setSample(sample);

            list.add(sampleRequest);

            JoinPoint joinPoint = mock(JoinPoint.class);

            Object[] objects = new Object[10];
            objects[0]=list;
            when(joinPoint.getArgs()).thenReturn(objects);
            doCallRealMethod().when(measureAOP).addAgentMeasurement(joinPoint);
            measureAOP.addAgentMeasurement(joinPoint);
            verify(measureAOP,times(1)).taskIncrementDelayAlarm(taskDto,taskId, 20000, alarmRuleDto);
        }

        @DisplayName("test addAgentMeasurement when sample type is node")
        @Test
        void test2(){
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            TableNode node = new TableNode();
            node.setId("test");
            node.setName("table");
            nodes.add(node);
            when(dag.getSources()).thenReturn(nodes);
            when(dag.getNode("test")).thenReturn((Node)node);
            taskDto.setDag(dag);
            when(alarmService.checkOpen(any(),any(),any(),any(),anyList())).thenReturn(true);
            List<SampleRequest> list = new ArrayList<>();
            SampleRequest sampleRequest=new SampleRequest();

            Map<String, String> tags =new HashMap<>();
            tags.put("type","node");
            tags.put("taskId",taskId);
            tags.put("nodeId","test");
            sampleRequest.setTags(tags);

            Map<String,Number> vs=new HashMap<>();
            vs.put("replicateLag",20000);
            Sample sample=new Sample();
            sample.setVs(vs);
            sampleRequest.setSample(sample);

            list.add(sampleRequest);

            JoinPoint joinPoint = mock(JoinPoint.class);

            Object[] objects = new Object[10];
            objects[0]=list;
            when(joinPoint.getArgs()).thenReturn(objects);
            doCallRealMethod().when(measureAOP).addAgentMeasurement(joinPoint);
            measureAOP.addAgentMeasurement(joinPoint);
            verify(measureAOP,times(1)).supplmentDelayAvg(any(),any(),any(),any(),any(),any(),any());
        }

        @DisplayName("test addAgentMeasurement when sample type is node")
        @Test
        void test3(){
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            TableNode node = new TableNode();
            node.setId("test");
            node.setName("table");
            nodes.add(node);
            when(dag.getTargets()).thenReturn(nodes);
            when(dag.getNode("test")).thenReturn((Node)node);
            taskDto.setDag(dag);
            when(alarmService.checkOpen(any(),any(),any(),any(),anyList())).thenReturn(true);
            List<SampleRequest> list = new ArrayList<>();
            SampleRequest sampleRequest=new SampleRequest();

            Map<String, String> tags =new HashMap<>();
            tags.put("type","node");
            tags.put("taskId",taskId);
            tags.put("nodeId","test");
            sampleRequest.setTags(tags);

            Map<String,Number> vs=new HashMap<>();
            vs.put("replicateLag",20000);
            Sample sample=new Sample();
            sample.setVs(vs);
            sampleRequest.setSample(sample);

            list.add(sampleRequest);

            JoinPoint joinPoint = mock(JoinPoint.class);

            Object[] objects = new Object[10];
            objects[0]=list;
            when(joinPoint.getArgs()).thenReturn(objects);
            doCallRealMethod().when(measureAOP).addAgentMeasurement(joinPoint);
            measureAOP.addAgentMeasurement(joinPoint);
            verify(measureAOP,times(1)).supplmentDelayAvg(any(),any(),any(),any(),any(),any(),any());
        }

        @DisplayName("test addAgentMeasurement when sample type is node")
        @Test
        void test4(){
            DAG dag = mock(DAG.class);
            TableNode node = new TableNode();
            node.setId("test");
            node.setName("table");
            when(dag.getNode("test")).thenReturn((Node)node);
            taskDto.setDag(dag);
            when(alarmService.checkOpen(any(),any(),any(),any(),anyList())).thenReturn(true);
            List<SampleRequest> list = new ArrayList<>();
            SampleRequest sampleRequest=new SampleRequest();

            Map<String, String> tags =new HashMap<>();
            tags.put("type","node");
            tags.put("taskId",taskId);
            tags.put("nodeId","test");
            sampleRequest.setTags(tags);

            Map<String,Number> vs=new HashMap<>();
            vs.put("replicateLag",20000);
            Sample sample=new Sample();
            sample.setVs(vs);
            sampleRequest.setSample(sample);

            list.add(sampleRequest);

            JoinPoint joinPoint = mock(JoinPoint.class);

            Object[] objects = new Object[10];
            objects[0]=list;
            when(joinPoint.getArgs()).thenReturn(objects);
            doCallRealMethod().when(measureAOP).addAgentMeasurement(joinPoint);
            measureAOP.addAgentMeasurement(joinPoint);
            verify(measureAOP,times(1)).supplmentDelayAvg(any(),any(),any(),any(),any(),any(),any());
        }

        @DisplayName("batches task lookup via single $in query with slim DAG projection, deduplicates user/settings, isolates empty DAGs, and normalizes uppercase hex taskIds")
        @Test
        void testBatchProjectionDedupAndCaseInsensitiveHex() {
            String taskId1 = "6682d405494d8d2a5c957f38";
            String taskId2 = "6682d405494d8d2a5c957f40";
            String sharedUserId = "6682d405494d8d2a5c957f39";

            TaskDto dto1 = new TaskDto();
            dto1.setId(new ObjectId(taskId1));
            dto1.setName("task-1");
            dto1.setUserId(sharedUserId);
            dto1.setCurrentEventTimestamp(1000L);
            dto1.setSnapshotDoneAt(1000L);
            dto1.setStatus(TaskDto.STATUS_RUNNING);

            TaskDto dto2 = new TaskDto();
            dto2.setId(new ObjectId(taskId2));
            dto2.setName("task-2");
            dto2.setUserId(sharedUserId);
            dto2.setCurrentEventTimestamp(2000L);
            dto2.setSnapshotDoneAt(2000L);
            dto2.setStatus(TaskDto.STATUS_RUNNING);

            when(taskService.findAll(any(Query.class))).thenReturn(Arrays.asList(dto1, dto2));
            List<AlarmSettingDto> cachedSettings = Collections.singletonList(new AlarmSettingDto());
            when(alarmSettingService.findAllAlarmSetting(userDetail)).thenReturn(cachedSettings);

            Map<String, List<AlarmRuleDto>> rulesForTask1 = Collections.singletonMap(taskId1, Collections.singletonList(alarmRuleDto));
            Map<String, List<AlarmRuleDto>> rulesForTask2 = Collections.singletonMap(taskId2, Collections.singletonList(alarmRuleDto));
            when(alarmService.getAlarmRuleDtos(same(dto1))).thenReturn(rulesForTask1);
            when(alarmService.getAlarmRuleDtos(same(dto2))).thenReturn(rulesForTask2);
            when(alarmService.checkOpen(any(), any(), eq(AlarmKeyEnum.TASK_INCREMENT_DELAY), any(), eq(cachedSettings))).thenReturn(true);

            SampleRequest req1Upper = new SampleRequest();
            Map<String, String> tags1 = new HashMap<>();
            tags1.put("type", "task");
            tags1.put("taskId", taskId1.toUpperCase(Locale.ROOT));
            req1Upper.setTags(tags1);
            Sample s1 = new Sample();
            s1.setVs(Collections.singletonMap("replicateLag", 50000));
            req1Upper.setSample(s1);

            SampleRequest req1Again = new SampleRequest();
            Map<String, String> tags1Again = new HashMap<>();
            tags1Again.put("type", "task");
            tags1Again.put("taskId", taskId1);
            req1Again.setTags(tags1Again);
            Sample s1Again = new Sample();
            s1Again.setVs(Collections.singletonMap("replicateLag", 60000));
            req1Again.setSample(s1Again);

            SampleRequest req2 = new SampleRequest();
            Map<String, String> tags2 = new HashMap<>();
            tags2.put("type", "task");
            tags2.put("taskId", taskId2);
            req2.setTags(tags2);
            Sample s2 = new Sample();
            s2.setVs(Collections.singletonMap("replicateLag", 70000));
            req2.setSample(s2);

            JoinPoint joinPoint = mock(JoinPoint.class);
            when(joinPoint.getArgs()).thenReturn(new Object[]{Arrays.asList(req1Upper, req1Again, req2)});
            doCallRealMethod().when(measureAOP).addAgentMeasurement(joinPoint);

            measureAOP.addAgentMeasurement(joinPoint);

            ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
            verify(taskService, times(1)).findAll(queryCaptor.capture());
            verify(taskService, never()).findByTaskId(any(), any());
            Document fields = queryCaptor.getValue().getFieldsObject();
            assertFalse(fields.containsKey("dag"));
            assertTrue(fields.containsKey("dag.edges"));
            assertTrue(fields.containsKey("dag.nodes.id"));
            assertTrue(fields.containsKey("dag.nodes.type"));
            assertTrue(fields.containsKey("dag.nodes.name"));
            assertTrue(fields.containsKey("dag.nodes.connectionId"));
            assertTrue(fields.containsKey("dag.nodes.alarmRules"));
            assertTrue(fields.containsKey("dag.nodes.alarmSettings"));

            verify(userService, times(1)).loadUserById(new ObjectId(sharedUserId));
            verify(alarmSettingService, times(1)).findAllAlarmSetting(userDetail);
            verify(alarmService, times(1)).getAlarmRuleDtos(same(dto1));
            verify(alarmService, times(1)).getAlarmRuleDtos(same(dto2));

            assertNotNull(dto1.getDag());
            assertNotNull(dto2.getDag());
            assertNotSame(dto1.getDag(), dto2.getDag());
            assertEquals(dto1.getId(), dto1.getDag().getTaskId());
            assertEquals(dto2.getId(), dto2.getDag().getTaskId());

            verify(measureAOP, times(1)).taskIncrementDelayAlarm(same(dto1), eq(taskId1), eq(50000), eq(alarmRuleDto));
            verify(measureAOP, times(1)).taskIncrementDelayAlarm(same(dto1), eq(taskId1), eq(60000), eq(alarmRuleDto));
            verify(measureAOP, times(1)).taskIncrementDelayAlarm(same(dto2), eq(taskId2), eq(70000), eq(alarmRuleDto));
        }
    }

    @NotNull
    private static AlarmRuleDto getAlarmRuleDto() {
        AlarmRuleDto alarmRuleDto = new AlarmRuleDto();
        alarmRuleDto.setKey(AlarmKeyEnum.TASK_INCREMENT_DELAY);
        alarmRuleDto.setPoint(24);
        alarmRuleDto.setEqualsFlag(1);
        alarmRuleDto.setMs(40000);
        return alarmRuleDto;
    }
    @Nested
    class SetTaskSnapshotDateTest{
        AlarmService alarmService;
        MeasureAOP measureAOP;
        TaskService taskService;
        @BeforeEach
        void setUp(){
            alarmService = mock(AlarmService.class);
            taskService = mock(TaskService.class);
            measureAOP = new MeasureAOP(taskService,alarmService,null,null);
        }

        @Test
        void test_main(){
            Map<String, Number> vs = new HashMap<>();
            vs.put("snapshotStartAt", 123456789);
            vs.put("snapshotDoneAt", 123456789);
            vs.put("currentEventTimestamp", 123456789);
            when(alarmService.checkOpen(any(TaskDto.class),any(),any(),any(),any(UserDetail.class))).thenReturn(false);
            TaskDto taskDto = new TaskDto();
            taskDto.setSnapshotDoneAt(123456789L);
            taskDto.setCurrentEventTimestamp(123456789L);
            UpdateResult updateResult = mock(UpdateResult.class);
            when(taskService.update(any(),any(Update.class))).thenReturn(updateResult);
            measureAOP.setTaskSnapshotDate(vs,"test",taskDto,mock(UserDetail.class));
            verify(taskService,times(1)).update(any(Query.class),any(Update.class));
            verify(alarmService, never()).checkOpen(any(TaskDto.class), any(), any(), any(), any(UserDetail.class));
        }

        @Test
        void testReusesCachedAlarmSettingsOnlyWhenTransitionOccurs() {
            Map<String, Number> vs = new HashMap<>();
            vs.put("snapshotStartAt", 1000L);
            vs.put("snapshotDoneAt", 2500L);
            vs.put("currentEventTimestamp", 3000L);
            TaskDto taskDto = new TaskDto();
            taskDto.setStatus(TaskDto.STATUS_RUNNING);
            taskDto.setName("sync-task");
            taskDto.setAgentId("agent-1");
            taskDto.setUserId("user-1");

            List<AlarmSettingDto> cachedSettings = Collections.singletonList(new AlarmSettingDto());
            when(alarmService.checkOpen(eq(taskDto), isNull(), eq(AlarmKeyEnum.TASK_FULL_COMPLETE), isNull(), eq(cachedSettings))).thenReturn(true);
            when(alarmService.checkOpen(eq(taskDto), isNull(), eq(AlarmKeyEnum.TASK_INCREMENT_START), isNull(), eq(cachedSettings))).thenReturn(true);

            measureAOP.setTaskSnapshotDate(vs, "6682d405494d8d2a5c957f38", taskDto, mock(UserDetail.class), cachedSettings);

            verify(alarmService, times(1)).checkOpen(eq(taskDto), isNull(), eq(AlarmKeyEnum.TASK_FULL_COMPLETE), isNull(), eq(cachedSettings));
            verify(alarmService, times(1)).checkOpen(eq(taskDto), isNull(), eq(AlarmKeyEnum.TASK_INCREMENT_START), isNull(), eq(cachedSettings));
            verify(alarmService, never()).checkOpen(any(TaskDto.class), any(), any(), any(), any(UserDetail.class));
            verify(alarmService, times(2)).save(any(AlarmInfo.class));
            verify(taskService, times(1)).update(any(Query.class), any(Update.class));
        }
    }
}
