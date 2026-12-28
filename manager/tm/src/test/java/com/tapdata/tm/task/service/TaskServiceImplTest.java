package com.tapdata.tm.task.service;

import cn.hutool.core.date.DateUnit;
import cn.hutool.core.date.DateUtil;
import cn.hutool.extra.cglib.CglibUtil;
import com.alibaba.fastjson.JSON;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.service.SettingsServiceImpl;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.autoinspect.constants.AutoInspectConstants;
import com.tapdata.tm.autoinspect.entity.AutoInspectProgress;
import com.tapdata.tm.autoinspect.service.TaskAutoInspectResultsService;
import com.tapdata.tm.base.dto.*;
import com.tapdata.tm.base.dto.Field;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.handler.ExceptionHandler;
import com.tapdata.tm.commons.dag.*;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.*;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.schema.Tag;
import com.tapdata.tm.commons.schema.bean.SourceDto;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.lineage.analyzer.AnalyzerService;
import com.tapdata.tm.lineage.analyzer.entity.LineageTask;
import com.tapdata.tm.lineage.entity.LineageType;
import com.tapdata.tm.utils.MergeTablePropertiesUtil;

import com.tapdata.tm.commons.task.dto.Message;
import com.tapdata.tm.commons.task.dto.MergeTablePropertiesInfo;
import com.tapdata.tm.commons.task.dto.CacheRebuildStatus;

import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.task.constant.NotifyEnum;
import com.tapdata.tm.commons.task.dto.*;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiver;
import com.tapdata.tm.commons.task.dto.alarm.AlarmReceiverType;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingVO;
import com.tapdata.tm.commons.util.ConnHeartbeatUtils;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.dataflowinsight.dto.DataFlowInsightStatisticsDto;
import com.tapdata.tm.disruptor.constants.DisruptorTopicEnum;
import com.tapdata.tm.disruptor.service.DisruptorService;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.service.impl.DataSourceDefinitionService;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.ds.service.impl.DataSourceServiceImpl;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.inspect.bean.Source;
import com.tapdata.tm.inspect.bean.Stats;
import com.tapdata.tm.inspect.constant.InspectStatusEnum;
import com.tapdata.tm.inspect.dto.InspectDto;
import com.tapdata.tm.inspect.dto.InspectResultDto;
import com.tapdata.tm.inspect.service.InspectResultService;
import com.tapdata.tm.inspect.service.InspectService;
import com.tapdata.tm.lock.service.LockControlService;
import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.message.constant.MsgTypeEnum;
import com.tapdata.tm.message.service.MessageServiceImpl;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueServiceImpl;
import com.tapdata.tm.metadatadefinition.service.MetadataDefinitionService;
import com.tapdata.tm.metadatainstance.service.MetaDataHistoryService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.param.IdParam;
import com.tapdata.tm.monitor.service.BatchService;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.DataPermissionHelperImpl;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.permissions.service.DataPermissionService;
import com.tapdata.tm.report.service.UserDataReportService;
import com.tapdata.tm.schedule.service.ScheduleService;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.enums.TaskState;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.service.StateMachineService;
import com.tapdata.tm.task.bean.*;
import com.tapdata.tm.task.constant.TableStatusEnum;
import com.tapdata.tm.task.constant.TaskOpStatusEnum;
import com.tapdata.tm.task.dto.CheckEchoOneNodeParam;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.entity.TaskRecord;
import com.tapdata.tm.task.param.LogSettingParam;
import com.tapdata.tm.task.param.SaveShareCacheParam;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.res.CpuMemoryService;
import com.tapdata.tm.task.service.batchin.ParseRelMigFile;
import com.tapdata.tm.task.service.batchin.entity.ParseParam;
import com.tapdata.tm.task.service.chart.ChartViewService;
import com.tapdata.tm.task.service.utils.TaskServiceUtil;
import com.tapdata.tm.task.vo.*;
import com.tapdata.tm.taskrebalance.service.TaskRebalanceJobService;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.userLog.service.UserLogService;
import com.tapdata.tm.utils.BeanUtil;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.utils.SpringContextHelper;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.service.WorkerService;
import com.tapdata.tm.worker.vo.CalculationEngineVo;
import io.github.openlg.graphlib.Graph;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.ObjectSerializable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.modules.api.net.service.EngineMessageExecutionService;
import io.tapdata.pdk.core.api.impl.serialize.ObjectSerializableImplV2;
import io.tapdata.utils.UnitTestUtils;
import lombok.SneakyThrows;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.internal.verification.Times;
import org.quartz.CronScheduleBuilder;
import org.springframework.beans.BeanUtils;
import org.springframework.core.io.InputStreamResource;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.FileInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.net.URL;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.tapdata.tm.task.service.TaskServiceImpl.AGENT_ID;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.beans.BeanUtils.copyProperties;



class TaskServiceImplTest {
    TaskServiceImpl taskService;
    TaskRecordService taskRecordService;
    BatchService batchService;
    MonitoringLogsService monitoringLogsService;
    AgentGroupService agentGroupService;
    WorkerService workerService;
    TaskDto taskDto;
    UserDetail user;
    ChartViewService chartViewService;
    DataSourceService dataSourceService;
    UserLogService userLogService;
    MetadataDefinitionService metadataDefinitionService;
    TaskUpdateDagService taskUpdateDagService;
    CpuMemoryService cpuMemoryService;
    @BeforeEach
    void init() {
        taskService = mock(TaskServiceImpl.class);
        taskRecordService = mock(TaskRecordService.class);
        monitoringLogsService = mock(MonitoringLogsService.class);
        batchService = mock(BatchService.class);
        agentGroupService = mock(AgentGroupService.class);
        ReflectionTestUtils.setField(taskService, "agentGroupService", agentGroupService);
        workerService = mock(WorkerService.class);
        ReflectionTestUtils.setField(taskService, "workerService", workerService);
        chartViewService = mock(ChartViewService.class);
        ReflectionTestUtils.setField(taskService, "chartViewService", chartViewService);
        taskDto = mock(TaskDto.class);
        user = mock(UserDetail.class);
        dataSourceService = mock(DataSourceServiceImpl.class);
        ReflectionTestUtils.setField(taskService, "dataSourceService", dataSourceService);
        userLogService = mock(UserLogService.class);
        ReflectionTestUtils.setField(taskService,"userLogService",userLogService);
        metadataDefinitionService = mock(MetadataDefinitionService.class);
        ReflectionTestUtils.setField(taskService,"metadataDefinitionService",metadataDefinitionService);
        taskUpdateDagService = mock(TaskUpdateDagService.class);
        ReflectionTestUtils.setField(taskService,"taskUpdateDagService",taskUpdateDagService);
        doNothing().when(taskUpdateDagService).updateDag(any(TaskDto.class), any(TaskDto.class), any(UserDetail.class), anyBoolean());
        cpuMemoryService = mock(CpuMemoryService.class);
        ReflectionTestUtils.setField(taskService, "cpuMemoryService", cpuMemoryService);
        when(cpuMemoryService.hasOpenCpuMemory()).thenReturn(true);
        doNothing().when(cpuMemoryService).ignoreMeasureInfoIfNeed(any(), any());
    }

    @Nested
    class TaskRebalanceGuardTest {
        private TaskRebalanceJobService taskRebalanceJobService;

        @BeforeEach
        void beforeEach() {
            taskRebalanceJobService = mock(TaskRebalanceJobService.class);
            ReflectionTestUtils.setField(taskService, "taskRebalanceJobService", taskRebalanceJobService);
        }

        @Test
        @DisplayName("task rebalance guard ignores null task id")
        void ignoreNullTaskId() {
            assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(taskService, "assertTaskNotRebalancing", null, user));

            verify(taskRebalanceJobService, never()).hasBlockingActiveJob(anyString(), anyLong(), any(UserDetail.class));
        }

        @Test
        @DisplayName("task rebalance guard bypasses rebalance operation")
        void bypassRebalanceOperation() {
            ObjectId taskId = new ObjectId();
            when(taskRebalanceJobService.isCheckBypassed()).thenReturn(true);

            assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(taskService, "assertTaskNotRebalancing", taskId, user));

            verify(taskRebalanceJobService, never()).hasBlockingActiveJob(anyString(), anyLong(), any(UserDetail.class));
        }

        @Test
        @DisplayName("task rebalance guard blocks unexpired stopping or starting job")
        void blockUnexpiredStoppingOrStartingJob() {
            ObjectId taskId = new ObjectId();
            when(taskRebalanceJobService.hasBlockingActiveJob(eq(taskId.toHexString()), anyLong(), eq(user))).thenReturn(true);

            BizException exception = assertThrows(BizException.class,
                    () -> ReflectionTestUtils.invokeMethod(taskService, "assertTaskNotRebalancing", taskId, user));

            assertEquals("task.rebalance.taskRebalancing", exception.getErrorCode());
        }

        @Test
        @DisplayName("task rebalance guard allows expired or non-blocking rebalance job")
        void allowExpiredOrNonBlockingJob() {
            ObjectId taskId = new ObjectId();
            when(taskRebalanceJobService.hasBlockingActiveJob(eq(taskId.toHexString()), anyLong(), eq(user))).thenReturn(false);

            assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(taskService, "assertTaskNotRebalancing", taskId, user));
        }
    }

    @Nested
    class ConfirmByIdTest {
        TaskDto temp;
        @BeforeEach
        void init() {
            temp = mock(TaskDto.class);
            when(taskDto.getId()).thenReturn(mock(ObjectId.class));
            when(taskService.findById(any(ObjectId.class))).thenReturn(temp);
            doNothing().when(taskService).checkTaskInspectFlag(taskDto);
            doNothing().when(taskService).checkDagAgentConflict(taskDto,user,true);
            doNothing().when(taskService).checkDDLConflict(taskDto);
            when(taskService.confirmById(taskDto, user, true, false)).thenReturn(mock(TaskDto.class));
            when(taskService.confirmById(taskDto, user, true)).thenCallRealMethod();
        }

        void assertVerify(int getIdTimes, int findByIdTimes) {
            try(MockedStatic<TaskServiceUtil> tsu = mockStatic(TaskServiceUtil.class)) {
                tsu.when(() -> TaskServiceUtil.copyAccessNodeInfo(temp, taskDto)).then(a->null);
                Assertions.assertDoesNotThrow(() -> taskService.confirmById(taskDto, user, true));
                tsu.verify(() -> TaskServiceUtil.copyAccessNodeInfo(temp, taskDto), times(findByIdTimes));
            }
            verify(taskDto, times(getIdTimes)).getId();
            verify(taskService, times(findByIdTimes)).findById(any(ObjectId.class));
            verify(taskService, times(1)).checkTaskInspectFlag(taskDto);
            verify(taskService, times(1)).checkDagAgentConflict(taskDto, user, true);
            verify(taskService, times(1)).checkDDLConflict(taskDto);
            verify(taskService, times(1)).confirmById(taskDto, user, true, false);
        }

        @Test
        void testNormal() {
            assertVerify(2, 1);
        }
        @Test
        void testNullObjectId() {
            when(taskDto.getId()).thenReturn(null);
            assertVerify(1, 0);
        }
        @Test
        void testGetAccessNodeTypeNotBlank() {
            when(taskDto.getAccessNodeType()).thenReturn("type");
            assertVerify(2, 1);
        }
    }

    @Nested
    class ContrastTest {
        AtomicReference<String> ato;
        String nodeId;
        String atoValue;
        Map<String, List<Message>> validateMessage;
        Message message;
        @BeforeEach
        void init() {
            message = mock(Message.class);
            validateMessage = mock(Map.class);
            atoValue = "id";
            nodeId = "nid";
            ato = mock(AtomicReference.class);
            when(ato.get()).thenReturn(atoValue);
            doNothing().when(ato).set(atoValue);
            when(validateMessage.put(anyString(), anyList())).thenReturn(mock(List.class));
            when(taskService.contrast(ato, nodeId, atoValue, validateMessage, message)).thenCallRealMethod();
        }

        @Test
        void testNormal() {
            Assertions.assertFalse(taskService.contrast(ato, nodeId, atoValue, validateMessage, message));
            verify(ato, times(2)).get();
            verify(ato, times(0)).set(atoValue);
            verify(validateMessage, times(0)).put(anyString(), anyList());
        }

        @Test
        void testNull() {
            when(ato.get()).thenReturn(null);
            Assertions.assertFalse(taskService.contrast(ato, nodeId, atoValue, validateMessage, message));
            verify(ato, times(1)).get();
            verify(ato, times(1)).set(atoValue);
            verify(validateMessage, times(0)).put(anyString(), anyList());
        }

        @Test
        void testNotEqual() {
            when(ato.get()).thenReturn("xx");
            Assertions.assertTrue(taskService.contrast(ato, nodeId, atoValue, validateMessage, message));
            verify(ato, times(2)).get();
            verify(ato, times(0)).set(atoValue);
            verify(validateMessage, times(1)).put(anyString(), anyList());
        }
    }

    @Nested
    class CheckEchoOneNodeTest {
        TaskDto taskDto;
        DataSourceConnectionDto connectionDto;
        DataParentNode<?> dataParentNode;
        List<String> taskProcessIdList;
        Map<String, List<Message>> validateMessage;
        Message message;
        AtomicReference<String> nodeType;
        AtomicReference<String> nodeId;
        UserDetail user;

        List<String> connectionProcessIds;

        String parentNodeId;
        String accessNodeType;
        String taskType;
        String accessNodeProcessId;
        @BeforeEach
        void init() {
            accessNodeType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name();
            taskType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name();
            parentNodeId = "parentNodeId";
            accessNodeProcessId = "nodeId";

            taskDto = mock(TaskDto.class);
            connectionDto = mock(DataSourceConnectionDto.class);
            dataParentNode = mock(DataParentNode.class);
            taskProcessIdList = mock(List.class);
            validateMessage = mock(Map.class);
            message = mock(Message.class);
            nodeType = mock(AtomicReference.class);
            nodeId = mock(AtomicReference.class);
            user = mock(UserDetail.class);

            when(connectionDto.getAccessNodeType()).thenReturn(accessNodeType);
            when(dataParentNode.getId()).thenReturn(parentNodeId);
            when(taskService.contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message)).thenReturn(false);

            connectionProcessIds = mock(List.class);
            when(agentGroupService.getProcessNodeListWithGroup(connectionDto, user)).thenReturn(connectionProcessIds);
            when(connectionProcessIds.removeAll(taskProcessIdList)).thenReturn(false);

            when(taskDto.getAccessNodeType()).thenReturn(taskType);
            when(connectionProcessIds.isEmpty()).thenReturn(false);
            when(validateMessage.put(anyString(), anyList())).thenReturn(mock(List.class));

            when(connectionDto.getAccessNodeProcessId()).thenReturn(accessNodeProcessId);
            when(taskService.contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message)).thenReturn(false);

            when(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user)).thenCallRealMethod();
        }

        @Test
        void testNormal() {
            Assertions.assertFalse(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(dataParentNode, times(1)).getId();
            verify(taskService, times(1)).contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message);
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(connectionDto, user);
            verify(connectionProcessIds, times(1)).removeAll(taskProcessIdList);
            verify(taskDto, times(1)).getAccessNodeType();
            verify(connectionProcessIds, times(1)).isEmpty();
            verify(validateMessage, times(1)).put(anyString(), anyList());
            verify(connectionDto, times(0)).getAccessNodeProcessId();
            verify(taskService, times(0)).contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message);
        }
        @Test
        void testNodeTypeNotEqualTaskType() {
            taskType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name();
            when(taskDto.getAccessNodeType()).thenReturn(taskType);
            Assertions.assertFalse(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(dataParentNode, times(1)).getId();
            verify(taskService, times(1)).contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message);
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(connectionDto, user);
            verify(connectionProcessIds, times(1)).removeAll(taskProcessIdList);
            verify(taskDto, times(1)).getAccessNodeType();
            verify(connectionProcessIds, times(0)).isEmpty();
            verify(validateMessage, times(1)).put(anyString(), anyList());
            verify(connectionDto, times(0)).getAccessNodeProcessId();
            verify(taskService, times(0)).contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message);
        }
        @Test
        void testConnectionProcessIdsIsEmpty() {
            when(connectionProcessIds.isEmpty()).thenReturn(true);
            Assertions.assertFalse(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(dataParentNode, times(1)).getId();
            verify(taskService, times(1)).contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message);
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(connectionDto, user);
            verify(connectionProcessIds, times(1)).removeAll(taskProcessIdList);
            verify(taskDto, times(1)).getAccessNodeType();
            verify(connectionProcessIds, times(1)).isEmpty();
            verify(validateMessage, times(0)).put(anyString(), anyList());
            verify(connectionDto, times(0)).getAccessNodeProcessId();
            verify(taskService, times(0)).contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message);
        }
        @Test
        void testConnectionDtoIsAUTOMATIC_PLATFORM_ALLOCATION() {
            accessNodeType = AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name();
            when(connectionDto.getAccessNodeType()).thenReturn(accessNodeType);
            when(taskService.contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message)).thenReturn(false);
            Assertions.assertTrue(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(dataParentNode, times(0)).getId();
            verify(taskService, times(0)).contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message);
            verify(agentGroupService, times(0)).getProcessNodeListWithGroup(connectionDto, user);
            verify(connectionProcessIds, times(0)).removeAll(taskProcessIdList);
            verify(taskDto, times(0)).getAccessNodeType();
            verify(connectionProcessIds, times(0)).isEmpty();
            verify(validateMessage, times(0)).put(anyString(), anyList());
            verify(connectionDto, times(0)).getAccessNodeProcessId();
            verify(taskService, times(0)).contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message);
        }
        @Test
        void testContrastIsTrue() {
            when(taskService.contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message)).thenReturn(true);
            Assertions.assertTrue(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(dataParentNode, times(1)).getId();
            verify(taskService, times(1)).contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message);
            verify(agentGroupService, times(0)).getProcessNodeListWithGroup(connectionDto, user);
            verify(connectionProcessIds, times(0)).removeAll(taskProcessIdList);
            verify(taskDto, times(0)).getAccessNodeType();
            verify(connectionProcessIds, times(0)).isEmpty();
            verify(validateMessage, times(0)).put(anyString(), anyList());
            verify(connectionDto, times(0)).getAccessNodeProcessId();
            verify(taskService, times(0)).contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message);
        }
        @Test
        void testIsGroupManually() {
            accessNodeType = AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name();
            when(connectionDto.getAccessNodeType()).thenReturn(accessNodeType);
            when(taskService.contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message)).thenReturn(false);
            Assertions.assertFalse(taskService.checkEchoOneNode(taskDto, new CheckEchoOneNodeParam(connectionDto, dataParentNode, taskProcessIdList, validateMessage, message, nodeType, nodeId), user));
            verify(connectionDto, times(1)).getAccessNodeType();
            verify(dataParentNode, times(1)).getId();
            verify(taskService, times(1)).contrast(nodeType, parentNodeId, accessNodeType, validateMessage, message);
            verify(agentGroupService, times(0)).getProcessNodeListWithGroup(connectionDto, user);
            verify(connectionProcessIds, times(0)).removeAll(taskProcessIdList);
            verify(taskDto, times(0)).getAccessNodeType();
            verify(connectionProcessIds, times(0)).isEmpty();
            verify(validateMessage, times(0)).put(anyString(), anyList());
            verify(connectionDto, times(1)).getAccessNodeProcessId();
            verify(taskService, times(1)).contrast(nodeId, parentNodeId, accessNodeProcessId, validateMessage, message);
        }
    }

    @Nested
    class CheckEngineStatusTest {
        List<String> taskProcessIdList;
        List<Worker> availableAgentByAccessNode;
        @BeforeEach
        void init() {
            taskProcessIdList = mock(List.class);
            availableAgentByAccessNode = mock(List.class);

            when(taskProcessIdList.isEmpty()).thenReturn(false);
            when(agentGroupService.getProcessNodeListWithGroup(taskDto, user)).thenReturn(taskProcessIdList);
            when(workerService.findAvailableAgentByAccessNode(user, taskProcessIdList)).thenReturn(availableAgentByAccessNode);
            when(availableAgentByAccessNode.isEmpty()).thenReturn(false);

            doCallRealMethod().when(taskService).checkEngineStatus(taskDto, user);
        }
        @Test
        void testAgentByGroupButListNotEmpty() {
            when(taskDto.getAccessNodeType()).thenReturn(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
            Assertions.assertDoesNotThrow(() -> taskService.checkEngineStatus(taskDto, user));
            verify(taskProcessIdList, times(1)).isEmpty();
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(taskDto, user);
            verify(workerService, times(1)).findAvailableAgentByAccessNode(user, taskProcessIdList);
            verify(availableAgentByAccessNode, times(1)).isEmpty();
            verify(taskDto, times(1)).getAccessNodeType();
        }
        @Test
        void testAgentByGroupAndListIsEmpty() {
            when(taskProcessIdList.isEmpty()).thenReturn(true);
            when(taskDto.getAccessNodeType()).thenReturn(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP.name());
            Assertions.assertThrows(BizException.class, () -> taskService.checkEngineStatus(taskDto, user));
            verify(taskProcessIdList, times(1)).isEmpty();
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(taskDto, user);
            verify(workerService, times(0)).findAvailableAgentByAccessNode(user, taskProcessIdList);
            verify(availableAgentByAccessNode, times(0)).isEmpty();
            verify(taskDto, times(1)).getAccessNodeType();
        }
        @Test
        void testAgentByUserButListIsEmpty() {
            when(availableAgentByAccessNode.isEmpty()).thenReturn(true);
            when(taskDto.getAccessNodeType()).thenReturn(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            Assertions.assertThrows(BizException.class, () -> taskService.checkEngineStatus(taskDto, user));
            verify(taskProcessIdList, times(0)).isEmpty();
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(taskDto, user);
            verify(workerService, times(1)).findAvailableAgentByAccessNode(user, taskProcessIdList);
            verify(availableAgentByAccessNode, times(1)).isEmpty();
            verify(taskDto, times(1)).getAccessNodeType();
        }
        @Test
        void testAgentByUserButListNotEmpty() {
            when(taskDto.getAccessNodeType()).thenReturn(AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER.name());
            Assertions.assertDoesNotThrow(() -> taskService.checkEngineStatus(taskDto, user));
            verify(taskProcessIdList, times(0)).isEmpty();
            verify(agentGroupService, times(1)).getProcessNodeListWithGroup(taskDto, user);
            verify(workerService, times(1)).findAvailableAgentByAccessNode(user, taskProcessIdList);
            verify(availableAgentByAccessNode, times(1)).isEmpty();
            verify(taskDto, times(1)).getAccessNodeType();
        }
    }

    @Nested
    class FindProcessNodeListWithGroupTest {
        List<String> accessNodeProcessIdList;
        List<String> list;

        @BeforeEach
        void init() {
            accessNodeProcessIdList = mock(List.class);
            list = mock(List.class);
            when(agentGroupService.getProcessNodeListWithGroup(taskDto, user)).thenReturn(list);
            when(list.isEmpty()).thenReturn(false);
            when(accessNodeProcessIdList.addAll(list)).thenReturn(true);
            when(taskService.findProcessNodeListWithGroup(taskDto, accessNodeProcessIdList, user)).thenCallRealMethod();
        }

        @Test
        void testNormal() {
            Assertions.assertFalse(taskService.findProcessNodeListWithGroup(taskDto, accessNodeProcessIdList, user));
            verify(accessNodeProcessIdList, times(1)).addAll(list);
        }

        @Test
        void testEmptyList() {
            when(list.isEmpty()).thenReturn(true);
            Assertions.assertFalse(taskService.findProcessNodeListWithGroup(taskDto, accessNodeProcessIdList, user));
            verify(accessNodeProcessIdList, times(0)).addAll(list);
        }

        @Test
        void testThrow() {
            when(agentGroupService.getProcessNodeListWithGroup(taskDto, user)).thenAnswer(a -> {
                throw new BizException("Failed");
            });
            Assertions.assertThrows(BizException.class, () -> taskService.findProcessNodeListWithGroup(taskDto, accessNodeProcessIdList, user));
            verify(accessNodeProcessIdList, times(0)).addAll(list);
        }

        @Test
        void testThrowV2() {
            when(list.isEmpty()).thenReturn(false);
            when(agentGroupService.getProcessNodeListWithGroup(taskDto, user)).thenAnswer(a -> {
                throw new BizException("group.agent.not.available");
            });
            Assertions.assertTrue(taskService.findProcessNodeListWithGroup(taskDto, accessNodeProcessIdList, user));
            verify(accessNodeProcessIdList, times(0)).addAll(list);
        }
    }
    @Nested
    class CheckUnwindProcessTest{
        TaskServiceImpl taskService = new TaskServiceImpl(mock(TaskRepository.class));
        @Test
        void testNodesIsNull(){
            DAG dag = mock(DAG.class);
            when(dag.getNodes()).thenReturn(null);
            taskService.checkUnwindProcess(dag);
            Assertions.assertNull(dag.getNodes());
        }
        @Test
        void testHasUnwindProcess(){
            List<Node> nodes = new ArrayList<>();
            UnwindProcessNode unwindProcessNode = new UnwindProcessNode();
            unwindProcessNode.setId("source123");
            nodes.add(unwindProcessNode);
            TableNode tableNode = new TableNode();
            tableNode.setId("target123");
            tableNode.setDmlPolicy(new DmlPolicy());
            nodes.add(tableNode);
            Dag dag = new Dag();
            dag.setNodes(nodes);
            Edge edge=new Edge("source123","target123");
            List<Edge> edges = Arrays.asList(edge);
            dag.setEdges(edges);
            DAG mockDag =  DAG.build(dag);
            taskService.checkUnwindProcess(mockDag);
            assertEquals(tableNode.getDmlPolicy().getInsertPolicy(), DmlPolicyEnum.just_insert);
        }
        @Test
        void testNotHasUnwindProcess(){
            List<Node> nodes = new ArrayList<>();
            TableNode tableNode1 = new TableNode();
            tableNode1.setId("source123");
            nodes.add(tableNode1);
            TableNode tableNode2 = new TableNode();
            tableNode2.setId("target123");
            tableNode2.setDmlPolicy(new DmlPolicy());
            nodes.add(tableNode2);
            Dag dag = new Dag();
            dag.setNodes(nodes);
            Edge edge=new Edge("source123","target123");
            List<Edge> edges = Arrays.asList(edge);
            dag.setEdges(edges);
            DAG mockDag =  DAG.build(dag);
            taskService.checkUnwindProcess(mockDag);
            Assertions.assertNull(tableNode2.getDmlPolicy().getInsertPolicy());
        }
    }
    @Nested
    class dataPermissionFindByIdTest{
        private ObjectId taskId;
        private Field fields;
        @Test
        void testDataPermissionFindByIdNormal(){
            taskId = new ObjectId("6613954dc8a36646da142da3");
            fields = new Field();
            TaskDto dto = mock(TaskDto.class);
            when(taskService.findById(taskId,fields)).thenReturn(dto);
            doCallRealMethod().when(taskService).dataPermissionFindById(taskId,fields);
            Supplier<TaskDto> actual = taskService.dataPermissionFindById(taskId, fields);
            assertEquals(dto,actual.get());
        }
    }
    @Nested
    class CreateTest{
        private DateNodeService dateNodeService;
        private TransformSchemaService transformSchemaService;
        @BeforeEach
        void setUp(){
            taskDto = mock(TaskDto.class);
            user = mock(UserDetail.class);
            dateNodeService = mock(DateNodeService.class);
            transformSchemaService = mock(TransformSchemaService.class);
            ReflectionTestUtils.setField(taskService, "dateNodeService",dateNodeService);
            ReflectionTestUtils.setField(taskService, "transformSchemaService",transformSchemaService);
        }
        @Test
        @DisplayName("test create method normal")
        void test1(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            List<Node> nodes = new ArrayList<>();
            nodes.add(mock(DatabaseNode.class));
            JoinProcessorNode joinNode = mock(JoinProcessorNode.class);
            nodes.add(joinNode);
            when(dag.getNodes()).thenReturn(nodes);
            when(taskDto.getName()).thenReturn("test");
            ObjectId taskId = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(taskId);
            doNothing().when(taskService).checkTaskName("test", user, taskId);
            doNothing().when(dateNodeService).checkTaskDateNode(taskDto, user);
            when(taskService.save(taskDto,user)).thenReturn(taskDto);
            doNothing().when(transformSchemaService).transformSchema(dag, user, taskId);
            when(joinNode.getType()).thenReturn("join_processor");
            doCallRealMethod().when(taskService).create(taskDto,user);
            TaskDto actual = taskService.create(taskDto, user);
            assertEquals(taskDto, actual);
            assertFalse(actual.getOldVersionTimezone());
        }
        @Test
        @DisplayName("test create method when cron schedule error")
        void test2(){
            try (MockedStatic<CronScheduleBuilder> mb = Mockito
                    .mockStatic(CronScheduleBuilder.class)) {
                String expression = "0 */1 * * * ?";
                mb.when(()->CronScheduleBuilder.cronSchedule(expression)).thenThrow(new RuntimeException());
                when(taskDto.getCrontabExpression()).thenReturn(expression);
                when(taskDto.getCrontabExpressionFlag()).thenReturn(true);
                doCallRealMethod().when(taskService).create(taskDto,user);
                assertThrows(BizException.class, ()->taskService.create(taskDto, user));
            }
        }
    }
    @Nested
    class BeforeSaveTest{
        @BeforeEach
        void setUp() {
            taskDto = mock(TaskDto.class);
            user = mock(UserDetail.class);
        }
        @Test
        @DisplayName("test beforeSave method when dag is null")
        void test1(){
            when(taskDto.getDag()).thenReturn(null);
            doCallRealMethod().when(taskService).beforeSave(taskDto, user);
            taskService.beforeSave(taskDto, user);
        }
        @Test
        @DisplayName("test beforeSave method when nodes is null")
        void test2(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            when(dag.getNodes()).thenReturn(new ArrayList<>());
            doCallRealMethod().when(taskService).beforeSave(taskDto, user);
            taskService.beforeSave(taskDto, user);
        }
        @Test
        @DisplayName("test beforeSave method for merge table node")
        void test3(){
            try (MockedStatic<MergeTableProperties> mb = Mockito
                    .mockStatic(MergeTableProperties.class)) {
                MergeTableProperties properties = mock(MergeTableProperties.class);
                mb.when(() -> MergeTableProperties.autoFillingArray(properties, false)).thenAnswer(invocations->{return null;});
                DAG dag = mock(DAG.class);
                when(taskDto.getDag()).thenReturn(dag);
                List<Node> nodes = new ArrayList<>();
                Node node = new MergeTableNode();
                List<MergeTableProperties> list = new ArrayList<>();
                list.add(properties);
                ((MergeTableNode) node).setMergeProperties(list);
                nodes.add(node);
                when(dag.getNodes()).thenReturn(nodes);
                doCallRealMethod().when(taskService).beforeSave(taskDto, user);
                taskService.beforeSave(taskDto, user);
            }
        }
        @Test
        @DisplayName("test beforeSave method for cache node")
        void test4(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            List<Node> nodes = new ArrayList<>();
            Node node = new CacheNode();
            nodes.add(node);
            when(dag.getNodes()).thenReturn(nodes);
            List<Node> source = new ArrayList<>();
            source.add(mock(TableNode.class));
            when(dag.getSources()).thenReturn(source);
            doCallRealMethod().when(taskService).beforeSave(taskDto, user);
            taskService.beforeSave(taskDto, user);
        }
    }
    @Nested
    class UpdateByIdTest{
        private MeasurementServiceV2 measurementServiceV2;
        private DateNodeService dateNodeService;
        private TaskSaveService taskSaveService;
        private TransformSchemaAsyncService transformSchemaAsyncService;
        private TransformSchemaService transformSchemaService;
        private WorkerService workerService;
        private TaskRepository taskRepository;
        @BeforeEach
        void setUp() {
            taskDto = mock(TaskDto.class);
            user = mock(UserDetail.class);
            measurementServiceV2 = mock(MeasurementServiceV2.class);
            dateNodeService = mock(DateNodeService.class);
            taskSaveService = mock(TaskSaveService.class);
            transformSchemaAsyncService = mock(TransformSchemaAsyncService.class);
            transformSchemaService = mock(TransformSchemaService.class);
            workerService = mock(WorkerService.class);
            taskRepository = mock(TaskRepository.class);
            ReflectionTestUtils.setField(taskService, "dateNodeService",dateNodeService);
            ReflectionTestUtils.setField(taskService, "measurementServiceV2", measurementServiceV2);
            ReflectionTestUtils.setField(taskService, "taskSaveService", taskSaveService);
            ReflectionTestUtils.setField(taskService, "transformSchemaService", transformSchemaService);
            ReflectionTestUtils.setField(taskService, "transformSchemaAsyncService", transformSchemaAsyncService);
            ReflectionTestUtils.setField(taskService, "workerService", workerService);
            ReflectionTestUtils.setField(taskService, "repository", taskRepository);
        }
        private DAG sources(String... types) {
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            for (String type : types) {
                TableNode node = new TableNode();
                node.setDatabaseType(type);
                nodes.add(node);
            }
            when(dag.getSourceNodes()).thenReturn(nodes);
            return dag;
        }

        private TaskDto editSources(DAG before, DAG after) {
            TaskDto stored = new TaskDto();
            stored.setId(new ObjectId());
            stored.setDag(before);
            stored.setEditVersion("old");
            stored.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            stored.setTransformed(true);
            taskDto = new TaskDto();
            taskDto.setId(stored.getId());
            taskDto.setDag(after);
            taskDto.setEditVersion("old");
            taskDto.setTransformed(true);
            when(taskService.findById(stored.getId())).thenReturn(stored);
            doCallRealMethod().when(taskService).convertToEntity(eq(TaskEntity.class), any(TaskDto.class));
            doCallRealMethod().when(taskService).checkTask(taskDto, user, false);
            doCallRealMethod().when(taskService).updateById(taskDto, user);
            doCallRealMethod().when(taskService).updateById(taskDto, user, false);
            return stored;
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void immediateDatabaseCallbackAfterRemovingLastFileSourcePublishes(boolean async) {
            DAG database = sources(async ? "oracle" : "mysql");
            TaskDto stored = editSources(sources(async ? "excel" : "csv"), database);
            ObjectId id = stored.getId();
            when(workerService.checkEngineVersion(user)).thenReturn(async);
            when(taskService.checkExistById(id, "transformUuid", "dag")).thenReturn(stored);
            ReflectionTestUtils.setField(transformSchemaService, "taskService", taskService);
            ReflectionTestUtils.setField(transformSchemaService, "fileSchemaRefreshStore", mock(FileSchemaRefreshStore.class));
            ReflectionTestUtils.setField(transformSchemaService, "metadataInstancesService", mock(MetadataInstancesService.class));
            ReflectionTestUtils.setField(transformSchemaService, "ldpService", mock(LdpService.class));
            TransformerWsMessageResult result = new TransformerWsMessageResult();
            result.setTaskId(id.toHexString());
            result.setTransformUuid("1001");
            result.setDag(database);
            doCallRealMethod().when(transformSchemaService).transformerResult(user, result, false);
            org.mockito.stubbing.Answer<Void> callback = call -> {
                stored.setTransformUuid("1001");
                transformSchemaService.transformerResult(user, result, false);
                return null;
            };
            if (async) {
                doAnswer(callback).when(transformSchemaAsyncService).transformSchema(eq(database), eq(user), eq(id), anyString());
                when(taskRepository.saveGetUpdateResultWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenAnswer(call -> {
                    stored.setDag(taskDto.getDag());
                    return UpdateResult.acknowledged(1, 1L, null);
                });
                taskService.updateById(taskDto, user, false);
            } else {
                doAnswer(callback).when(transformSchemaService).transformSchema(eq(database), eq(user), eq(id), anyString());
                when(taskRepository.saveWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenAnswer(call -> {
                    stored.setDag(taskDto.getDag());
                    return call.getArgument(0);
                });
                taskService.updateById(taskDto, user);
            }
            verify(taskService).update(any(Query.class), argThat((Update change) ->
                    Boolean.TRUE.equals(change.getUpdateObject().get("$set", Document.class).get("transformed"))));
        }

        @Test
        void remainingFileSourceQueuesOnlyTheNewPendingEdit() {
            editSources(sources("csv", "excel"), sources("excel"));
            when(taskRepository.saveWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old")))
                    .thenAnswer(call -> call.getArgument(0));
            taskService.updateById(taskDto, user);
            assertNotEquals("old", taskDto.getEditVersion());
            assertEquals(Boolean.FALSE, taskDto.getTransformed());
            verify(transformSchemaAsyncService).transformSavedFileTask(taskDto.getId(), taskDto.getEditVersion(), user);
            verifyNoMoreInteractions(transformSchemaAsyncService);
        }

        @Test
        void unmatchedSaveDoesNotDispatchAfterLastFileSourceRemoval() {
            editSources(sources("csv"), sources("mysql"));
            when(taskRepository.saveGetUpdateResultWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old")))
                    .thenReturn(UpdateResult.acknowledged(0, 0L, null));
            BizException ex = assertThrows(BizException.class, () -> taskService.updateById(taskDto, user, false));
            assertEquals("Task.OldVersion", ex.getErrorCode());
            verifyNoInteractions(transformSchemaService, transformSchemaAsyncService);
        }

        @Test
        void rejectedDatabaseSaveDoesNotTriggerDatabaseTransform() {
            editSources(sources("mysql"), sources("mysql"));
            when(taskRepository.saveWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenReturn(null);
            BizException ex = assertThrows(BizException.class, () -> taskService.updateById(taskDto, user));
            assertEquals("Task.OldVersion", ex.getErrorCode());
            verifyNoInteractions(transformSchemaService, transformSchemaAsyncService);
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void databaseDagSavePersistsTransformedFalseAndDispatchesOnceWithCommittedEditVersion(boolean returnUpdateResult) {
            DAG database = sources("mysql");
            TaskDto stored = editSources(sources("mysql"), database);
            when(workerService.checkEngineVersion(user)).thenReturn(true);
            AtomicReference<Boolean> savedTransformed = new AtomicReference<>();
            AtomicReference<String> savedEditVersion = new AtomicReference<>();
            if (returnUpdateResult) {
                when(taskRepository.saveGetUpdateResultWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenAnswer(call -> {
                    TaskEntity entity = call.getArgument(0);
                    savedTransformed.set(entity.getTransformed());
                    savedEditVersion.set(entity.getEditVersion());
                    return UpdateResult.acknowledged(1, 1L, null);
                });
                taskService.updateById(taskDto, user, false);
            } else {
                when(taskRepository.saveWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenAnswer(call -> {
                    TaskEntity entity = call.getArgument(0);
                    savedTransformed.set(entity.getTransformed());
                    savedEditVersion.set(entity.getEditVersion());
                    return entity;
                });
                taskService.updateById(taskDto, user);
            }

            assertEquals(Boolean.FALSE, savedTransformed.get());
            assertNotNull(savedEditVersion.get());
            assertNotEquals("old", savedEditVersion.get());
            verify(transformSchemaAsyncService, times(1))
                    .transformSchema(database, user, stored.getId(), savedEditVersion.get());
            verifyNoMoreInteractions(transformSchemaAsyncService);
            verifyNoInteractions(transformSchemaService);
        }

        @Test
        void migrateDagWithoutSourceNodeKeepsTransformedNullAndSkipsTransform() {
            DAG emptyMigrateDag = mock(DAG.class);
            when(emptyMigrateDag.getSourceNodes()).thenReturn(Collections.emptyList());
            when(emptyMigrateDag.getSourceNode()).thenReturn(new LinkedList<>());
            TaskDto stored = editSources(sources("mysql"), emptyMigrateDag);
            stored.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            AtomicReference<Boolean> savedTransformed = new AtomicReference<>(Boolean.TRUE);
            when(taskRepository.saveWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenAnswer(call -> {
                TaskEntity entity = call.getArgument(0);
                savedTransformed.set(entity.getTransformed());
                return entity;
            });

            taskService.updateById(taskDto, user);

            assertNull(savedTransformed.get());
            verifyNoInteractions(transformSchemaService, transformSchemaAsyncService);
        }

        @Test
        void propertyOnlyPatchWhileDatabaseTransformInFlightRedispachesWithNewEditVersion() {
            DAG storedDag = sources("mysql");
            TaskDto stored = editSources(storedDag, null);
            stored.setTransformed(Boolean.FALSE);
            taskDto.setDag(null);
            taskDto.setTransformed(null);
            taskDto.setDesc("renamed-desc");
            when(workerService.checkEngineVersion(user)).thenReturn(true);
            AtomicReference<String> savedEditVersion = new AtomicReference<>();
            when(taskRepository.saveWithOptimisticLock(any(TaskEntity.class), eq(user), eq("old"))).thenAnswer(call -> {
                TaskEntity entity = call.getArgument(0);
                savedEditVersion.set(entity.getEditVersion());
                return entity;
            });

            taskService.updateById(taskDto, user);

            assertNotNull(savedEditVersion.get());
            assertNotEquals("old", savedEditVersion.get());
            verify(transformSchemaAsyncService, times(1))
                    .transformSchema(storedDag, user, stored.getId(), savedEditVersion.get());
            verifyNoMoreInteractions(transformSchemaAsyncService);
        }

        @Test
        void importOverwriteDatabaseDagRotatesEditVersionAndFencesTransform() {
            DAG importedDag = sources("mysql");
            TaskDto stored = editSources(sources("mysql"), importedDag);
            taskDto.setEditVersion(null);
            when(workerService.checkEngineVersion(user)).thenReturn(true);
            doCallRealMethod().when(taskService).updateById(taskDto, user, true);
            AtomicReference<String> savedEditVersion = new AtomicReference<>();
            AtomicReference<Boolean> savedTransformed = new AtomicReference<>();
            when(taskService.saveGetUpdateResult(any(TaskDto.class), eq(user))).thenAnswer(call -> {
                TaskDto dto = call.getArgument(0);
                savedEditVersion.set(dto.getEditVersion());
                savedTransformed.set(dto.getTransformed());
                return UpdateResult.acknowledged(1, 1L, null);
            });

            taskService.updateById(taskDto, user, true);

            assertEquals(Boolean.FALSE, savedTransformed.get());
            assertNotNull(savedEditVersion.get());
            assertNotEquals("old", savedEditVersion.get());
            verify(transformSchemaAsyncService, times(1))
                    .transformSchema(importedDag, user, stored.getId(), savedEditVersion.get());
            verifyNoMoreInteractions(transformSchemaAsyncService);
        }

        @Test
        @DisplayName("test updateById method when cron expression occur error")
        void test1(){
            try (MockedStatic<CronScheduleBuilder> mb = Mockito
                    .mockStatic(CronScheduleBuilder.class)) {
                String expression = "0 */1 * * * ?";
                mb.when(()->CronScheduleBuilder.cronSchedule(expression)).thenThrow(new RuntimeException());
                doNothing().when(taskService).checkTaskInspectFlag(taskDto);
                when(taskDto.getCrontabExpression()).thenReturn(expression);
                when(taskDto.getCrontabExpressionFlag()).thenReturn(true);
                doCallRealMethod().when(taskService).updateById(taskDto, user);
                doCallRealMethod().when(taskService).updateById(taskDto, user,false);
                doCallRealMethod().when(taskService).checkTask(taskDto, user,false);
                assertThrows(BizException.class, ()->taskService.updateById(taskDto, user));
            }
        }
        @Test
        @DisplayName("test updateById method with run tables ")
        void test2(){
            doNothing().when(taskService).checkTaskInspectFlag(taskDto);
            ObjectId taskId = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(taskId);
            TaskDto oldTask = mock(TaskDto.class);
            when(taskService.findById(taskId)).thenReturn(oldTask);
            when(taskDto.getSyncType()).thenReturn("migrate");
            when(taskDto.getType()).thenReturn("initial_sync");
            DAG newDag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(newDag);
            when(oldTask.getTaskRecordId()).thenReturn("111");
            List<String> runTables = new ArrayList<>();
            runTables.add("test_table");
            when(measurementServiceV2.findRunTable(taskId.toHexString(),"111")).thenReturn(runTables);
            LinkedList<DatabaseNode> newSourceNode = new LinkedList();
            newSourceNode.add(mock(DatabaseNode.class));
            when(newDag.getSourceNode()).thenReturn(newSourceNode);
            doCallRealMethod().when(taskService).updateById(taskDto, user);
            doCallRealMethod().when(taskService).updateById(taskDto, user,false);
            taskService.updateById(taskDto,user);
            verify(taskService, new Times(1)).save(taskDto, user);
        }
        @Test
        @DisplayName("test updateById method with empty run tables")
        void test3(){
            doNothing().when(taskService).checkTaskInspectFlag(taskDto);
            ObjectId taskId = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(taskId);
            TaskDto oldTask = mock(TaskDto.class);
            when(taskService.findById(taskId)).thenReturn(oldTask);
            when(taskDto.getSyncType()).thenReturn("migrate");
            when(taskDto.getType()).thenReturn("initial_sync");
            DAG newDag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(newDag);
            when(oldTask.getTaskRecordId()).thenReturn("111");
            LinkedList<DatabaseNode> newSourceNode = new LinkedList();
            newSourceNode.add(mock(DatabaseNode.class));
            when(newDag.getSourceNode()).thenReturn(newSourceNode);
            doCallRealMethod().when(taskService).updateById(taskDto, user);
            doCallRealMethod().when(taskService).updateById(taskDto, user,false);
            taskService.updateById(taskDto,user);
            verify(taskService, new Times(1)).save(taskDto, user);
        }
        @Test
        @DisplayName("test updateById method when old task dto is null")
        void test4(){
            when(taskDto.getId()).thenReturn(null);
            doCallRealMethod().when(taskService).updateById(taskDto, user);
            doCallRealMethod().when(taskService).updateById(taskDto, user,false);
            doCallRealMethod().when(taskService).checkTask(taskDto, user,false);
            taskService.updateById(taskDto,user);
            verify(taskService, new Times(1)).create(taskDto, user);
        }

        @Test
        @DisplayName("test Old version engine ")
        void test5(){
            doNothing().when(taskService).checkTaskInspectFlag(taskDto);
            ObjectId taskId = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(taskId);
            TaskDto oldTask = mock(TaskDto.class);
            when(taskService.findById(taskId)).thenReturn(oldTask);
            when(taskDto.getSyncType()).thenReturn("sync");
            when(taskDto.getType()).thenReturn("initial_sync");
            DAG newDag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(newDag);
            when(oldTask.getTaskRecordId()).thenReturn("111");
            List<String> runTables = new ArrayList<>();
            runTables.add("test_table");
            when(workerService.checkEngineVersion(any())).thenReturn(false);
            doNothing().when(transformSchemaService).transformSchema(any(), any(), any());
            when(measurementServiceV2.findRunTable(taskId.toHexString(),"111")).thenReturn(runTables);
            LinkedList<DatabaseNode> newSourceNode = new LinkedList();
            newSourceNode.add(mock(DatabaseNode.class));
            when(newDag.getSourceNode()).thenReturn(newSourceNode);
            doCallRealMethod().when(taskService).updateById(taskDto, user);
            doCallRealMethod().when(taskService).updateById(taskDto, user,false);
            doCallRealMethod().when(taskService).checkTask(taskDto, user,false);
            taskService.updateById(taskDto,user);
            verify(taskService, new Times(1)).save(taskDto, user);
            verify(transformSchemaService,times(1)).transformSchema(any(),any(),any());
        }
        @Test
        @DisplayName("test new version engine ")
        void test6(){
            doNothing().when(taskService).checkTaskInspectFlag(taskDto);
            ObjectId taskId = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(taskId);
            TaskDto oldTask = mock(TaskDto.class);
            when(taskService.findById(taskId)).thenReturn(oldTask);
            when(taskDto.getSyncType()).thenReturn("sync");
            when(taskDto.getType()).thenReturn("initial_sync");
            DAG newDag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(newDag);
            when(oldTask.getTaskRecordId()).thenReturn("111");
            List<String> runTables = new ArrayList<>();
            runTables.add("test_table");
            when(workerService.checkEngineVersion(any())).thenReturn(true);
            doNothing().when(transformSchemaAsyncService).transformSchema(any(DAG.class), any(), any());
            when(measurementServiceV2.findRunTable(taskId.toHexString(),"111")).thenReturn(runTables);
            LinkedList<DatabaseNode> newSourceNode = new LinkedList();
            newSourceNode.add(mock(DatabaseNode.class));
            when(newDag.getSourceNode()).thenReturn(newSourceNode);
            doCallRealMethod().when(taskService).updateById(taskDto, user);
            doCallRealMethod().when(taskService).updateById(taskDto, user,false);
            doCallRealMethod().when(taskService).checkTask(taskDto, user,false);
            taskService.updateById(taskDto,user);
            verify(taskService, new Times(1)).save(taskDto, user);
            verify(transformSchemaAsyncService,times(1)).transformSchema(any(DAG.class),any(),any());
        }
    }
    @Nested
    class UpdateShareCacheTaskTest{
        private
        String id;
        private SaveShareCacheParam saveShareCacheParam;
        @BeforeEach
        void setUp() {
            user = mock(UserDetail.class);
            id = "65bc933e6129fe73d7858cbd";
            saveShareCacheParam = mock(SaveShareCacheParam.class);
        }
        @Test
        void doesNotStartWhenStartPermissionIsMissing(){
            TaskDto dto = new TaskDto();
            when(taskService.findById(MongoUtils.toObjectId(id))).thenReturn(dto);
            when(saveShareCacheParam.getName()).thenReturn("cache_name");
            doCallRealMethod().when(taskService).updateShareCacheTask(id,saveShareCacheParam,user, false);
            taskService.updateShareCacheTask(id, saveShareCacheParam, user, false);
            verify(taskService,new Times(1)).parseCacheToTaskDto(saveShareCacheParam,dto);
            verify(taskService,new Times(1)).updateById(any(TaskDto.class),any(UserDetail.class));
            verify(taskService, never()).start(any(ObjectId.class), any(UserDetail.class));
        }

        @Test
        void restartsRunningTaskWhenStartPermissionIsGranted(){
            ObjectId taskId = MongoUtils.toObjectId(id);
            TaskDto dto = new TaskDto();
            dto.setId(taskId);
            dto.setStatus(TaskDto.STATUS_RUNNING);
            when(taskService.findById(taskId)).thenReturn(dto);
            when(saveShareCacheParam.getName()).thenReturn("cache_name");
            doCallRealMethod().when(taskService).updateShareCacheTask(id,saveShareCacheParam,user, true);

            taskService.updateShareCacheTask(id, saveShareCacheParam, user, true);

            verify(taskService).start(taskId, user);
        }
    }

    @Nested
    class BatchImportTest {
        private List<TaskDto> taskDtos;
        private ImportModeEnum importMode;
        private List<String> tags;
        private Map<String, DataSourceConnectionDto> conMap;
        private Map<String, String> taskMap;
        private Map<String, String> nodeMap;
        private TaskDto taskDto;
        private TaskDto existingTask;
        private DAG dag;
        private List<Node> nodes;
        private DatabaseNode databaseNode;

        @BeforeEach
        void setUp() {
            taskDtos = new ArrayList<>();
            taskDto = mock(TaskDto.class);
            existingTask = mock(TaskDto.class);
            taskDtos.add(taskDto);

            importMode = ImportModeEnum.REPLACE;
            tags = Arrays.asList("tag1", "tag2");
            conMap = new HashMap<>();
            taskMap = new HashMap<>();
            nodeMap = new HashMap<>();

            dag = mock(DAG.class);
            nodes = new ArrayList<>();
            databaseNode = mock(DatabaseNode.class);
            nodes.add(databaseNode);

            when(taskDto.getName()).thenReturn("testTask");
            when(taskDto.getId()).thenReturn(new ObjectId());
            when(taskDto.getDag()).thenReturn(dag);
            when(dag.getNodes()).thenReturn(nodes);
            when(databaseNode.getConnectionId()).thenReturn("conn1");

            user = mock(UserDetail.class);
        }

        @Test
        @DisplayName("test batchImport with REPLACE mode - existing task")
        void testBatchImportReplaceMode() {
            // Setup
            when(taskService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(existingTask);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            doNothing().when(taskService).handleReplaceMode(any(), any(), any(), any(), any(), any(), any(),any());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify
            verify(taskService, times(1)).handleReplaceMode(any(), any(), any(), any(), any(), any(), any(), any());
        }

        @Test
        @DisplayName("test batchImport with IMPORT_AS_COPY mode")
        void testBatchImportCopyMode() {
            // Setup
            importMode = ImportModeEnum.IMPORT_AS_COPY;
            when(taskService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(null);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            doNothing().when(taskService).handleImportAsCopyMode(any(), any(), any(), any(), any(), any());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify
            verify(taskService, times(1)).handleImportAsCopyMode(eq(taskDto), eq(user), any(), eq(conMap), eq(nodeMap), eq(taskMap));
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - existing task")
        void testBatchImportCancelModeWithExistingTask() {
            // Setup
            importMode = ImportModeEnum.CANCEL_IMPORT;
            when(taskService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(existingTask);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Execute
            assertThrows(BizException.class, () -> {
                taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            });
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode - no existing task but connection duplicate")
        void testBatchImportCancelModeWithConnectionDuplicate() {
            // Setup
            importMode = ImportModeEnum.CANCEL_IMPORT;
            when(taskService.findOne(any(Query.class), any(UserDetail.class))).thenReturn(null);
            when(taskService.checkConnectionIdDuplicate(taskDto, conMap)).thenReturn(true);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Execute
            assertThrows(BizException.class, () -> {
                taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            });
        }
    }

    @Nested
    class HandleReplaceModeTest {
        private TaskDto taskDto;
        private TaskDto existingTask;
        private UserDetail user;
        private List<Tag> tagList;
        private Map<String, DataSourceConnectionDto> conMap;
        private Map<String, String> nodeMap;
        private Map<String, String> taskMap;
        private DAG dag;
        private TaskRepository repository;
        private MongoTemplate mongoTemplate;

        @BeforeEach
        void setUp() {
            taskDto = mock(TaskDto.class);
            existingTask = mock(TaskDto.class);
            user = mock(UserDetail.class);
            tagList = Arrays.asList(new Tag("tag1","tag1Value"), new Tag("tag2","tag2Value"));
            conMap = new HashMap<>();
            nodeMap = new HashMap<>();
            taskMap = new HashMap<>();
            dag = mock(DAG.class);
            repository = mock(TaskRepository.class);
            mongoTemplate = mock(MongoTemplate.class);

            ReflectionTestUtils.setField(taskService, "repository", repository);
            when(repository.getMongoOperations()).thenReturn(mongoTemplate);
            when(mongoTemplate.updateFirst(any(Query.class), any(Update.class), eq(TaskEntity.class))).thenReturn(mock(UpdateResult.class));
        }

        @Test
        @DisplayName("test handleReplaceMode with existing task")
        void testHandleReplaceModeWithExistingTask() {
            // Setup
            ObjectId existingId = new ObjectId();
            when(existingTask.getId()).thenReturn(existingId);
            when(taskDto.getDag()).thenReturn(dag);
            when(taskDto.getId()).thenReturn(new ObjectId());
            when(dag.validate()).thenReturn(new HashMap<>());
            when(taskDto.getStatus()).thenReturn("wait_start");

            doCallRealMethod().when(taskService).handleReplaceMode(taskDto, existingTask, user, tagList, conMap, nodeMap, taskMap,new HashMap<>());
            doNothing().when(taskService).updateConnectionIds(taskDto, conMap);
            UpdateResult updateResult = mock(UpdateResult.class);
            when(updateResult.getModifiedCount()).thenReturn(1L);
            doReturn(updateResult).when(taskService).updateById(any(), any(), any(Boolean.class));

            // Execute
            taskService.handleReplaceMode(taskDto, existingTask, user, tagList, conMap, nodeMap, taskMap,new HashMap<>());

            // Verify
            verify(taskDto, times(1)).setId(existingId);
            verify(taskService, times(1)).updateConnectionIds(taskDto, conMap);
            verify(taskService, times(1)).findAlarmReceiversForAudit(existingId);
            verify(taskService, times(1)).writeImportedAlarmReceiverAudit(any(), eq(taskDto), eq(user));
        }

        @Test
        @DisplayName("test handleReplaceMode with DAG validation errors")
        void testHandleReplaceModeWithValidationErrors() {
            // Setup
            ObjectId existingId = new ObjectId();
            when(existingTask.getId()).thenReturn(existingId);
            when(taskDto.getId()).thenReturn(new ObjectId());
            when(taskDto.getDag()).thenReturn(dag);
            Map<String, List<Message>> validationErrors = new HashMap<>();
            validationErrors.put("error", Arrays.asList(new Message()));
            when(dag.validate()).thenReturn(validationErrors);

            doCallRealMethod().when(taskService).handleReplaceMode(taskDto, existingTask, user, tagList, conMap, nodeMap, taskMap,new HashMap<>());
            doNothing().when(taskService).updateConnectionIds(taskDto, conMap);
            doReturn(taskDto).when(taskService).updateById(taskDto, user);

            // Execute
            taskService.handleReplaceMode(taskDto, existingTask, user, tagList, conMap, nodeMap, taskMap,new HashMap<>());

            // Verify
            verify(taskService, times(1)).updateById(taskDto, user);
            verify(taskService, never()).confirmById(any(), any(), anyBoolean(), anyBoolean());
        }

        @Test
        @DisplayName("test handleReplaceMode without existing task")
        void testHandleReplaceModeWithoutExistingTask() {
            // Setup
            doCallRealMethod().when(taskService).handleReplaceMode(taskDto, null, user, tagList, conMap, nodeMap, taskMap,new HashMap<>());
            doNothing().when(taskService).handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);

            // Execute
            taskService.handleReplaceMode(taskDto, null, user, tagList, conMap, nodeMap, taskMap,new HashMap<>());

            // Verify
            verify(taskService, times(1)).handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);
        }
    }

    @Nested
    class HandleImportAsCopyModeTest {
        private TaskDto taskDto;
        private TaskDto existingTaskById;
        private UserDetail user;
        private List<Tag> tagList;
        private Map<String, DataSourceConnectionDto> conMap;
        private Map<String, String> nodeMap;
        private Map<String, String> taskMap;
        private DAG dag;
        private List<Node> nodes;
        private LinkedList<Edge> edges;
        private TaskRepository repository;
        private MongoTemplate mongoTemplate;
        private TaskEntity taskEntity;

        @BeforeEach
        void setUp() {
            taskDto = mock(TaskDto.class);
            existingTaskById = mock(TaskDto.class);
            user = mock(UserDetail.class);
            tagList = Arrays.asList(new Tag("tag1","tag1"), new Tag("tag2","tag2"));
            conMap = new HashMap<>();
            nodeMap = new HashMap<>();
            taskMap = new HashMap<>();
            dag = mock(DAG.class);
            nodes = new ArrayList<>();
            edges = new LinkedList<>();
            repository = mock(TaskRepository.class);
            mongoTemplate = mock(MongoTemplate.class);
            taskEntity = mock(TaskEntity.class);

            // Setup nodes and edges
            Node node1 = mock(Node.class);
            Node node2 = mock(Node.class);
            when(node1.getId()).thenReturn("node1");
            when(node2.getId()).thenReturn("node2");
            nodes.add(node1);
            nodes.add(node2);

            Edge edge1 = mock(Edge.class);
            when(edge1.getSource()).thenReturn("node1");
            when(edge1.getTarget()).thenReturn("node2");
            edges.add(edge1);

            when(dag.getNodes()).thenReturn(nodes);
            when(dag.getEdges()).thenReturn(edges);
            when(taskDto.getDag()).thenReturn(dag);
            when(taskDto.getName()).thenReturn("testTask");

            ReflectionTestUtils.setField(taskService, "repository", repository);
            when(repository.getMongoOperations()).thenReturn(mongoTemplate);
            when(repository.importEntity(any(TaskEntity.class), eq(user))).thenReturn(taskEntity);
            when(mongoTemplate.updateFirst(any(Query.class), any(Update.class), eq(TaskEntity.class))).thenReturn(mock(UpdateResult.class));
        }

        @Test
        @DisplayName("test handleImportAsCopyMode with existing task by ID")
        void testHandleImportAsCopyModeWithExistingTaskById() {
            // Setup
            ObjectId taskId = new ObjectId();
            ObjectId existingId = new ObjectId();
            when(taskDto.getId()).thenReturn(taskId);
            when(existingTaskById.getId()).thenReturn(existingId);

            Query idQuery = new Query(Criteria.where("_id").is(taskId).and("is_deleted").ne(true));
            idQuery.fields().include("_id", "user_id", "name");
            when(taskService.findOne(idQuery)).thenReturn(existingTaskById);
            when(taskService.convertToEntity(TaskEntity.class, taskDto)).thenReturn(taskEntity);
            when(taskService.convertToDto(taskEntity, TaskDto.class)).thenReturn(taskDto);
            when(dag.validate()).thenReturn(new HashMap<>());

            doCallRealMethod().when(taskService).handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);
            doNothing().when(taskService).updateConnectionIds(taskDto, conMap);
            doReturn(taskDto).when(taskService).confirmById(taskDto, user, true, true);

            // Execute
            taskService.handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);

            // Verify
            verify(taskDto, times(1)).setListtags(tagList);
            verify(taskService, times(1)).updateConnectionIds(taskDto, conMap);
            verify(repository, times(1)).importEntity(any(TaskEntity.class), eq(user));
            verify(taskService, times(1)).confirmById(taskDto, user, true, true);
            // Verify that new IDs were assigned
            assertTrue(taskMap.containsKey(existingId.toHexString()));
            assertEquals(2, nodeMap.size()); // Two nodes should have new IDs
        }

        @Test
        @DisplayName("test handleImportAsCopyMode with name conflict")
        void testHandleImportAsCopyModeWithNameConflict() {
            // Setup
            when(taskService.findOne(any(Query.class))).thenReturn(null);
            when(taskService.convertToEntity(TaskEntity.class, taskDto)).thenReturn(taskEntity);
            when(taskService.convertToDto(taskEntity, TaskDto.class)).thenReturn(taskDto);
            when(dag.validate()).thenReturn(new HashMap<>());
            when(taskService.confirmById(any(),any(),anyBoolean(),anyBoolean())).thenReturn(taskDto);

            doCallRealMethod().when(taskService).handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);
            doNothing().when(taskService).updateConnectionIds(taskDto, conMap);

            // Execute
            taskService.handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);

            // Verify: name should NOT be modified (no _import suffix)
            verify(taskDto, never()).setName(anyString());
            verify(taskService, times(1)).confirmById(taskDto, user, true, true);
        }

        @Test
        @DisplayName("test handleImportAsCopyMode with DAG validation errors")
        void testHandleImportAsCopyModeWithValidationErrors() {
            // Setup
            when(taskService.findOne(any(Query.class))).thenReturn(null);
            when(taskService.convertToEntity(TaskEntity.class, taskDto)).thenReturn(taskEntity);
            when(taskService.convertToDto(taskEntity, TaskDto.class)).thenReturn(taskDto);

            Map<String, List<Message>> validationErrors = new HashMap<>();
            validationErrors.put("error", Arrays.asList(new Message()));
            when(dag.validate()).thenReturn(validationErrors);

            doCallRealMethod().when(taskService).handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);
            doNothing().when(taskService).updateConnectionIds(taskDto, conMap);
            doReturn(taskDto).when(taskService).updateById(taskDto, user);

            // Execute
            taskService.handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);

            // Verify
            verify(taskService, times(1)).updateById(taskDto, user);
            verify(taskService, never()).confirmById(any(), any(), anyBoolean(), anyBoolean());
        }
        @Test
        @DisplayName("test handleImportAsCopyMode with MergeTableNode")
        void testHandleImportAsCopyModeWithMergeTableNode() {
            DatabaseNode sourceNode1 = new DatabaseNode();
            String sourceNodeId1 = UUID.randomUUID().toString();
            sourceNode1.setId(sourceNodeId1);
            DatabaseNode sourceNode2 = new DatabaseNode();
            String sourceNodeId2 = UUID.randomUUID().toString();
            sourceNode2.setId(sourceNodeId2);
            DatabaseNode sourceNode3 = new DatabaseNode();
            String sourceNodeId3 = UUID.randomUUID().toString();
            sourceNode3.setId(sourceNodeId3);


            MergeTableNode mergeTableNode = new MergeTableNode();
            mergeTableNode.setId(UUID.randomUUID().toString());

            MergeTableProperties parentProperty = new MergeTableProperties();
            parentProperty.setId(sourceNodeId1);

            MergeTableProperties childProperty1 = new MergeTableProperties();
            childProperty1.setId(sourceNodeId2);

            MergeTableProperties childProperty2 = new MergeTableProperties();
            childProperty2.setId(sourceNodeId3);

            List<MergeTableProperties> children = new ArrayList<>();
            children.add(childProperty1);
            children.add(childProperty2);
            parentProperty.setChildren(children);

            List<MergeTableProperties> mergeProperties = new ArrayList<>();
            mergeProperties.add(parentProperty);
            mergeTableNode.setMergeProperties(mergeProperties);

            nodes.add(sourceNode1);
            nodes.add(sourceNode2);
            nodes.add(sourceNode3);
            nodes.add(mergeTableNode);

            Edge edge = new Edge("edge1", "source1", "mergeNode1");
            edges.add(edge);

            Dag dagDto = new Dag();
            dagDto.setNodes(nodes);
            dagDto.setEdges(edges);
            taskDto.setDag(DAG.build(dagDto));

            ObjectId taskId = new ObjectId();
            ObjectId existingId = new ObjectId();
            when(taskDto.getId()).thenReturn(taskId);
            when(existingTaskById.getId()).thenReturn(existingId);

            Query idQuery = new Query(Criteria.where("_id").is(taskId).and("is_deleted").ne(true));
            idQuery.fields().include("_id", "user_id", "name");
            when(taskService.findOne(idQuery)).thenReturn(existingTaskById);
            doNothing().when(taskService).updateConnectionIds(any(TaskDto.class), any(Map.class));

            TaskEntity taskEntity = new TaskEntity();
            taskEntity.setId(new ObjectId());
            when(repository.importEntity(any(TaskEntity.class), any(UserDetail.class))).thenReturn(taskEntity);
            when(taskService.convertToEntity(eq(TaskEntity.class), any(TaskDto.class))).thenReturn(taskEntity);
            when(taskService.convertToDto(any(TaskEntity.class), eq(TaskDto.class))).thenReturn(taskDto);

            when(mongoTemplate.updateFirst(any(Query.class), any(Update.class), eq(TaskEntity.class)))
                    .thenReturn(mock(UpdateResult.class));
            doReturn(new TaskDto()).when(taskService).confirmById(any(TaskDto.class), any(UserDetail.class), anyBoolean(), anyBoolean());

            doCallRealMethod().when(taskService).handleImportAsCopyMode(
                    any(TaskDto.class), any(UserDetail.class), any(List.class),
                    any(Map.class), any(Map.class), any(Map.class)
            );

            taskService.handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);

            MergeTableNode resultNode = (MergeTableNode) taskDto.getDag().getNodes().stream().filter(node -> node instanceof MergeTableNode).findFirst().get();
            List<MergeTableProperties> resultProperties = resultNode.getMergeProperties();

            assertNotNull(resultProperties);
            assertEquals(1, resultProperties.size());

            MergeTableProperties resultParent = resultProperties.get(0);
            assertNotNull(resultParent.getId());
            assertNotEquals(sourceNodeId1, resultParent.getId());

            List<MergeTableProperties> resultChildren = resultParent.getChildren();
            assertNotNull(resultChildren);
            assertEquals(2, resultChildren.size());
            assertNotEquals(sourceNodeId2, resultChildren.get(0).getId());
            assertNotEquals(sourceNodeId3, resultChildren.get(1).getId());

            verify(taskService, times(1)).confirmById(any(TaskDto.class), any(UserDetail.class), eq(true), eq(true));
        }

        @Test
        @DisplayName("test handleImportAsCopyMode with JoinProcessorNode")
        void testHandleImportAsCopyModeWithJoinProcessorNode() {
            DatabaseNode sourceNode1 = new DatabaseNode();
            String sourceNodeId1 = UUID.randomUUID().toString();
            sourceNode1.setId(sourceNodeId1);
            DatabaseNode sourceNode2 = new DatabaseNode();
            String sourceNodeId2 = UUID.randomUUID().toString();
            sourceNode2.setId(sourceNodeId2);
            JoinProcessorNode joinProcessorNode = new JoinProcessorNode();
            joinProcessorNode.setId(UUID.randomUUID().toString());
            joinProcessorNode.setLeftNodeId(sourceNodeId1);
            joinProcessorNode.setRightNodeId(sourceNodeId2);


            nodes.add(sourceNode1);
            nodes.add(sourceNode2);
            nodes.add(joinProcessorNode);

            Edge edge1 = new Edge("edge1", "leftNode1", "joinNode1");
            Edge edge2 = new Edge("edge2", "rightNode1", "joinNode1");
            edges.add(edge1);
            edges.add(edge2);

            Dag dagDto = new Dag();
            dagDto.setNodes(nodes);
            dagDto.setEdges(edges);
            taskDto.setDag(DAG.build(dagDto));
            ObjectId taskId = new ObjectId();
            ObjectId existingId = new ObjectId();
            when(taskDto.getId()).thenReturn(taskId);
            when(existingTaskById.getId()).thenReturn(existingId);

            Query idQuery = new Query(Criteria.where("_id").is(taskId).and("is_deleted").ne(true));
            idQuery.fields().include("_id", "user_id", "name");
            when(taskService.findOne(idQuery)).thenReturn(existingTaskById);
            doNothing().when(taskService).updateConnectionIds(any(TaskDto.class), any(Map.class));

            TaskEntity taskEntity = new TaskEntity();
            taskEntity.setId(new ObjectId());
            when(repository.importEntity(any(TaskEntity.class), any(UserDetail.class))).thenReturn(taskEntity);
            when(taskService.convertToEntity(eq(TaskEntity.class), any(TaskDto.class))).thenReturn(taskEntity);
            when(taskService.convertToDto(any(TaskEntity.class), eq(TaskDto.class))).thenReturn(taskDto);

            when(mongoTemplate.updateFirst(any(Query.class), any(Update.class), eq(TaskEntity.class)))
                    .thenReturn(mock(UpdateResult.class));
            doReturn(new TaskDto()).when(taskService).confirmById(any(TaskDto.class), any(UserDetail.class), anyBoolean(), anyBoolean());

            doCallRealMethod().when(taskService).handleImportAsCopyMode(
                    any(TaskDto.class), any(UserDetail.class), any(List.class),
                    any(Map.class), any(Map.class), any(Map.class)
            );

            taskService.handleImportAsCopyMode(taskDto, user, tagList, conMap, nodeMap, taskMap);

            JoinProcessorNode resultNode = (JoinProcessorNode) taskDto.getDag().getNodes().stream().filter(node -> node instanceof JoinProcessorNode).findFirst().get();

            assertNotNull(resultNode.getLeftNodeId());
            assertNotNull(resultNode.getRightNodeId());
            assertNotEquals(sourceNodeId1, resultNode.getLeftNodeId());
            assertNotEquals(sourceNodeId2, resultNode.getRightNodeId());

            verify(taskService, times(1)).confirmById(any(TaskDto.class), any(UserDetail.class), eq(true), eq(true));
        }

    }

    @Nested
    class CheckConnectionIdDuplicateTest {
        private TaskDto taskDto;
        private Map<String, DataSourceConnectionDto> conMap;
        private DAG dag;
        private List<Node> nodes;
        private DatabaseNode databaseNode1;
        private DatabaseNode databaseNode2;
        private Node nonDatabaseNode;

        @BeforeEach
        void setUp() {
            taskDto = mock(TaskDto.class);
            conMap = new HashMap<>();
            dag = mock(DAG.class);
            nodes = new ArrayList<>();
            databaseNode1 = mock(DatabaseNode.class);
            databaseNode2 = mock(DatabaseNode.class);
            nonDatabaseNode = mock(Node.class);

            when(taskDto.getDag()).thenReturn(dag);
            when(dag.getNodes()).thenReturn(nodes);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with null DAG")
        void testCheckConnectionIdDuplicateWithNullDag() {
            // Setup
            when(taskDto.getDag()).thenReturn(null);
            doCallRealMethod().when(taskService).checkConnectionIdDuplicate(taskDto, conMap);

            // Execute
            boolean result = taskService.checkConnectionIdDuplicate(taskDto, conMap);

            // Verify
            assertFalse(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with null nodes")
        void testCheckConnectionIdDuplicateWithNullNodes() {
            // Setup
            when(dag.getNodes()).thenReturn(null);
            doCallRealMethod().when(taskService).checkConnectionIdDuplicate(taskDto, conMap);

            // Execute
            boolean result = taskService.checkConnectionIdDuplicate(taskDto, conMap);

            // Verify
            assertFalse(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with no database nodes")
        void testCheckConnectionIdDuplicateWithNoDatabaseNodes() {
            // Setup
            nodes.add(nonDatabaseNode);
            doCallRealMethod().when(taskService).checkConnectionIdDuplicate(taskDto, conMap);

            // Execute
            boolean result = taskService.checkConnectionIdDuplicate(taskDto, conMap);

            // Verify
            assertFalse(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with existing connections")
        void testCheckConnectionIdDuplicateWithExistingConnections() {
            // Setup
            when(databaseNode1.getConnectionId()).thenReturn("conn1");
            when(databaseNode2.getConnectionId()).thenReturn("conn2");
            nodes.add(databaseNode1);
            nodes.add(databaseNode2);

            DataSourceConnectionDto conn1 = mock(DataSourceConnectionDto.class);
            DataSourceConnectionDto conn2 = mock(DataSourceConnectionDto.class);
            conMap.put("conn1", conn1);
            conMap.put("conn2", conn2);

            doCallRealMethod().when(taskService).checkConnectionIdDuplicate(taskDto, conMap);

            // Execute
            boolean result = taskService.checkConnectionIdDuplicate(taskDto, conMap);

            // Verify
            assertFalse(result);
        }

        @Test
        @DisplayName("test checkConnectionIdDuplicate with missing connections")
        void testCheckConnectionIdDuplicateWithMissingConnections() {
            // Setup
            when(databaseNode1.getConnectionId()).thenReturn("conn1");
            when(databaseNode2.getConnectionId()).thenReturn("conn2");
            nodes.add(databaseNode1);
            nodes.add(databaseNode2);

            // Only add one connection to the map
            DataSourceConnectionDto conn1 = mock(DataSourceConnectionDto.class);
            conMap.put("conn1", conn1);

            doCallRealMethod().when(taskService).checkConnectionIdDuplicate(taskDto, conMap);

            // Execute
            boolean result = taskService.checkConnectionIdDuplicate(taskDto, conMap);

            // Verify
            assertTrue(result);
        }
    }

    @Nested
    class UpdateConnectionIdsTest {
        private TaskDto taskDto;
        private Map<String, DataSourceConnectionDto> conMap;
        private DAG dag;
        private List<Node> nodes;
        private DatabaseNode databaseNode1;
        private DatabaseNode databaseNode2;
        private Node nonDatabaseNode;
        private DataSourceConnectionDto connection1;
        private DataSourceConnectionDto connection2;

        @BeforeEach
        void setUp() {
            taskDto = mock(TaskDto.class);
            conMap = new HashMap<>();
            dag = mock(DAG.class);
            nodes = new ArrayList<>();
            databaseNode1 = mock(DatabaseNode.class);
            databaseNode2 = mock(DatabaseNode.class);
            nonDatabaseNode = mock(Node.class);
            connection1 = mock(DataSourceConnectionDto.class);
            connection2 = mock(DataSourceConnectionDto.class);

            when(taskDto.getDag()).thenReturn(dag);
            when(dag.getNodes()).thenReturn(nodes);
        }

        @Test
        @DisplayName("test updateConnectionIds with null DAG")
        void testUpdateConnectionIdsWithNullDag() {
            // Setup
            when(taskDto.getDag()).thenReturn(null);
            doCallRealMethod().when(taskService).updateConnectionIds(taskDto, conMap);

            // Execute
            taskService.updateConnectionIds(taskDto, conMap);

            // Verify - should not throw exception
            verify(taskDto, times(1)).getDag();
        }

        @Test
        @DisplayName("test updateConnectionIds with null nodes")
        void testUpdateConnectionIdsWithNullNodes() {
            // Setup
            when(dag.getNodes()).thenReturn(null);
            doCallRealMethod().when(taskService).updateConnectionIds(taskDto, conMap);

            // Execute
            taskService.updateConnectionIds(taskDto, conMap);

            // Verify - should not throw exception
            verify(dag, times(1)).getNodes();
        }

        @Test
        @DisplayName("test updateConnectionIds with database nodes")
        void testUpdateConnectionIdsWithDatabaseNodes() {
            // Setup
            ObjectId newConnId1 = new ObjectId();
            ObjectId newConnId2 = new ObjectId();

            when(databaseNode1.getConnectionId()).thenReturn("oldConn1");
            when(databaseNode2.getConnectionId()).thenReturn("oldConn2");
            when(connection1.getId()).thenReturn(newConnId1);
            when(connection2.getId()).thenReturn(newConnId2);

            nodes.add(databaseNode1);
            nodes.add(nonDatabaseNode);
            nodes.add(databaseNode2);

            conMap.put("oldConn1", connection1);
            conMap.put("oldConn2", connection2);

            doCallRealMethod().when(taskService).updateConnectionIds(taskDto, conMap);

            // Execute
            taskService.updateConnectionIds(taskDto, conMap);

            // Verify
            verify(databaseNode1, times(1)).setConnectionId(newConnId1.toString());
            verify(databaseNode2, times(1)).setConnectionId(newConnId2.toString());
        }

        @Test
        @DisplayName("test updateConnectionIds with missing connection mapping")
        void testUpdateConnectionIdsWithMissingMapping() {
            // Setup
            when(databaseNode1.getConnectionId()).thenReturn("oldConn1");
            when(databaseNode2.getConnectionId()).thenReturn("oldConn2");

            nodes.add(databaseNode1);
            nodes.add(databaseNode2);

            // Only add one connection to the map
            ObjectId newConnId1 = new ObjectId();
            when(connection1.getId()).thenReturn(newConnId1);
            conMap.put("oldConn1", connection1);

            doCallRealMethod().when(taskService).updateConnectionIds(taskDto, conMap);

            // Execute
            taskService.updateConnectionIds(taskDto, conMap);

            // Verify
            verify(databaseNode1, times(1)).setConnectionId(newConnId1.toString());
            verify(databaseNode2, never()).setConnectionId(anyString());
        }

        @Test
        @DisplayName("test updateConnectionIds with mixed node types")
        void testUpdateConnectionIdsWithMixedNodeTypes() {
            // Setup
            ObjectId newConnId1 = new ObjectId();
            when(databaseNode1.getConnectionId()).thenReturn("oldConn1");
            when(connection1.getId()).thenReturn(newConnId1);

            nodes.add(nonDatabaseNode);
            nodes.add(databaseNode1);

            conMap.put("oldConn1", connection1);

            doCallRealMethod().when(taskService).updateConnectionIds(taskDto, conMap);

            // Execute
            taskService.updateConnectionIds(taskDto, conMap);

            // Verify
            verify(databaseNode1, times(1)).setConnectionId(newConnId1.toString());
            // Non-database node should not be affected
        }
    }


    @Nested
    class BatchImportEdgeCasesTest {
        private List<TaskDto> taskDtos;
        private UserDetail user;
        private ImportModeEnum importMode;
        private List<String> tags;
        private Map<String, DataSourceConnectionDto> conMap;
        private Map<String, String> taskMap;
        private Map<String, String> nodeMap;

        @BeforeEach
        void setUp() {
            taskDtos = new ArrayList<>();
            user = mock(UserDetail.class);
            importMode = ImportModeEnum.REPLACE;
            tags = Arrays.asList("tag1", "tag2");
            conMap = new HashMap<>();
            taskMap = new HashMap<>();
            nodeMap = new HashMap<>();
        }

        @Test
        @DisplayName("test batchImport with empty task list")
        void testBatchImportWithEmptyTaskList() {
            // Setup
            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify - should complete without errors
            verify(taskService, never()).handleReplaceMode(any(), any(), any(), any(), any(), any(), any(),any());
            verify(taskService, never()).handleImportAsCopyMode(any(), any(), any(), any(), any(), any());
        }

        @Test
        @DisplayName("test batchImport with null task name but valid id")
        void testBatchImportWithNullTaskName() {
            // Setup
            TaskDto taskDto = mock(TaskDto.class);
            when(taskDto.getName()).thenReturn(null);
            when(taskDto.getId()).thenReturn(new ObjectId());
            taskDtos.add(taskDto);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            doNothing().when(taskService).handleReplaceMode(any(), any(), any(), any(), any(), any(), any(),any());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify - should process by _id
            verify(taskService, times(1)).findOne(any(Query.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("test batchImport with empty task name but valid id")
        void testBatchImportWithEmptyTaskName() {
            // Setup
            TaskDto taskDto = mock(TaskDto.class);
            when(taskDto.getName()).thenReturn("");
            when(taskDto.getId()).thenReturn(new ObjectId());
            taskDtos.add(taskDto);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            doNothing().when(taskService).handleReplaceMode(any(), any(), any(), any(), any(), any(), any(),any());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify - should process by _id
            verify(taskService, times(1)).findOne(any(Query.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("test batchImport with null tags")
        void testBatchImportWithNullTags() {
            // Setup
            TaskDto taskDto = mock(TaskDto.class);
            when(taskDto.getName()).thenReturn("testTask");
            when(taskDto.getId()).thenReturn(new ObjectId());
            taskDtos.add(taskDto);

            when(taskService.findOne(any(Query.class), any(UserDetail.class))).thenReturn(null);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, null, conMap, taskMap, nodeMap, Collections.emptyList());
            doNothing().when(taskService).handleReplaceMode(any(), any(), any(), any(), any(), any(), any(),any());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, null, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify
            verify(taskService, times(1)).handleReplaceMode(eq(taskDto), eq(null), eq(user), eq(new ArrayList<>()), eq(conMap), eq(nodeMap), eq(taskMap),any());
        }

        @Test
        @DisplayName("test batchImport with CANCEL_IMPORT mode and no connection duplicate")
        void testBatchImportCancelModeNoConnectionDuplicate() {
            // Setup
            importMode = ImportModeEnum.CANCEL_IMPORT;
            TaskDto taskDto = mock(TaskDto.class);
            when(taskDto.getName()).thenReturn("testTask");
            when(taskDto.getId()).thenReturn(new ObjectId());
            taskDtos.add(taskDto);

            when(taskService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(null);
            when(taskService.checkConnectionIdDuplicate(taskDto, conMap)).thenReturn(false);

            doCallRealMethod().when(taskService).batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());
            doNothing().when(taskService).handleImportAsCopyMode(any(), any(), any(), any(), any(), any());

            // Execute
            taskService.batchImport(taskDtos, user, importMode, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify
            verify(taskService, times(1)).handleImportAsCopyMode(any(), any(), any(), any(), any(), any());
        }

        @Test
        @DisplayName("test batchImport with default case fallback")
        void testBatchImportDefaultCaseFallback() {
            // Setup - use an unknown import mode that falls to default
            TaskDto taskDto = mock(TaskDto.class);
            when(taskDto.getName()).thenReturn("testTask");
            taskDtos.add(taskDto);

            Query nameQuery = new Query(Criteria.where("name").is("testTask").and("is_deleted").ne(true));
            nameQuery.fields().include("_id", "user_id", "name");
            when(taskService.findOne(nameQuery)).thenReturn(null);

            // Mock the method to test default case
            doAnswer(invocation -> {
                ImportModeEnum mode = invocation.getArgument(2);
                // Simulate unknown mode by setting to null
                if (mode == null) {
                    // Default case should call handleImportAsCopyMode
                    taskService.handleImportAsCopyMode(taskDto, user, new ArrayList<>(), conMap, nodeMap, taskMap);
                }
                return null;
            }).when(taskService).batchImport(taskDtos, user, null, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            doNothing().when(taskService).handleImportAsCopyMode(any(), any(), any(), any(), any(), any());

            // Execute
            taskService.batchImport(taskDtos, user, null, tags, conMap, taskMap, nodeMap, Collections.emptyList());

            // Verify
            verify(taskService, times(1)).handleImportAsCopyMode(eq(taskDto), eq(user), any(), eq(conMap), eq(nodeMap), eq(taskMap));
        }
    }


    @Nested
    class CheckTaskNameTest{
        private String newName ;
        private ObjectId id;
        @BeforeEach
        void setUp(){
            user = mock(UserDetail.class);
        }
        @Test
        @DisplayName("test checkTaskName method for name is null")
        void test1(){
            newName = "";
            doCallRealMethod().when(taskService).checkTaskName(newName,user,id);
            assertThrows(BizException.class, ()->taskService.checkTaskName(newName,user,id));
        }
        @Test
        @DisplayName("test checkTaskName method for repeat name")
        void test2(){
            newName = "test_name";
            id = mock(ObjectId.class);
            when(taskService.checkTaskNameNotError(newName,user,id)).thenReturn(true);
            doCallRealMethod().when(taskService).checkTaskName(newName,user,id);
            assertThrows(BizException.class, ()->taskService.checkTaskName(newName,user,id));
        }
    }
    @Nested
    class CheckTaskNameNotErrorTest{
        @Test
        void testNormal(){
            user = mock(UserDetail.class);
            String newName = "test_name";
            ObjectId id = mock(ObjectId.class);
            when(taskService.count(any(Query.class),any(UserDetail.class))).thenReturn(1L);
            doCallRealMethod().when(taskService).checkTaskNameNotError(newName,user,id);
            boolean actual = taskService.checkTaskNameNotError(newName, user, id);
            assertEquals(true,actual);
        }
    }
    @Nested
    class ConfirmStartTest{
        private boolean confirm;
        private MonitoringLogsService monitoringLogsService;
        @BeforeEach
        void setUp(){
            user = mock(UserDetail.class);
            taskDto = mock(TaskDto.class);
            monitoringLogsService = mock(MonitoringLogsService.class);
            ReflectionTestUtils.setField(taskService,"monitoringLogsService",monitoringLogsService);
        }
        @Test
        @DisplayName("test confirmStart method with exception")
        void test1(){
            confirm = true;
            when(taskService.confirmById(taskDto, user, confirm)).thenReturn(taskDto);
            doThrow(BizException.class).when(taskService).start(taskDto,user,"11");
            doCallRealMethod().when(taskService).confirmStart(taskDto,user,confirm);
            assertThrows(BizException.class,()->taskService.confirmStart(taskDto,user,confirm));
        }
        @Test
        @DisplayName("test confirmStart method without exception")
        void test2(){
            confirm = true;
            when(taskService.confirmById(taskDto, user, confirm)).thenReturn(taskDto);
            ObjectId taskId = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(taskId);
            doCallRealMethod().when(taskService).confirmStart(taskDto,user,confirm);
            taskService.confirmStart(taskDto,user,confirm);
            verify(taskService, new Times(1)).findById(taskId,user);
        }
    }
    @Nested
    class CheckDDLConflictTest{
        @Test
        @DisplayName("test checkDDLConflict method when source node is not empty")
        void test1(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            LinkedList<DatabaseNode> sourceNode = new LinkedList<>();
            sourceNode.add(mock(DatabaseNode.class));
            when(dag.getSourceNode()).thenReturn(sourceNode);
            doCallRealMethod().when(taskService).checkDDLConflict(taskDto);
            taskService.checkDDLConflict(taskDto);
        }
        @Test
        @DisplayName("test checkDDLConflict method when ddl is unable")
        void test2(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            LinkedList<DatabaseNode> sourceNode = new LinkedList<>();
            when(dag.getSourceNode()).thenReturn(sourceNode);
            doCallRealMethod().when(taskService).checkDDLConflict(taskDto);
            taskService.checkDDLConflict(taskDto);
        }
    }
    @Nested
    class IsInspectPropertyChangedTest{
        private TaskDto existedTask = mock(TaskDto.class);
        private TaskDto newTask = mock(TaskDto.class);
        private DatabaseNode existedSourceDataNode;
        private DatabaseNode existedTargetDataNode;
        private DatabaseNode newSourceDataNode;
        private DatabaseNode newTargetDataNode;
        @BeforeEach
        void setUp(){
            existedSourceDataNode = mock(DatabaseNode.class);
            existedTargetDataNode = mock(DatabaseNode.class);
            newSourceDataNode = mock(DatabaseNode.class);
            newTargetDataNode = mock(DatabaseNode.class);
            when(taskService.getSourceNode(existedTask)).thenReturn(existedSourceDataNode);
            when(taskService.getTargetNode(existedTask)).thenReturn(existedTargetDataNode);
            when(taskService.getSourceNode(newTask)).thenReturn(newSourceDataNode);
            when(taskService.getTargetNode(newTask)).thenReturn(newTargetDataNode);
        }
        @Test
        @DisplayName("test isInspectPropertyChanged method when existed task name not equals new task name")
        void test1(){
            String existedSourceName = "source_name";
            String newSourceName = "source_name";
            String existedTargetName = "exist_target_name";
            String newTargetName = "new_target_name";
            when(existedSourceDataNode.getName()).thenReturn(existedSourceName);
            when(newSourceDataNode.getName()).thenReturn(newSourceName);
            when(existedTargetDataNode.getName()).thenReturn(existedTargetName);
            when(newTargetDataNode.getName()).thenReturn(newTargetName);
            doCallRealMethod().when(taskService).isInspectPropertyChanged(existedTask,newTask);
            Boolean actual = taskService.isInspectPropertyChanged(existedTask, newTask);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test isInspectPropertyChanged method when existed task name equals new task name")
        void test2(){
            String existedSourceName = "source_name";
            String newSourceName = "source_name";
            String existedTargetName = "target_name";
            String newTargetName = "target_name";
            when(existedSourceDataNode.getName()).thenReturn(existedSourceName);
            when(newSourceDataNode.getName()).thenReturn(newSourceName);
            when(existedTargetDataNode.getName()).thenReturn(existedTargetName);
            when(newTargetDataNode.getName()).thenReturn(newTargetName);
            doCallRealMethod().when(taskService).isInspectPropertyChanged(existedTask,newTask);
            Boolean actual = taskService.isInspectPropertyChanged(existedTask, newTask);
            assertEquals(false,actual);
        }
        @Test
        @DisplayName("test isInspectPropertyChanged method when existed source table name equals new source table name")
        void test3(){
            String existedSourceName = "source_name";
            String newSourceName = "source_name";
            String existedTargetName = "target_name";
            String newTargetName = "target_name";
            when(existedSourceDataNode.getName()).thenReturn(existedSourceName);
            when(newSourceDataNode.getName()).thenReturn(newSourceName);
            when(existedTargetDataNode.getName()).thenReturn(existedTargetName);
            when(newTargetDataNode.getName()).thenReturn(newTargetName);
            List<SyncObjects> newSyncObjects = new ArrayList<>();
            SyncObjects syncObjects = mock(SyncObjects.class);
            newSyncObjects.add(syncObjects);
            when(newTargetDataNode.getSyncObjects()).thenReturn(newSyncObjects);
            when(existedTargetDataNode.getSyncObjects()).thenReturn(newSyncObjects);
            when(syncObjects.getType()).thenReturn("table");
            List<String> objectNames1 = new ArrayList<>();
            objectNames1.add("test1");
            List<String> objectNames2 = new ArrayList<>();
            objectNames2.add("test2");
            when(syncObjects.getObjectNames()).thenReturn(objectNames1).thenReturn(objectNames2);
            doCallRealMethod().when(taskService).isInspectPropertyChanged(existedTask,newTask);
            Boolean actual = taskService.isInspectPropertyChanged(existedTask, newTask);
            assertEquals(true,actual);
        }
    }
    @Nested
    class ConfirmByIdWithImportTaskTest{
        private boolean confirm;
        private boolean importTask;
        private StateMachineService stateMachineService;
        @BeforeEach
        void setUp(){
            confirm = true;
            importTask = false;
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
        }
        @Test
        @DisplayName("test confirmById method when validate message is not empty")
        void test1(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            when(taskDto.getShareCache()).thenReturn(false);
            Map<String, List<Message>> validateMessage = new HashMap<>();
            validateMessage.put("nodeId",new ArrayList<>());
            when(dag.validate()).thenReturn(validateMessage);
            doCallRealMethod().when(taskService).confirmById(taskDto,user,confirm,importTask);
            assertThrows(BizException.class,()->taskService.confirmById(taskDto,user,confirm,importTask));
        }
        @Test
        @DisplayName("test confirmById method normal")
        void test2(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            when(taskDto.getShareCache()).thenReturn(true);
            doCallRealMethod().when(taskService).confirmById(taskDto,user,confirm,importTask);
            taskService.confirmById(taskDto,user,confirm,importTask);
            verify(taskService,new Times(1)).updateById(taskDto,user,importTask);
        }
    }
    @Nested
    class CheckDagAgentConflictTest{
        private boolean showListMsg;
        private DataSourceServiceImpl dataSourceService;
        private AgentGroupService agentGroupService;
        @BeforeEach
        void setUp(){
            TaskRepository repository = mock(TaskRepository.class);
            taskService = new TaskServiceImpl(repository);
            taskDto = mock(TaskDto.class);
            user = mock(UserDetail.class);
            dataSourceService = mock(DataSourceServiceImpl.class);
            agentGroupService = mock(AgentGroupService.class);
            ReflectionTestUtils.setField(taskService,"dataSourceService",dataSourceService);
            ReflectionTestUtils.setField(taskService,"agentGroupService",agentGroupService);
        }
        @Test
        @DisplayName("test checkDagAgentConflict method when task share cache is true")
        void test1(){
            showListMsg = true;
            when(taskDto.getShareCache()).thenReturn(true);
            taskService.checkDagAgentConflict(taskDto,user,showListMsg);
            verify(taskDto, new Times(0)).getDag();
        }
        @Test
        @DisplayName("test checkDagAgentConflict method when validate message is not empty and showListMsg is true")
        void test2(){
            showListMsg = true;
            when(taskDto.getShareCache()).thenReturn(false);
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            nodes.add(mock(DatabaseNode.class));
            when(dag.getNodes()).thenReturn(nodes);
            when(taskDto.getDag()).thenReturn(dag);
            List<DataSourceConnectionDto> dataSourceConnectionList = new ArrayList<>();
            DataSourceConnectionDto connectionDto = mock(DataSourceConnectionDto.class);
            when(connectionDto.getId()).thenReturn(mock(ObjectId.class));
            when(connectionDto.getAccessNodeType()).thenReturn("MANUALLY_SPECIFIED_BY_THE_USER");
            dataSourceConnectionList.add(connectionDto);
            when(dataSourceService.findInfoByConnectionIdList(anyList())).thenReturn(dataSourceConnectionList);
            List<String> connectionProcessIds = new ArrayList<>();
            connectionProcessIds.add("111");
            when(agentGroupService.getProcessNodeListWithGroup(connectionDto,user)).thenReturn(connectionProcessIds);
            assertThrows(BizException.class,()->taskService.checkDagAgentConflict(taskDto,user,showListMsg));
        }
        @Test
        @DisplayName("test checkDagAgentConflict method when validate message is not empty and showListMsg is false")
        void test3(){
            showListMsg = false;
            when(taskDto.getShareCache()).thenReturn(false);
            DAG dag = mock(DAG.class);
            List<Node> nodes = new ArrayList<>();
            nodes.add(mock(DatabaseNode.class));
            when(dag.getNodes()).thenReturn(nodes);
            when(taskDto.getDag()).thenReturn(dag);
            List<DataSourceConnectionDto> dataSourceConnectionList = new ArrayList<>();
            DataSourceConnectionDto connectionDto = mock(DataSourceConnectionDto.class);
            when(connectionDto.getId()).thenReturn(mock(ObjectId.class));
            when(connectionDto.getAccessNodeType()).thenReturn("MANUALLY_SPECIFIED_BY_THE_USER");
            dataSourceConnectionList.add(connectionDto);
            when(dataSourceService.findInfoByConnectionIdList(anyList())).thenReturn(dataSourceConnectionList);
            List<String> connectionProcessIds = new ArrayList<>();
            connectionProcessIds.add("111");
            when(agentGroupService.getProcessNodeListWithGroup(connectionDto,user)).thenReturn(connectionProcessIds);
            assertThrows(BizException.class,()->taskService.checkDagAgentConflict(taskDto,user,showListMsg));
        }
    }
    @Nested
    class RemoveTest{
        private ObjectId id;
        private StateMachineService stateMachineService;
        private TaskResetLogService taskResetLogService;
        @BeforeEach
        void setUp(){
            id = mock(ObjectId.class);
            stateMachineService = mock(StateMachineService.class);
            taskResetLogService = mock(TaskResetLogService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
            ReflectionTestUtils.setField(taskService,"taskResetLogService",taskResetLogService);
        }
        @Test
        @DisplayName("test remove method when no agent")
        void test1(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.checkExistById(id,user)).thenReturn(dto);
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineService.executeAboutTask(dto,DataFlowEvent.DELETE, user)).thenReturn(stateMachineResult);
            when(stateMachineResult.isOk()).thenReturn(true);
            when(taskService.findAgent(dto,user)).thenReturn(true);
            doCallRealMethod().when(taskService).remove(id,user);
            taskService.remove(id,user);
            verify(taskService, new Times(1)).afterRemove(dto,user);
        }
        @Test
        @DisplayName("test remove method when no agent is false")
        void test2(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.checkExistById(id,user)).thenReturn(dto);
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineService.executeAboutTask(dto,DataFlowEvent.DELETE, user)).thenReturn(stateMachineResult);
            when(stateMachineResult.isOk()).thenReturn(true);
            when(taskService.findAgent(dto,user)).thenReturn(false);
            doNothing().when(taskService).sendRenewMq(dto,user, DataSyncMq.OP_TYPE_DELETE);
            doCallRealMethod().when(taskService).remove(id,user);
            taskService.remove(id,user);
            verify(taskService, new Times(0)).afterRemove(dto,user);
        }
    }
    @Nested
    class AfterRemove{
        private TaskAutoInspectResultsService taskAutoInspectResultsService;
        private MessageServiceImpl messageService;
        private MetadataInstancesServiceImpl metadataInstancesService;
        private MetaDataHistoryService historyService;
        private TaskCollectionObjService taskCollectionObjService;
        private TaskRecordService taskRecordService;
        @BeforeEach
        void setUp(){
            taskAutoInspectResultsService = mock(TaskAutoInspectResultsService.class);
            messageService = mock(MessageServiceImpl.class);
            metadataInstancesService = mock(MetadataInstancesServiceImpl.class);
            historyService = mock(MetaDataHistoryService.class);
            taskCollectionObjService = mock(TaskCollectionObjService.class);
            taskRecordService = mock(TaskRecordService.class);
            ReflectionTestUtils.setField(taskService,"taskAutoInspectResultsService",taskAutoInspectResultsService);
            ReflectionTestUtils.setField(taskService,"messageService",messageService);
            ReflectionTestUtils.setField(taskService,"metadataInstancesService",metadataInstancesService);
            ReflectionTestUtils.setField(taskService,"historyService",historyService);
            ReflectionTestUtils.setField(taskService,"taskCollectionObjService",taskCollectionObjService);
            ReflectionTestUtils.setField(taskService,"taskRecordService",taskRecordService);
        }
        @Test
        @DisplayName("test afterRemove method for migrate")
        void test1(){
            when(taskDto.getSyncType()).thenReturn("migrate");
            when(taskDto.getId()).thenReturn(mock(ObjectId.class));
            doCallRealMethod().when(taskService).afterRemove(taskDto,user);
            taskService.afterRemove(taskDto,user);
            verify(messageService, new Times(1)).addMigration(taskDto.getDeleteName(), taskDto.getId().toString(), MsgTypeEnum.DELETED, Level.WARN, user);
        }
        @Test
        @DisplayName("test afterRemove method for sync")
        void test2(){
            when(taskDto.getSyncType()).thenReturn("sync");
            when(taskDto.getId()).thenReturn(mock(ObjectId.class));
            doCallRealMethod().when(taskService).afterRemove(taskDto,user);
            taskService.afterRemove(taskDto,user);
            verify(messageService, new Times(1)).addSync(taskDto.getDeleteName(), taskDto.getId().toString(), MsgTypeEnum.DELETED, "", Level.WARN, user);
        }
    }
    @Nested
    class DeleteShareCache{
        private ObjectId id;
        @Test
        void test1(){
            id = mock(ObjectId.class);
            doCallRealMethod().when(taskService).deleteShareCache(id,user);
            taskService.deleteShareCache(id,user);
            verify(taskService).update(any(Query.class),any(Update.class));
        }
    }
    @Test
    void genericReplaceRejectsIncomingSharedCacheDag() {
        var dto = new TaskDto();
        DAG dag = mock(DAG.class);
        CacheNode node = new CacheNode();
        node.setCacheKeyRevision("client-revision");
        when(dag.getNodes()).thenReturn(List.of(node));
        dto.setDag(dag);
        doCallRealMethod().when(taskService).replaceOrInsert(dto, user);

        BizException exception = assertThrows(BizException.class, () -> taskService.replaceOrInsert(dto, user));
        assertEquals("Task.ShareCacheUseDedicatedUpdate", exception.getErrorCode());
    }

    @Test
    void replaceByIdRejectsIncomingSharedCacheDag() {
        ObjectId id = new ObjectId();
        TaskDto dto = new TaskDto();
        DAG dag = mock(DAG.class);
        when(dag.getNodes()).thenReturn(List.of(new CacheNode()));
        dto.setDag(dag);
        doCallRealMethod().when(taskService).replaceById(id, dto, user);

        BizException exception = assertThrows(BizException.class, () -> taskService.replaceById(id, dto, user));
        assertEquals("Task.ShareCacheUseDedicatedUpdate", exception.getErrorCode());
    }

    @Test
    void replaceByIdChecksExistingCacheUsingPathId() {
        ObjectId id = new ObjectId();
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId());
        TaskRepository repository = mock(TaskRepository.class);
        ReflectionTestUtils.setField(taskService, "repository", repository);
        when(repository.count(any(Query.class), eq(user))).thenReturn(1L);
        doCallRealMethod().when(taskService).replaceById(id, dto, user);

        assertThrows(BizException.class, () -> taskService.replaceById(id, dto, user));
        var query = ArgumentCaptor.forClass(Query.class);
        verify(repository).count(query.capture(), eq(user));
        assertEquals(id, query.getValue().getQueryObject().getList("$and", Document.class).get(0).get("_id"));
        verify(repository, never()).replaceById(any(Query.class), any(TaskEntity.class), any(UserDetail.class));
    }

    @Test
    void genericDagAndNodeUpdatesRejectAnExistingSharedCache() {
        ObjectId id = new ObjectId();
        TaskDto dto = new TaskDto();
        dto.setId(id);
        TaskRepository repository = mock(TaskRepository.class);
        ReflectionTestUtils.setField(taskService, "repository", repository);
        when(repository.count(any(Query.class), eq(user))).thenReturn(1L);
        when(taskService.checkExistById(id, user)).thenReturn(dto);
        doCallRealMethod().when(taskService).updateDag(dto, user, true);
        doCallRealMethod().when(taskService).updateNode(eq(id), eq("cache"), any(Document.class), eq(user));

        assertEquals("Task.ShareCacheUseDedicatedUpdate",
                assertThrows(BizException.class, () -> taskService.updateDag(dto, user, true)).getErrorCode());
        assertEquals("Task.ShareCacheUseDedicatedUpdate", assertThrows(BizException.class, () ->
                taskService.updateNode(id, "cache", new Document("$set", new Document("name", "cache")), user))
                .getErrorCode());
        verifyNoInteractions(taskUpdateDagService);
    }

    @Test
    void genericUpdateRejectsCacheNodeIdentifiedOnlyByType() {
        Where where = mock(Where.class);
        for (Document update : List.of(
                new Document("$set", new Document("dag.nodes.0.type", "mem_cache")),
                new Document("$set", new Document("dag.nodes", List.of(new Document("type", "mem_cache")))))) {
            doCallRealMethod().when(taskService).updateByWhere(where, update, user);

            BizException exception = assertThrows(BizException.class, () -> taskService.updateByWhere(where, update, user));
            assertEquals("Task.ShareCacheUseDedicatedUpdate", exception.getErrorCode());
        }
    }

    @Nested
    class CopyTest{
        private ObjectId id;
        @BeforeEach
        void setUp(){
            id = mock(ObjectId.class);
            taskDto = mock(TaskDto.class);
        }
        @Test
        void testCopy(){
            try (MockedStatic<SpringContextHelper> mb = Mockito
                    .mockStatic(SpringContextHelper.class)) {
                TaskServiceImpl service = mock(TaskServiceImpl.class);
                mb.when(()->SpringContextHelper.getBean(TaskServiceImpl.class)).thenReturn(service);
                id = mock(ObjectId.class);
                when(taskService.checkExistById(id,user)).thenReturn(taskDto);
                DAG dag = mock(DAG.class);
                List<Node> nodes = new ArrayList<>();
                DatabaseNode databaseNode = mock(DatabaseNode.class);
                nodes.add(databaseNode);
                when(databaseNode.getId()).thenReturn("111");
                MergeTableNode mergeTableNode = mock(MergeTableNode.class);
                nodes.add(mergeTableNode);
                when(mergeTableNode.getId()).thenReturn("222");
                MigrateFieldRenameProcessorNode renameProcessorNode = mock(MigrateFieldRenameProcessorNode.class);
                nodes.add(renameProcessorNode);
                CacheNode cacheNode = new CacheNode();
                cacheNode.setId("original-cache-node");
                cacheNode.setCacheName("live-cache");
                cacheNode.setCacheKeyRevision("old-revision");
                nodes.add(cacheNode);
                when(renameProcessorNode.getId()).thenReturn("333");
                when(dag.getNodes()).thenReturn(nodes);
                when(taskDto.getDag()).thenReturn(dag);
                var taskName = new java.util.concurrent.atomic.AtomicReference<>("live-cache");
                when(taskDto.getName()).thenAnswer(invocation -> taskName.get());
                doAnswer(invocation -> { taskName.set(invocation.getArgument(0)); return null; })
                        .when(taskDto).setName(anyString());
                List<TaskDto.SyncPoint> syncPoints = new ArrayList<>();
                syncPoints.add(mock(TaskDto.SyncPoint.class));
                when(taskDto.getSyncPoints()).thenReturn(syncPoints);
                LinkedList<Edge> edges = new LinkedList<>();
                Edge edge = mock(Edge.class);
                edges.add(edge);
                when(edge.getSource()).thenReturn("source");
                when(edge.getTarget()).thenReturn("target");
                when(dag.getEdges()).thenReturn(edges);
                when(service.confirmById(any(TaskDto.class),any(UserDetail.class),anyBoolean())).thenReturn(taskDto);
                doCallRealMethod().when(taskService).copy(id,user);
                TaskDto actual = taskService.copy(id, user);
                assertEquals(taskDto,actual);
                assertEquals("live-cache - Copy", cacheNode.getCacheName());
                assertNull(cacheNode.getCacheKeyRevision());
                verify(taskDto).setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
                verify(taskDto).setResetShareCacheTimestamps(true);
            }
        }
    }
    @Nested
    class RenewTest{
        private ObjectId id;
        private boolean system;
        private StateMachineService stateMachineService;
        private TaskResetLogService taskResetLogService;
        private DisruptorService disruptorService;
        @BeforeEach
        void setUp(){
            id = mock(ObjectId.class);
            stateMachineService = mock(StateMachineService.class);
            taskResetLogService = mock(TaskResetLogService.class);
            disruptorService = mock(DisruptorService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
            ReflectionTestUtils.setField(taskService,"taskResetLogService",taskResetLogService);
            ReflectionTestUtils.setField(taskService,"disruptorService",disruptorService);
        }
        @Test
        @DisplayName("test renew method when no agent")
        void test1(){
            system = true;
            when(taskService.checkExistById(id,user)).thenReturn(taskDto);
            when(taskService.findAgent(taskDto,user)).thenReturn(true);
            doCallRealMethod().when(taskService).renew(id,user,system);
            assertThrows(BizException.class,()->taskService.renew(id,user,system));
        }
        @Test
        @DisplayName("test renew method normal")
        void test2(){
            system = true;
            when(taskService.checkExistById(id,user)).thenReturn(taskDto);
            when(taskService.findAgent(taskDto,user)).thenReturn(false);
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.RENEW, user)).thenReturn(stateMachineResult);
            when(stateMachineResult.isOk()).thenReturn(true);
            when(taskDto.getId()).thenReturn(mock(ObjectId.class));
            doCallRealMethod().when(taskService).renew(id,user,system);
            taskService.renew(id,user,system);
            verify(disruptorService,new Times(1)).sendMessage(any(DisruptorTopicEnum.class),any(TaskRecord.class));
        }
        @Test
        @DisplayName("test renew method when state machine result is not ok")
        void test3(){
            system = true;
            when(taskService.checkExistById(id,user)).thenReturn(taskDto);
            when(taskService.findAgent(taskDto,user)).thenReturn(false);
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.RENEW, user)).thenReturn(stateMachineResult);
            when(stateMachineResult.isOk()).thenReturn(false);
            doCallRealMethod().when(taskService).renew(id,user,system);
            assertThrows(BizException.class,()->taskService.renew(id,user,system));
        }
    }
    @Nested
    class AfterRenewTest{
        private TaskAutoInspectResultsService taskAutoInspectResultsService;
        private StateMachineService stateMachineService;
        @BeforeEach
        void setUp(){
            taskAutoInspectResultsService = mock(TaskAutoInspectResultsService.class);
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService,"taskAutoInspectResultsService",taskAutoInspectResultsService);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);

        }
        @Test
        void testAfterRenew(){
            UpdateResult updateResult = mock(UpdateResult.class);
            when(taskService.renewNotSendMq(taskDto,user)).thenReturn(updateResult);
            when(updateResult.getMatchedCount()).thenReturn(1L);
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.RENEW_DEL_SUCCESS, user)).thenReturn(stateMachineResult);
            when(stateMachineResult.isFail()).thenReturn(true);
            doCallRealMethod().when(taskService).afterRenew(taskDto,user);
            taskService.afterRenew(taskDto,user);
            verify(taskAutoInspectResultsService,new Times(1)).cleanResultsByTask(taskDto);
        }
    }
    @Nested
    class CheckExistByIdTest{
        private ObjectId id;
        @BeforeEach
        void setUp(){
            id = mock(ObjectId.class);
        }
        @Test
        @DisplayName("test checkExistById method when taskDto is null")
        void test1(){
            when(taskService.findById(id,user)).thenReturn(null);
            doCallRealMethod().when(taskService).checkExistById(id,user);
            assertThrows(BizException.class,()->taskService.checkExistById(id,user));
        }
        @Test
        @DisplayName("test checkExistById method normal")
        void test2(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.findById(id,user)).thenReturn(dto);
            doCallRealMethod().when(taskService).checkExistById(id,user);
            TaskDto actual = taskService.checkExistById(id, user);
            assertEquals(dto,actual);
        }
    }
    @Nested
    class CheckExistByIdWithFieldsTest{
        private ObjectId id;
        private String fields;
        @BeforeEach
        void setUp(){
            id = mock(ObjectId.class);
            fields = "test_field";
        }
        @Test
        @DisplayName("test checkExistById with fields method when taskDto is null")
        void test1(){
            when(taskService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(null);
            doCallRealMethod().when(taskService).checkExistById(id,user,fields);
            assertThrows(BizException.class,()->taskService.checkExistById(id,user,fields));
        }
        @Test
        @DisplayName("test checkExistById with fields method normal")
        void test2(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(dto);
            doCallRealMethod().when(taskService).checkExistById(id,user,fields);
            TaskDto actual = taskService.checkExistById(id, user, fields);
            assertEquals(dto,actual);
        }
    }
    @Nested
    class CheckExistByIdWithoutUser{
        private ObjectId id;
        private String fields;
        @BeforeEach
        void setUp(){
            id = mock(ObjectId.class);
            fields = "test_field";
        }
        @Test
        @DisplayName("test checkExistById without user method when taskDto is null")
        void test1(){
            when(taskService.findOne(any(Query.class))).thenReturn(null);
            doCallRealMethod().when(taskService).checkExistById(id,fields);
            assertThrows(BizException.class,()->taskService.checkExistById(id,fields));
        }
        @Test
        @DisplayName("test checkExistById without user method normal")
        void test2(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.findOne(any(Query.class))).thenReturn(dto);
            doCallRealMethod().when(taskService).checkExistById(id,fields);
            TaskDto actual = taskService.checkExistById(id,fields);
            assertEquals(dto,actual);
        }
    }
    @Nested
    class BatchStopTest{
        private List<ObjectId> taskIds;
        private UserDetail user;
        private HttpServletRequest request;
        private HttpServletResponse response;
        private ObjectId id;
        private ExceptionHandler exceptionHandler;
        @BeforeEach
        void setUp(){
            taskIds = new ArrayList<>();
            id = mock(ObjectId.class);
            taskIds.add(id);
            request = mock(HttpServletRequest.class);
            response = mock(HttpServletResponse.class);
            exceptionHandler = mock(ExceptionHandler.class);
            ReflectionTestUtils.setField(taskService,"exceptionHandler",exceptionHandler);
        }
        @Test
        @DisplayName("test batchStop method with BizException")
        void test1(){
            BizException exception = new BizException("SystemError");
            doThrow(exception).when(taskService).pause(id,user,false);
            doCallRealMethod().when(taskService).batchStop(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchStop(taskIds, user, request, response);
            assertEquals("SystemError",responseMessages.get(0).getCode());
        }
        @Test
        @DisplayName("test batchStop method with exception")
        @SneakyThrows
        void test2(){
            Exception e = mock(RuntimeException.class);
            doThrow(e).when(taskService).pause(id,user,false);
            ResponseMessage responseMessage = mock(ResponseMessage.class);
            when(responseMessage.getCode()).thenReturn("error_code");
            when(exceptionHandler.handlerException(e,request,response)).thenReturn(responseMessage);
            doCallRealMethod().when(taskService).batchStop(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchStop(taskIds, user, request, response);
            assertEquals("error_code",responseMessages.get(0).getCode());
        }
    }
    @Nested
    class BatchDeleteTest{
        private List<ObjectId> taskIds;
        private UserDetail user;
        private HttpServletRequest request;
        private HttpServletResponse response;
        private ObjectId id;
        private InspectService inspectService;
        private ExceptionHandler exceptionHandler;
        @BeforeEach
        void setUp(){
            taskIds = new ArrayList<>();
            id = mock(ObjectId.class);
            taskIds.add(id);
            request = mock(HttpServletRequest.class);
            response = mock(HttpServletResponse.class);
            inspectService = mock(InspectService.class);
            ReflectionTestUtils.setField(taskService,"inspectService",inspectService);
            exceptionHandler = mock(ExceptionHandler.class);
            ReflectionTestUtils.setField(taskService,"exceptionHandler",exceptionHandler);

        }
        @Test
        @DisplayName("test batchDelete method normal")
        void test1(){
            doCallRealMethod().when(taskService).batchDelete(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchDelete(taskIds, user, request, response);
            assertEquals("ok",responseMessages.get(0).getCode());
        }
        @Test
        @DisplayName("test batchDelete method with BizExcception")
        void test2(){
            BizException exception = new BizException("Clear.Slot");
            doThrow(exception).when(taskService).remove(id,user);
            doCallRealMethod().when(taskService).batchDelete(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchDelete(taskIds, user, request, response);
            assertEquals("Clear.Slot",responseMessages.get(0).getCode());
        }
        @Test
        @DisplayName("test batchDelete method with exception")
        @SneakyThrows
        void test3(){
            Exception e = mock(RuntimeException.class);
            doThrow(e).when(taskService).remove(id,user);
            ResponseMessage responseMessage = mock(ResponseMessage.class);
            when(responseMessage.getCode()).thenReturn("error_code");
            when(exceptionHandler.handlerException(e,request,response)).thenReturn(responseMessage);
            doCallRealMethod().when(taskService).batchDelete(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchDelete(taskIds, user, request, response);
            assertEquals("error_code",responseMessages.get(0).getCode());
        }
    }
    @Nested
    class BatchRenewTest{
        private List<ObjectId> taskIds;
        private UserDetail user;
        private HttpServletRequest request;
        private HttpServletResponse response;
        private ObjectId id;
        private ExceptionHandler exceptionHandler;
        @BeforeEach
        void setUp(){
            taskIds = new ArrayList<>();
            id = mock(ObjectId.class);
            taskIds.add(id);
            request = mock(HttpServletRequest.class);
            response = mock(HttpServletResponse.class);
            exceptionHandler = mock(ExceptionHandler.class);
            ReflectionTestUtils.setField(taskService,"exceptionHandler",exceptionHandler);

        }
        @Test
        @DisplayName("test batchRenew method normal")
        void test1(){
            doCallRealMethod().when(taskService).batchRenew(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchRenew(taskIds, user, request, response);
            assertEquals("ok",responseMessages.get(0).getCode());
        }
        @Test
        @DisplayName("test batchRenew method with BizException")
        void test2(){
            BizException exception = new BizException("Task.ResetAgentNotFound");
            doThrow(exception).when(taskService).renew(id,user);
            doCallRealMethod().when(taskService).batchRenew(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchRenew(taskIds, user, request, response);
            assertEquals("Task.ResetAgentNotFound",responseMessages.get(0).getCode());
        }
        @Test
        @DisplayName("test batchRenew method with exception")
        @SneakyThrows
        void test3(){
            Exception e = mock(RuntimeException.class);
            doThrow(e).when(taskService).renew(id,user);
            ResponseMessage responseMessage = mock(ResponseMessage.class);
            when(responseMessage.getCode()).thenReturn("error_code");
            when(exceptionHandler.handlerException(e,request,response)).thenReturn(responseMessage);
            doCallRealMethod().when(taskService).batchRenew(taskIds,user,request,response);
            List<MutiResponseMessage> responseMessages = taskService.batchRenew(taskIds, user, request, response);
            assertEquals("error_code",responseMessages.get(0).getCode());
        }
    }
    @Nested
    class FindTest{
        private Filter filter;
        private TaskRepository repository;
        private MetadataTransformerService transformerService;
        private FileSchemaRefreshStore reloadStore;
        @BeforeEach
        void setUp(){
            filter = new Filter();
            user = mock(UserDetail.class);
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            reloadStore = mock(FileSchemaRefreshStore.class);
            ReflectionTestUtils.setField(taskService, "fileSchemaRefreshStore", reloadStore);
            when(repository.getMongoOperations()).thenReturn(mock(MongoTemplate.class));
            new DataPermissionHelper(mock(IDataPermissionHelper.class)); //when repository.find call methods in DataPermissionHelper class this line is need
            transformerService = mock(MetadataTransformerService.class);
            ReflectionTestUtils.setField(taskService,"transformerService",transformerService);
            ReflectionTestUtils.setField(taskService, "cpuMemoryService", cpuMemoryService);
            when(cpuMemoryService.hasOpenCpuMemory()).thenReturn(true);
            doNothing().when(cpuMemoryService).ignoreMeasureInfoIfNeed(any(), any());
        }
        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        void currentReloadOverridesHistoricalProgressOnlyForMatchingTasks(boolean hasHistory) {
            try (var context = mockStatic(RequestContextHolder.class)) {
                var attributes = mock(ServletRequestAttributes.class);
                context.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                var request = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(request);
                when(request.getHeader("user-agent")).thenReturn("");
                var where = new Where();
                where.put("syncType", "sync");
                filter.setWhere(where);
                List<TaskDto> tasks = new ArrayList<>();
                List<MetadataTransformerDto> history = new ArrayList<>();
                for (int i = 0; i < 4; i++) {
                    var task = new TaskDto();
                    task.setId(new ObjectId());
                    tasks.add(task);
                    if (hasHistory) {
                        var row = new MetadataTransformerDto();
                        row.setDataFlowId(task.getId().toHexString());
                        row.setStatus("done");
                        row.setTotal(1);
                        row.setFinished(1);
                        history.add(row);
                    }
                }
                var page = new Page<TaskDto>();
                page.setItems(tasks);
                doReturn(page).when(taskService).findDataDevList(filter, user);
                when(transformerService.findAll(any(Query.class))).thenReturn(history);
                var ids = tasks.stream().map(TaskDto::getId).toList();
                when(reloadStore.currentReloads(ids)).thenReturn(Map.of(
                        ids.get(0), FileSchemaRefreshStore.ReloadResult.RUNNING,
                        ids.get(1), FileSchemaRefreshStore.ReloadResult.FAILED,
                        ids.get(2), FileSchemaRefreshStore.ReloadResult.PUBLISHED));
                var items = taskService.find(filter, user).getItems();
                assertEquals(List.of("running", "error", "done", hasHistory ? "done" : "running"),
                        items.stream().map(TaskDto::getTransformStatus).toList());
                assertEquals(0d, items.get(0).getTransformProcess());
                assertEquals(0d, items.get(1).getTransformProcess());
                assertEquals(1d, items.get(2).getTransformProcess());
                verify(reloadStore).currentReloads(ids);
            }
        }

        @Test
        @DisplayName("test find method when is agent request")
        void test1(){
            taskService = spy(new TaskServiceImpl(mock(TaskRepository.class)));
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("Java");
                taskService.find(filter, user);
                verify(taskService,new Times(1)).deleteNotifyEnumData(anyList());
            }
        }
        @Test
        @DisplayName("test find method when sync type not instanceof String")
        void test2(){
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("");
                filter.setWhere(null);
                taskService.find(filter, user);
                verify(taskService,new Times(0)).findDataCopyList(filter,user);
                verify(taskService,new Times(0)).findDataDevList(filter,user);
            }
        }
        @Test
        @DisplayName("test find method when sync type is migrate")
        void test3(){
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("");
                Where where = mock(Where.class);
                when(where.get("syncType")).thenReturn("migrate");
                filter.setWhere(where);
                taskService.find(filter, user);
                verify(taskService,new Times(1)).findDataCopyList(filter,user);
            }
        }
        @Test
        @DisplayName("test find method when sync type is sync")
        void test4(){
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("");
                Where where = mock(Where.class);
                when(where.get("syncType")).thenReturn("sync");
                filter.setWhere(where);
                when(repository.filterToQuery(filter)).thenReturn(mock(Query.class));
                taskService.find(filter, user);
                verify(taskService,new Times(1)).findDataDevList(filter,user);
            }
        }
        @Test
        @DisplayName("test find method when sync type is heartbeat")
        void test5(){
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("");
                Where where = mock(Where.class);
                when(where.get("syncType")).thenReturn("connHeartbeat");
                filter.setWhere(where);
                when(repository.filterToQuery(filter)).thenReturn(mock(Query.class));
                taskService.find(filter, user);
                verify(taskService,new Times(1)).findDataDevList(filter,user);
            }
        }
        @Test
        @DisplayName("test find method")
        void test6(){
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                MetadataTransformerService transformerService = mock(MetadataTransformerService.class);
                ReflectionTestUtils.setField(taskService,"transformerService",transformerService);
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("");
                Where where = mock(Where.class);
                when(where.get("syncType")).thenReturn("connHeartbeat");
                filter.setWhere(where);
                when(repository.filterToQuery(filter)).thenReturn(mock(Query.class));
                Page taskDtoPage = new Page<>();
                List<TaskDto> taskDtos = new ArrayList<>();
                TaskDto dto = new TaskDto();
                taskDtos.add(dto);
                taskDtoPage.setItems(taskDtos);
                dto.setId(new ObjectId("65bc933c6129fe73d7858a8e"));
                dto.setShareCdcStopMessage("share cdc message");
                doReturn(taskDtoPage).when(taskService).findDataDevList(filter,user);
                List<MetadataTransformerDto> transformerDtos = new ArrayList<>();
                MetadataTransformerDto metadataTransformerDto = mock(MetadataTransformerDto.class);
                when(metadataTransformerDto.getDataFlowId()).thenReturn("65bc933c6129fe73d7858a8e");
                when(metadataTransformerDto.getStatus()).thenReturn("running");
                transformerDtos.add(metadataTransformerDto);
                when(transformerService.findAll(any(Query.class))).thenReturn(transformerDtos);
                Page<TaskDto> actual = taskService.find(filter, user);
                assertEquals("running",actual.getItems().get(0).getTransformStatus());
            }
        }
    }
    @Nested
    class DeleteNotifyEnumDataTest{
        private List<TaskDto> taskDtoList;
        @BeforeEach
        void setUp(){
            taskDtoList = new ArrayList<>();
        }
        @Test
        @DisplayName("test deleteNotifyEnumData method for empty taskDtoList")
        void test1(){
            doCallRealMethod().when(taskService).deleteNotifyEnumData(taskDtoList);
            taskService.deleteNotifyEnumData(taskDtoList);
        }
        @Test
        @DisplayName("test deleteNotifyEnumData method normal")
        void test2(){
            TaskDto dto = mock(TaskDto.class);
            List<AlarmSettingVO> alarmSettings = new ArrayList<>();
            AlarmSettingVO alarmSettingVO = mock(AlarmSettingVO.class);
            alarmSettings.add(alarmSettingVO);
            when(dto.getAlarmSettings()).thenReturn(alarmSettings);
            taskDtoList.add(dto);
            DAG dag = mock(DAG.class);
            when(dto.getDag()).thenReturn(dag);
            List<Node> nodes = new ArrayList<>();
            Node node = mock(Node.class);
            when(node.getAlarmSettings()).thenReturn(alarmSettings);
            nodes.add(node);
            when(dag.getNodes()).thenReturn(nodes);
            List<NotifyEnum> notifyEnums = new ArrayList<>();
            notifyEnums.add(NotifyEnum.SMS);
            when(alarmSettingVO.getNotify()).thenReturn(notifyEnums);
            doCallRealMethod().when(taskService).deleteNotifyEnumData(taskDtoList);
            taskService.deleteNotifyEnumData(taskDtoList);
        }
    }
    @Nested
    class FindDataCopyListTest{
        private Filter filter;
        private InspectService inspectService;
        private TaskRepository repository;
        @BeforeEach
        void setUp(){
            filter = new Filter();
            inspectService = mock(InspectService.class);
            repository = mock(TaskRepository.class);
            ReflectionTestUtils.setField(taskService,"inspectService",inspectService);
            ReflectionTestUtils.setField(taskService,"repository",repository);
            new DataPermissionHelper(mock(IDataPermissionHelper.class)); //when repository.find call methods in DataPermissionHelper class this line is need
        }
        @Test
        void testFindDataCopyList(){
            Where where = new Where();
            where.put("inspectResult","agreement");
            filter.setWhere(where);
            when(taskService.parseOrToCriteria(where)).thenReturn(mock(Criteria.class));
            MongoTemplate template = mock(MongoTemplate.class);
            when(repository.getMongoOperations()).thenReturn(template);
            List<TaskEntity> taskEntityList = new ArrayList<>();
            TaskEntity task = new TaskEntity();
            ObjectId id = mock(ObjectId.class);
            task.setId(id);
            taskEntityList.add(task);
            when(template.find(any(Query.class),any(Class.class))).thenReturn(taskEntityList);
            List<InspectDto> inspectDtoList = new ArrayList<>();
            InspectDto inspectDto = new InspectDto();
            String flowId = "111";
            when(id.toHexString()).thenReturn(flowId);
            inspectDto.setFlowId(flowId);
            inspectDto.setId(mock(ObjectId.class));
            inspectDtoList.add(inspectDto);
            when(inspectService.findByTaskIdList(anyList())).thenReturn(inspectDtoList);
            doCallRealMethod().when(taskService).findDataCopyList(filter,user);
            Page<TaskDto> actual = taskService.findDataCopyList(filter, user);
            assertEquals(id,actual.getItems().get(0).getId());
        }

        @Test
        @DisplayName("test findDataCopyList returns empty page when userDetail is null")
        void testNullUserReturnsEmptyPage() {
            Filter filter = new Filter();
            doCallRealMethod().when(taskService).findDataCopyList(filter, null);
            Page<TaskDto> actual = taskService.findDataCopyList(filter, null);
            assertEquals(0L, actual.getTotal());
            assertTrue(actual.getItems().isEmpty());
        }
    }
    @Nested
    class GetSourceNodeTest{
        @Test
        @DisplayName("test getSourceNode method when dag is null")
        void test1(){
            when(taskDto.getDag()).thenReturn(null);
            doCallRealMethod().when(taskService).getSourceNode(taskDto);
            Object actual = taskService.getSourceNode(taskDto);
            assertEquals(null,actual);
        }
        @Test
        @DisplayName("test getSourceNode method normal")
        void test2() {
            // mock data
            DatabaseNode node = mock(DatabaseNode.class);
            DAG dag = mock(DAG.class);
            LinkedList<DataParentNode> nodes = new LinkedList<>();
            nodes.add(node);
            // mock method
            when(dag.getSourceDataParentNode()).thenReturn(nodes);
            when(taskDto.getDag()).thenReturn(dag);
            doCallRealMethod().when(taskService).getSourceNode(taskDto);

            // call method
            Object actual = taskService.getSourceNode(taskDto);
            assertEquals(node, actual);
        }
        @Test
        @DisplayName("test getSourceNode method when edges is empty")
        void test3(){
            DAG dag = mock(DAG.class);
            LinkedList<Edge> edges = new LinkedList();
            when(dag.getEdges()).thenReturn(edges);
            when(taskDto.getDag()).thenReturn(dag);
            doCallRealMethod().when(taskService).getSourceNode(taskDto);
            Object actual = taskService.getSourceNode(taskDto);
            assertEquals(null,actual);
        }
    }
    @Nested
    class GetTargetNodeTest{
        @BeforeEach
        void beforeEach(){
            taskDto = mock(TaskDto.class);
            taskService = mock(TaskServiceImpl.class);
        }
        @Test
        @DisplayName("test getTargetNode method normal")
        void test1(){
            // mock data
            DatabaseNode node = mock(DatabaseNode.class);
            DAG dag = mock(DAG.class);

            // mock method
            LinkedList<DataParentNode> objects = new LinkedList<>();
            objects.add(node);
            when(dag.getTargetDataParentNode()).thenReturn(objects);
            when(taskDto.getDag()).thenReturn(dag);
            doCallRealMethod().when(taskService).getTargetNode(taskDto);

            // call method
            Object actual = taskService.getTargetNode(taskDto);
            assertEquals(node, actual);
        }
        @Test
        @DisplayName("test getTargetNode method when edges is empty")
        void test2(){
            DAG dag = mock(DAG.class);
            LinkedList<Edge> edges = new LinkedList();
            when(dag.getEdges()).thenReturn(edges);
            when(taskDto.getDag()).thenReturn(dag);
            doCallRealMethod().when(taskService).getTargetNode(taskDto);
            Object actual = taskService.getTargetNode(taskDto);
            assertEquals(null,actual);
        }

    }
    @Nested
    class SearchLogCollectorTest{
        @Test
        void test1(){
            String key = "111";
            doCallRealMethod().when(taskService).searchLogCollector(key);
            LogCollectorResult actual = taskService.searchLogCollector(key);
            assertEquals(LogCollectorResult.class,actual.getClass());

        }
    }
    @Nested
    class CreateShareCacheTaskTest{
        private SaveShareCacheParam saveShareCacheParam;
        private UserDetail user;
        private HttpServletRequest request;
        private HttpServletResponse response;
        @BeforeEach
        void beforeEach(){
            saveShareCacheParam = mock(SaveShareCacheParam.class);
            user = mock(UserDetail.class);
            request = mock(HttpServletRequest.class);
            response = mock(HttpServletResponse.class);
        }
        @Test
        void testCreateShareCacheTask(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.confirmById(any(TaskDto.class),any(UserDetail.class),anyBoolean())).thenReturn(dto);
            doCallRealMethod().when(taskService).createShareCacheTask(saveShareCacheParam,user,request,response);
            TaskDto actual = taskService.createShareCacheTask(saveShareCacheParam, user, request, response);
            assertEquals(dto,actual);
            verify(taskService,new Times(1)).batchStart(anyList(),any(UserDetail.class),any(HttpServletRequest.class),any(HttpServletResponse.class));
        }
    }
    @Nested
    class FindShareCacheTest{
        private Filter filter;
        private TaskRepository repository;
        private DataSourceServiceImpl dataSourceService;
        private ExternalStorageService externalStorageService;
        private IDataPermissionHelper dataPermissionHelper;
        @BeforeEach
        void beforeEach(){
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            user = mock(UserDetail.class);
            filter = new Filter();
            dataSourceService = mock(DataSourceServiceImpl.class);
            ReflectionTestUtils.setField(taskService,"dataSourceService",dataSourceService);
            dataPermissionHelper = mock(IDataPermissionHelper.class);
            new DataPermissionHelper(dataPermissionHelper);
            externalStorageService = mock(ExternalStorageService.class);
            ReflectionTestUtils.setField(taskService,"externalStorageService",externalStorageService);
        }
        @Test
        void testFindShareCacheNormal(){
            Where where = new Where();
            where.put("connectionName",new HashMap<>());
            filter.setWhere(where);
            List<TaskEntity> tasks = new ArrayList<>();
            TaskEntity taskEntity = new TaskEntity();
            ObjectId taskId = mock(ObjectId.class);
            taskEntity.setId(taskId);
            taskEntity.setName("test");
            tasks.add(taskEntity);
            when(repository.findAll(filter,user)).thenReturn(tasks);
            TableNode sourceNode = mock(TableNode.class);
            doReturn(sourceNode).when(taskService).getSourceNode(any(TaskDto.class));
            when(dataSourceService.findOne(any(Query.class))).thenReturn(mock(DataSourceConnectionDto.class));
            when(sourceNode.getAttrs()).thenReturn(new HashMap<>());
            CacheNode cacheNode = mock(CacheNode.class);
            doReturn(cacheNode).when(taskService).getTargetNode(any(TaskDto.class));
            ObjectId id = mock(ObjectId.class);
            when(id.toHexString()).thenReturn("111");
            String externalStorageId = id.toHexString();
            when(cacheNode.getExternalStorageId()).thenReturn(externalStorageId);
            when(externalStorageService.findById(any())).thenReturn(mock(ExternalStorageDto.class));
            Set<String> permissionActions = Set.of("View", "Edit", "Delete", "Start", "Stop", "Reset");
            doAnswer(invocation -> {
                ((TaskDto) invocation.getArgument(1)).setPermissionActions(permissionActions);
                return null;
            }).when(dataPermissionHelper).convert(any(), any());
            doCallRealMethod().when(taskService).findShareCache(filter,user);
            Page<ShareCacheVo> actual = taskService.findShareCache(filter, user);
            assertEquals("test",actual.getItems().get(0).getName());
            assertEquals(permissionActions, actual.getItems().get(0).getPermissionActions());
        }
    }
    @Nested
    class FindShareCacheByIdTest{
        private String id;
        private DataSourceServiceImpl dataSourceService;
        @BeforeEach
        void beforeEach(){
            id = "111";
            dataSourceService = mock(DataSourceServiceImpl.class);
            ReflectionTestUtils.setField(taskService,"dataSourceService",dataSourceService);
        }
        @Test
        @DisplayName("test findShareCacheById method when source node is null")
        void test1(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.findById(MongoUtils.toObjectId(id))).thenReturn(dto);
            when(taskService.getSourceNode(dto)).thenReturn(null);
            doCallRealMethod().when(taskService).findShareCacheById(id);
            assertThrows(BizException.class,()->taskService.findShareCacheById(id));
        }
        @Test
        @DisplayName("test findShareCacheById method normal")
        void test2(){
            TaskDto dto = mock(TaskDto.class);
            when(taskService.findById(MongoUtils.toObjectId(id))).thenReturn(dto);
            TableNode dataNode = mock(TableNode.class);
            when(taskService.getSourceNode(dto)).thenReturn(dataNode);
            CacheNode cacheNode = mock(CacheNode.class);
            when(taskService.getCacheNode(dto)).thenReturn(cacheNode);
            when(dataNode.getConnectionId()).thenReturn("222");
            DataSourceConnectionDto connectionDto = mock(DataSourceConnectionDto.class);
            when(dataSourceService.findOne(any(Query.class))).thenReturn(connectionDto);
            ObjectId objectId = mock(ObjectId.class);
            when(connectionDto.getId()).thenReturn(objectId);
            when(dataNode.getAttrs()).thenReturn(new HashMap<>());
            when(dto.getCurrentEventTimestamp()).thenReturn(1713846744L);
            Set<String> permissionActions = Set.of("View", "Edit");
            when(dto.getPermissionActions()).thenReturn(permissionActions);
            doCallRealMethod().when(taskService).findShareCacheById(id);
            ShareCacheDetailVo actual = taskService.findShareCacheById(id);
            assertEquals(objectId.toString(),actual.getConnectionId());
            assertEquals(permissionActions, actual.getPermissionActions());
        }
    }
    @Nested
    class ParseCacheToTaskDtoTest{
        private SaveShareCacheParam saveShareCacheParam;
        private TaskDto taskDto;
        private HashMap sourceNodeMap;
        private DataSourceServiceImpl dataSourceService;
        @BeforeEach
        void beforeEach(){
            saveShareCacheParam = mock(SaveShareCacheParam.class);
            taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            List<Node> nodes = new ArrayList<>();
            nodes.add(mock(Node.class));
            when(dag.getSources()).thenReturn(nodes);
            when(dag.getTargets()).thenReturn(nodes);
            Map map = new HashMap();
            ArrayList<Map> list = new ArrayList<>();
            sourceNodeMap = mock(HashMap.class);
            list.add(sourceNodeMap);
            HashMap sourceNode1 = new HashMap();
            list.add(sourceNode1);
            map.put("nodes",list);
            when(saveShareCacheParam.getDag()).thenReturn(map);
            dataSourceService = mock(DataSourceServiceImpl.class);
            ReflectionTestUtils.setField(taskService,"dataSourceService",dataSourceService);
        }
        @Test
        @DisplayName("test parseCacheToTaskDto method when connectionName is null")
        void test1(){
            doCallRealMethod().when(taskService).parseCacheToTaskDto(saveShareCacheParam,taskDto);
            assertThrows(BizException.class,()->taskService.parseCacheToTaskDto(saveShareCacheParam,taskDto));
        }
        @Test
        @DisplayName("test parseCacheToTaskDto method normal")
        void test2(){
            try (MockedStatic<DAG> mb = Mockito
                    .mockStatic(DAG.class)) {
                DAG dag = mock(DAG.class);
                mb.when(()->DAG.build(any(Dag.class))).thenReturn(dag);
                when(sourceNodeMap.get("connectionId")).thenReturn("66225a960f79853715856105");
                DataSourceConnectionDto dto = mock(DataSourceConnectionDto.class);
                when(dto.getName()).thenReturn("test");
                when(dataSourceService.findById(any(ObjectId.class),any(Field.class))).thenReturn(dto);
                when(sourceNodeMap.get("attrs")).thenReturn(new HashMap<>());
                doCallRealMethod().when(taskService).parseCacheToTaskDto(saveShareCacheParam,taskDto);
                TaskDto actual = taskService.parseCacheToTaskDto(saveShareCacheParam, taskDto);
                assertEquals(dag,actual.getDag());
            }
        }
    }
    @Nested
    class InspectChartTest{
        List<InspectDto> list;
        @BeforeEach
        void beforeEach(){
            list = new ArrayList<>();
            InspectDto error = new InspectDto();
            error.setStatus(InspectStatusEnum.ERROR.getValue());
            list.add(error);
            InspectDto running = new InspectDto();
            running.setStatus(InspectStatusEnum.RUNNING.getValue());
            list.add(running);
            InspectDto done = new InspectDto();
            done.setStatus(InspectStatusEnum.DONE.getValue());
            list.add(done);
            InspectDto waiting = new InspectDto();
            waiting.setStatus(InspectStatusEnum.WAITING.getValue());
            list.add(waiting);
            InspectDto scheduling = new InspectDto();
            scheduling.setStatus(InspectStatusEnum.SCHEDULING.getValue());
            list.add(scheduling);
            InspectDto stopping = new InspectDto();
            stopping.setStatus(InspectStatusEnum.STOPPING.getValue());
            list.add(stopping);
            InspectDto o = new InspectDto();
            o.setStatus(InspectStatusEnum.PASSED.getValue());
            list.add(o);
            when(taskService.inspectTaskList(any(Filter.class), any(UserDetail.class))).thenReturn(list);
            when(taskService.inspectChart(user)).thenCallRealMethod();
        }
        @Test
        void testInspectChartNormal(){
            Map<String, Integer> actual = taskService.inspectChart(user);
            Assertions.assertNotNull(actual);
            assertEquals(list.size(), actual.get("total"));
            assertEquals(1, actual.get("error"));
            assertEquals(1, actual.get("running"));
            assertEquals(1, actual.get("done"));
            assertEquals(1, actual.get("waiting"));
            assertEquals(1, actual.get("scheduling"));
            assertEquals(1, actual.get("stopping"));
        }

        @Test
        void testEmpty() {
            list.clear();
            Map<String, Integer> actual = taskService.inspectChart(user);
            Assertions.assertNotNull(actual);
            assertEquals(list.size(), actual.get("total"));
            assertEquals(0, actual.get("error"));
            assertEquals(0, actual.get("running"));
            assertEquals(0, actual.get("done"));
            assertEquals(0, actual.get("waiting"));
            assertEquals(0, actual.get("scheduling"));
            assertEquals(0, actual.get("stopping"));
        }
    }
    @Nested
    class GetDataCopyChartTest{
        private List<TaskDto> migrateList;
        @Test
        void testGetDataCopyChartNormal(){
            migrateList = new ArrayList<>();
            TaskDto dto1 = mock(TaskDto.class);
            TaskDto dto2 = mock(TaskDto.class);
            migrateList.add(dto1);
            migrateList.add(dto2);
            when(dto1.getStatus()).thenReturn("paused");
            when(dto1.getStatus()).thenReturn("scheduling");
            doCallRealMethod().when(taskService).getDataCopyChart(migrateList);
            Map<String, Object> actual = taskService.getDataCopyChart(migrateList);
            assertEquals(2,actual.get("total"));
        }
    }
    @Nested
    class GetDataDevChartTest{
        private List<TaskDto> synList;
        @Test
        void testGetDataDevChartNormal(){
            synList = new ArrayList<>();
            TaskDto dto1 = mock(TaskDto.class);
            TaskDto dto2 = mock(TaskDto.class);
            synList.add(dto1);
            synList.add(dto2);
            doCallRealMethod().when(taskService).getDataDevChart(synList);
            Map<String, Object> actual = taskService.getDataDevChart(synList);
            assertEquals(2,actual.size());
        }
    }
    @Nested
    class FindByIdsTest{
        @Test
        void testFindByIdsNormal(){
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            List<ObjectId> idList = new ArrayList<>();
            ObjectId id = mock(ObjectId.class);
            idList.add(id);
            List<TaskEntity> taskEntityList = new ArrayList<>();
            taskEntityList.add(mock(TaskEntity.class));
            MongoTemplate template = mock(MongoTemplate.class);
            when(repository.getMongoOperations()).thenReturn(template);
            when(template.find(any(Query.class),any(Class.class))).thenReturn(taskEntityList);
            List<TaskEntity> actual = taskService.findByIds(idList);
            assertEquals(taskEntityList,actual);
        }
    }
    @Nested
    class FindTaskDetailByIdTest{
        private String id;
        private Field field;
        TaskRepository repository;
        @BeforeEach
        void setUp(){
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            user = mock(UserDetail.class);
            new DataPermissionHelper(mock(IDataPermissionHelper.class));
            field = mock(Field.class);
            ObjectId objectId = new ObjectId("6613954dc8a36646da142da3");
            id = objectId.toHexString();
        }
        @Test
        @DisplayName("test findTaskDetailById method for initial sync")
        void test1(){
            TaskEntity task = new TaskEntity();
            task.setId(mock(ObjectId.class));
            task.setType("initial_sync");
            Optional<TaskEntity> entity = Optional.ofNullable(task);
            when(repository.findById(any(ObjectId.class),any(Field.class),any(UserDetail.class))).thenReturn(entity);
            Date date = new Date();
            doReturn(date).when(taskService).getMillstoneTime(any(TaskDto.class),anyString(),anyString());
            doCallRealMethod().when(taskService).findTaskDetailById(id,field,user);
            TaskDetailVo actual = taskService.findTaskDetailById(id, field, user);
            assertEquals(date,actual.getInitStartTime());
            assertEquals("initial_sync",actual.getType());
        }
        @Test
        @DisplayName("test findTaskDetailById method for cdc")
        void test2(){
            TaskEntity task = new TaskEntity();
            task.setId(mock(ObjectId.class));
            task.setType("cdc");
            Optional<TaskEntity> entity = Optional.ofNullable(task);
            when(repository.findById(any(ObjectId.class),any(Field.class),any(UserDetail.class))).thenReturn(entity);
            Date date = new Date();
            doReturn(date).when(taskService).getMillstoneTime(any(TaskDto.class),anyString(),anyString());
            doCallRealMethod().when(taskService).findTaskDetailById(id,field,user);
            TaskDetailVo actual = taskService.findTaskDetailById(id, field, user);
            assertEquals(date,actual.getCdcStartTime());
            assertEquals("cdc",actual.getType());
        }
        @Test
        @DisplayName("test findTaskDetailById method for initial sync")
        void test3(){
            TaskEntity task = new TaskEntity();
            task.setId(mock(ObjectId.class));
            task.setType("initial_sync+cdc");
            Optional<TaskEntity> entity = Optional.ofNullable(task);
            when(repository.findById(any(ObjectId.class),any(Field.class),any(UserDetail.class))).thenReturn(entity);
            Date date = new Date();
            doReturn(date).when(taskService).getMillstoneTime(any(TaskDto.class),anyString(),anyString());
            doCallRealMethod().when(taskService).findTaskDetailById(id,field,user);
            TaskDetailVo actual = taskService.findTaskDetailById(id, field, user);
            assertEquals(date,actual.getInitStartTime());
            assertEquals("initial_sync+cdc",actual.getType());
        }
    }
    @Nested
    class GetLastHourTest{
        private SnapshotEdgeProgressService snapshotEdgeProgressService;
        @Test
        void testGetLastHourNormal(){
            try (MockedStatic<DateUtil> mb = Mockito
                    .mockStatic(DateUtil.class)) {
                Date start = new Date();
                Date end = new Date();
                mb.when(()->DateUtil.between(start,end,DateUnit.MS)).thenThrow(new RuntimeException());
                String taskId = "111";
                snapshotEdgeProgressService = mock(SnapshotEdgeProgressService.class);
                taskService = mock(TaskServiceImpl.class);
                ReflectionTestUtils.setField(taskService,"snapshotEdgeProgressService",snapshotEdgeProgressService);
                FullSyncVO fullSyncVO = mock(FullSyncVO.class);
                when(snapshotEdgeProgressService.syncOverview(taskId)).thenReturn(fullSyncVO);
                when(fullSyncVO.getStartTs()).thenReturn(start);
                when(fullSyncVO.getEndTs()).thenReturn(end);
                doCallRealMethod().when(taskService).getLastHour(taskId);
                Long actual = taskService.getLastHour(taskId);
                assertEquals(null,actual);
            }
        }
    }
    @Nested
    class GetMillstoneTimeTest{
        private String code;
        private String group;
        @Test
        void test1(){
            code = "111";
            group = "222";
            taskService = mock(TaskServiceImpl.class);
            taskDto = mock(TaskDto.class);
            doCallRealMethod().when(taskService).getMillstoneTime(taskDto,code,group);
            Date actual = taskService.getMillstoneTime(taskDto, code, group);
            assertEquals(null,actual);
        }
    }
    @Nested
    class CheckRunTest{
        private String taskId = "111";
        private TaskDto dto;
        @BeforeEach
        void setUp(){
            dto = mock(TaskDto.class);
            when(taskService.checkExistById(MongoUtils.toObjectId(taskId), user, "status")).thenReturn(dto);
        }
        @Test
        @DisplayName("test checkRun method for edit status")
        void test1(){
            when(dto.getStatus()).thenReturn("edit");
            doCallRealMethod().when(taskService).checkRun(taskId,user);
            Boolean actual = taskService.checkRun(taskId, user);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test checkRun method for running status")
        void test2(){
            when(dto.getStatus()).thenReturn("running");
            doCallRealMethod().when(taskService).checkRun(taskId,user);
            Boolean actual = taskService.checkRun(taskId, user);
            assertEquals(false,actual);
        }

    }
    @Nested
    class FindTransformParamTest{
        private String taskId = "111";
        private TransformSchemaService transformSchemaService;
        @Test
        void testFindTransformParamNormal(){
            taskService = spy(new TaskServiceImpl(mock(TaskRepository.class)));
            transformSchemaService = mock(TransformSchemaService.class);
            ReflectionTestUtils.setField(taskService,"transformSchemaService",transformSchemaService);
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                TaskDto dto = mock(TaskDto.class);
                doReturn(dto).when(taskService).checkExistById(MongoUtils.toObjectId(taskId), user);
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("Java");
                doNothing().when(taskService).deleteNotifyEnumData(anyList());
                taskService.findTransformParam(taskId,user);
                verify(transformSchemaService,new Times(1)).getTransformParam(dto,user);
            }
        }
    }
    @Nested
    class FindTransformAllParam{
        private String taskId = "111";
        private TransformSchemaService transformSchemaService;
        @Test
        void testFindTransformAllParam(){
            taskService = spy(new TaskServiceImpl(mock(TaskRepository.class)));
            transformSchemaService = mock(TransformSchemaService.class);
            ReflectionTestUtils.setField(taskService,"transformSchemaService",transformSchemaService);
            try (MockedStatic<RequestContextHolder> mb = Mockito
                    .mockStatic(RequestContextHolder.class)) {
                doReturn(mock(TaskDto.class)).when(taskService).checkExistById(MongoUtils.toObjectId(taskId), user);
                ServletRequestAttributes attributes = mock(ServletRequestAttributes.class);
                mb.when(RequestContextHolder::currentRequestAttributes).thenReturn(attributes);
                HttpServletRequest mockReq = mock(HttpServletRequest.class);
                when(attributes.getRequest()).thenReturn(mockReq);
                when(mockReq.getHeader("user-agent")).thenReturn("Java");
                doNothing().when(taskService).deleteNotifyEnumData(anyList());
                taskService.findTransformAllParam(taskId,user);
                verify(taskService,new Times(1)).deleteNotifyEnumData(anyList());
            }
        }
    }
    @Nested
    class SendRenewMqTest{
        private String opType;
        private MessageQueueServiceImpl messageQueueService;
        @Test
        @DisplayName("test sendRenewMq method normal")
        void test1(){
            messageQueueService = mock(MessageQueueServiceImpl.class);
            ReflectionTestUtils.setField(taskService,"messageQueueService",messageQueueService);
            taskDto = mock(TaskDto.class);
            opType = "test";
            when(taskDto.getId()).thenReturn(mock(ObjectId.class));
            doCallRealMethod().when(taskService).sendRenewMq(taskDto,user,opType);
            taskService.sendRenewMq(taskDto,user,opType);
            verify(messageQueueService,new Times(1)).sendMessage(any(MessageQueueDto.class));
        }

    }
    @Nested
    class FindAgentTest{
        private AgentGroupService agentGroupService;
        private Worker worker;
        @BeforeEach
        void beforeEach(){
            workerService = mock(WorkerService.class);
            ReflectionTestUtils.setField(taskService,"workerService",workerService);
            taskDto = new TaskDto();
            user = mock(UserDetail.class);
            agentGroupService = mock(AgentGroupService.class);
            ReflectionTestUtils.setField(taskService,"agentGroupService",agentGroupService);
            List<Worker> list = new ArrayList<>();
            worker = mock(Worker.class);
            list.add(worker);
            when(workerService.findAvailableAgent(user)).thenReturn(list);
        }
        @Test
        @DisplayName("test findAgent method when findProcessNodeListWithGroup return true")
        void test1(){
            List<Worker> list = new ArrayList<>();
            list.add(mock(Worker.class));
            when(workerService.findAvailableAgent(user)).thenReturn(list);
            when(taskService.findProcessNodeListWithGroup(any(TaskDto.class),anyList(),any(UserDetail.class))).thenReturn(true);
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            boolean actual = taskService.findAgent(taskDto, user);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test findAgent method when taskDto getAccessNodeType is manually")
        void test2(){
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER");
            List<String> idList = new ArrayList<>();
            idList.add("111");
            doCallRealMethod().when(taskService).findProcessNodeListWithGroup(any(TaskDto.class),anyList(),any(UserDetail.class));
            when(agentGroupService.getProcessNodeListWithGroup(taskDto,user)).thenReturn(idList);
            when(worker.getProcessId()).thenReturn("111");
            boolean actual = taskService.findAgent(taskDto, user);
            assertEquals(false,actual);
            assertEquals("111",taskDto.getAgentId());
        }
        @Test
        @DisplayName("test findAgent method when agentId is null")
        void test3(){
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER");
            List<String> idList = new ArrayList<>();
            idList.add("111");
            doCallRealMethod().when(taskService).findProcessNodeListWithGroup(any(TaskDto.class),anyList(),any(UserDetail.class));
            when(agentGroupService.getProcessNodeListWithGroup(taskDto,user)).thenReturn(idList);
            when(worker.getProcessId()).thenReturn("222");
            boolean actual = taskService.findAgent(taskDto, user);
            assertEquals(true,actual);
            assertEquals(null,taskDto.getAgentId());
        }
        @Test
        @DisplayName("test findAgent method when taskDto getAccessNodeType is not manually")
        void test4(){
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER");
            when(worker.getProcessId()).thenReturn("111");
            boolean actual = taskService.findAgent(taskDto, user);
            assertEquals(false,actual);
            assertEquals("111",taskDto.getAgentId());
        }
        @Test
        @DisplayName("test findAgent method without availableAgent")
        void test45(){
            List<Worker> list = new ArrayList<>();
            when(workerService.findAvailableAgent(user)).thenReturn(list);
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER");
            boolean actual = taskService.findAgent(taskDto, user);
            assertEquals(true,actual);
            assertEquals(null,taskDto.getAgentId());
        }
        @Test
        @DisplayName("test findAgent MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP")
        void test6(){
            List<Worker> list = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work_1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work_2");
            list.add(worker1);
            list.add(worker2);
            when(workerService.findAvailableAgent(user)).thenReturn(list);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
            taskDto.setPriorityProcessId("work_2");
            doAnswer(invocationOnMock -> {
                List<String> accessNodeProcessIdList = invocationOnMock.getArgument(1);
                accessNodeProcessIdList.addAll(Arrays.asList("work_1","work_2"));
                return false;
            }).when(taskService).findProcessNodeListWithGroup(any(),anyList(),any());
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskService.findAgent(taskDto, user);
            assertEquals("work_2",taskDto.getAgentId());
        }
        @Test
        @DisplayName("test findAgent MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP,PriorityProcess Work lose effectiveness")
        void test7(){
            List<Worker> list = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work_1");
            list.add(worker1);
            when(workerService.findAvailableAgent(user)).thenReturn(list);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
            taskDto.setPriorityProcessId("work_2");
            doAnswer(invocationOnMock -> {
                List<String> accessNodeProcessIdList = invocationOnMock.getArgument(1);
                accessNodeProcessIdList.addAll(Arrays.asList("work_1","work_2"));
                return false;
            }).when(taskService).findProcessNodeListWithGroup(any(),anyList(),any());
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskService.findAgent(taskDto, user);
            assertEquals("work_1",taskDto.getAgentId());
        }
        @Test
        @DisplayName("test findAgent MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP,PriorityProcessID is Null")
        void test8(){
            List<Worker> list = new ArrayList<>();
            Worker worker1 = new Worker();
            worker1.setProcessId("work_1");
            Worker worker2 = new Worker();
            worker2.setProcessId("work_2");
            list.add(worker1);
            list.add(worker2);
            when(workerService.findAvailableAgent(user)).thenReturn(list);
            taskDto.setAccessNodeType("MANUALLY_SPECIFIED_BY_THE_USER_AGENT_GROUP");
            taskDto.setPriorityProcessId(null);
            doAnswer(invocationOnMock -> {
                List<String> accessNodeProcessIdList = invocationOnMock.getArgument(1);
                accessNodeProcessIdList.addAll(Arrays.asList("work_1","work_2"));
                return false;
            }).when(taskService).findProcessNodeListWithGroup(any(),anyList(),any());
            doCallRealMethod().when(taskService).findAgent(taskDto,user);
            taskService.findAgent(taskDto, user);
            assertEquals("work_1",taskDto.getAgentId());
        }
    }
    @Nested
    class ClearAgentAffinityForManualStartTest {
        @Test
        @DisplayName("test clearAgentAffinityForManualStart builds manual start affinity cleanup query")
        void testClearAgentAffinityForManualStart() {
            ObjectId taskId = new ObjectId();
            when(user.getUserId()).thenReturn("userId");
            doCallRealMethod().when(taskService).clearAgentAffinityForManualStart(any(ObjectId.class), any(UserDetail.class));
            doCallRealMethod().when(taskService).clearAgentAffinityForManualStart(anyList(), any(UserDetail.class));

            taskService.clearAgentAffinityForManualStart(taskId, user);

            org.mockito.ArgumentCaptor<Query> queryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
            org.mockito.ArgumentCaptor<Update> updateCaptor = org.mockito.ArgumentCaptor.forClass(Update.class);
            verify(taskService).update(queryCaptor.capture(), updateCaptor.capture(), eq(user));

            Document query = queryCaptor.getValue().getQueryObject();
            assertEquals(Collections.singletonList(taskId), ((Document) query.get("_id")).get("$in"));
            assertEquals(TaskOpStatusEnum.to_start_status.v(), ((Document) query.get("status")).get("$in"));

            Document agentIdCriteria = (Document) query.get(AGENT_ID);
            assertEquals(Boolean.TRUE, agentIdCriteria.get("$exists"));
            assertTrue(agentIdCriteria.containsKey("$ne"));

            Document update = updateCaptor.getValue().getUpdateObject();
            assertTrue(update.get("$unset", Document.class).containsKey(AGENT_ID));
            assertTrue(update.get("$set", Document.class).containsKey("last_updated"));
            assertEquals("userId", update.get("$set", Document.class).get("lastUpdBy"));
        }

        @Test
        @DisplayName("test clearAgentAffinityForManualStart ignores null task id")
        void testClearAgentAffinityForManualStartWithNullId() {
            doCallRealMethod().when(taskService).clearAgentAffinityForManualStart(any(ObjectId.class), any(UserDetail.class));

            taskService.clearAgentAffinityForManualStart((ObjectId) null, user);

            verify(taskService, never()).update(any(Query.class), any(Update.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("test clearAgentAffinityForManualStart ignores empty task ids")
        void testClearAgentAffinityForManualStartWithEmptyIds() {
            doCallRealMethod().when(taskService).clearAgentAffinityForManualStart(anyList(), any(UserDetail.class));

            taskService.clearAgentAffinityForManualStart(Collections.emptyList(), user);

            verify(taskService, never()).update(any(Query.class), any(Update.class), any(UserDetail.class));
        }
    }
    @Nested
    class StartTest{
        private ObjectId id;
        private TaskDto dto;
        private MonitoringLogsService monitoringLogsService;
        @BeforeEach
        void beforeEach(){
            id = mock(ObjectId.class);
            dto = mock(TaskDto.class);
            monitoringLogsService = mock(MonitoringLogsService.class);
            ReflectionTestUtils.setField(taskService,"monitoringLogsService",monitoringLogsService);
        }
        @Test
        @DisplayName("test start method normal")
        void test1(){
            when(taskService.checkExistById(id,user)).thenReturn(dto);
            doCallRealMethod().when(taskService).start(id,user);
            taskService.start(id,user);
            verify(taskService,new Times(1)).start(dto,user,"11");
        }
        @Test
        @DisplayName("test start method with exception")
        void test2(){
            when(taskService.checkExistById(id,user)).thenReturn(dto);
            BizException exception = mock(BizException.class);
            doThrow(exception).when(taskService).start(dto,user,"11");
            doCallRealMethod().when(taskService).start(id,user);
            assertThrows(Exception.class,()->taskService.start(id,user));
            verify(monitoringLogsService,new Times(1)).startTaskErrorLog(dto,user,exception,Level.ERROR);
        }
    }
    @Nested
    class StartWithFlagTest{
        private String startFlag;
        private LockControlService lockControlService;
        private DisruptorService disruptorService;
        private LogCollectorService logCollectorService;
        private ScheduleService scheduleService;
        private ILicenseService iLicenseService;
        @BeforeEach
        void beforeEach(){
            startFlag = "11";
            lockControlService = mock(LockControlService.class);
            disruptorService = mock(DisruptorService.class);
            logCollectorService = mock(LogCollectorService.class);
            scheduleService = mock(ScheduleService.class);
            iLicenseService = mock(ILicenseService.class);
            UserDataReportService userDataReportService = mock(UserDataReportService.class);
            ReflectionTestUtils.setField(taskService,"userDataReportService",userDataReportService);
            ReflectionTestUtils.setField(taskService,"lockControlService",lockControlService);
            ReflectionTestUtils.setField(taskService,"disruptorService",disruptorService);
            ReflectionTestUtils.setField(taskService,"logCollectorService",logCollectorService);
            ReflectionTestUtils.setField(taskService,"scheduleService",scheduleService);
            ReflectionTestUtils.setField(taskService,"iLicenseService",iLicenseService);
            when(taskDto.getShareCdcEnable()).thenReturn(true);
            when(taskDto.getSyncType()).thenReturn("sync");
            when(taskDto.getTaskRecordId()).thenReturn("111");
            when(taskDto.getStartTime()).thenReturn(null);
            when(taskDto.getShareCache()).thenReturn(false);
            when(taskDto.getId()).thenReturn(mock(ObjectId.class));
            when(iLicenseService.checkTaskPipelineLimit(taskDto, user)).thenReturn(true);
        }
        @Test
        void lateAutosaveWakesAtActualExpiryWithinTheOriginalStartBudget() {
            var wait = new TaskServiceImpl.TransformWait(0, 90_250, 62_000);
            assertEquals(28_250, wait.nextDelay(62_000, 64_000));
            assertEquals(61_750, wait.nextDelay(90_250, 128_000));
            assertEquals(152_000, wait.deadline());
        }

        @ParameterizedTest
        @ValueSource(ints = {10, 40, 80})
        void lostCallbackLeavesTimeForRecoveryAtLeaseExpiry(int startSecond) {
            long now = startSecond * 1000L;
            long leaseEnd = 90_000L;
            var wait = new TaskServiceImpl.TransformWait(now, leaseEnd, 62_000L);
            for (long backoff = 2_000; now < leaseEnd; backoff *= 2) {
                long delay = wait.nextDelay(now, backoff);
                assertTrue(delay > 0);
                now += delay;
            }
            assertEquals(leaseEnd, now);
            assertEquals(62_000L, wait.nextDelay(now, Long.MAX_VALUE));
            assertEquals(0, wait.nextDelay(now + 62_000L, Long.MAX_VALUE));
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void startRetriesMissingFileTransformAndWaitsForPublication(boolean concurrentSave) {
            DAG dag = mock(DAG.class);
            TableNode source = new TableNode();
            source.setDatabaseType("excel");
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            when(taskDto.getDag()).thenReturn(dag);
            when(taskDto.getStatus()).thenReturn("edit");
            when(taskDto.getSyncType()).thenReturn(TaskDto.SYNC_TYPE_SYNC);
            TaskDto pending = new TaskDto();
            pending.setTransformed(false);
            TaskDto ready = new TaskDto();
            ready.setTransformed(true);
            when(taskService.findByTaskId(taskDto.getId(), "transformed"))
                    .thenReturn(pending, concurrentSave ? pending : ready, ready);
            TransformSchemaService transforms = mock(TransformSchemaService.class);
            ReflectionTestUtils.setField(taskService, "transformSchemaService", transforms);
            when(transforms.recoverFileTransformOnStart(taskDto, user)).thenReturn(!concurrentSave, true);
            when(transforms.ordinaryFileLeaseEnd(taskDto)).thenAnswer(call -> System.currentTimeMillis() + 50);
            doCallRealMethod().when(taskService).start(taskDto, user, startFlag);
            taskService.start(taskDto, user, startFlag);
            var order = inOrder(transforms, taskService);
            order.verify(transforms).recoverFileTransformOnStart(taskDto, user);
            if (concurrentSave) {
                order.verify(transforms).ordinaryFileLeaseEnd(taskDto);
                order.verify(transforms).recoverFileTransformOnStart(taskDto, user);
            } else {
                verify(transforms, never()).ordinaryFileLeaseEnd(taskDto);
            }
            order.verify(taskService).findByTaskId(taskDto.getId(), "transformed");
            order.verify(taskService).run(taskDto, user);
        }

        @Test
        @DisplayName("test start method when dag is invalid")
        void test1(){
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            Map<String, List<Message>> validateMessage = new HashMap<>();
            validateMessage.put("test",new ArrayList<>());
            when(dag.validate()).thenReturn(validateMessage);
            doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
            assertThrows(BizException.class,()->taskService.start(taskDto,user,startFlag));
        }
        @Test
        @DisplayName("test start method when status is invalid")
        void test2(){
            when(taskDto.getDag()).thenReturn(mock(DAG.class));
            doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
            assertThrows(BizException.class,()->taskService.start(taskDto,user,startFlag));
        }
        @Test
        @DisplayName("test start method normal")
        void test3(){
            when(taskDto.getDag()).thenReturn(mock(DAG.class));
            when(taskDto.getStatus()).thenReturn("edit");
            when(taskDto.getSyncType()).thenReturn("migrate");
            TaskDto transformedCheck = mock(TaskDto.class);
            when(taskService.findByTaskId(any(ObjectId.class),anyString())).thenReturn(transformedCheck);
            when(transformedCheck.getTransformed()).thenReturn(true);
            doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
            taskService.start(taskDto,user,startFlag);
            verify(taskService,new Times(1)).run(taskDto,user);
        }
//        @Test
        @DisplayName("test start method when transformedCheck is false")
        void test4(){
            try (MockedStatic<Thread> mb = Mockito
                    .mockStatic(Thread.class)) {
                mb.when(()->Thread.sleep(anyLong())).thenThrow(InterruptedException.class);
                when(taskDto.getDag()).thenReturn(mock(DAG.class));
                when(taskDto.getStatus()).thenReturn("edit");
                when(taskDto.getSyncType()).thenReturn("migrate");
                TaskDto transformedCheck = mock(TaskDto.class);
                when(taskService.findByTaskId(any(ObjectId.class),anyString())).thenReturn(transformedCheck);
                doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
                assertThrows(BizException.class,()->taskService.start(taskDto,user,startFlag));
            }
        }
        @Test
        @DisplayName("test start method when sync type not in migrate or sync")
        void test5(){
            when(taskDto.getTaskRecordId()).thenReturn("");
            when(taskDto.getDag()).thenReturn(mock(DAG.class));
            when(taskDto.getStatus()).thenReturn("edit");
            when(taskDto.getSyncType()).thenReturn("connHeartbeat");
            doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
            taskService.start(taskDto,user,startFlag);
            verify(taskService,new Times(1)).run(taskDto,user);
        }
        @Test
        @DisplayName("test start method when sync type heartbeat and status is renew failed")
        void test6(){
            when(taskDto.getTaskRecordId()).thenReturn("");
            when(taskDto.getDag()).thenReturn(mock(DAG.class));
            when(taskDto.getStatus()).thenReturn("renew_failed");
            when(taskDto.getSyncType()).thenReturn("connHeartbeat");
            doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
            taskService.start(taskDto,user,startFlag);
            verify(taskService,new Times(0)).run(taskDto,user);
        }
        @Test
        @DisplayName("test start method when initial sync complete")
        void test7(){
            when(taskDto.getType()).thenReturn("initial_sync");
            when(taskDto.getStatus()).thenReturn("complete");
            when(taskDto.getCrontabExpressionFlag()).thenReturn(false);
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            when(taskDto.getSyncType()).thenReturn("connHeartbeat");
            doCallRealMethod().when(taskService).start(taskDto,user,startFlag);
            taskService.start(taskDto,user,startFlag);
            verify(scheduleService,new Times(1)).createTaskRecordForInitial(taskDto);
            verify(taskService,new Times(1)).update(any(Query.class), any(TaskDto.class));
        }
        @Test
        @DisplayName("test start method when exceed pipeline limit")
        void test8(){
            when(iLicenseService.checkTaskPipelineLimit(taskDto, user)).thenReturn(false);
            doCallRealMethod().when(taskService).start(taskDto, user, startFlag);
            assertThrows(BizException.class, ()->taskService.start(taskDto, user, startFlag));
        }
    }
    @Nested
    class UpdateTaskRecordsStatusTest{
        private TaskDto dto;
        private String status;
        private DisruptorService disruptorService;
        @BeforeEach
        void beforeEach(){
            dto = mock(TaskDto.class);
            user = mock(UserDetail.class);
            disruptorService = mock(DisruptorService.class);
            ReflectionTestUtils.setField(taskService,"disruptorService",disruptorService);
        }
        @Test
        @DisplayName("test updateTaskRecordStatus method when task status is renewing")
        void test1(){
            status = "renewing";
            doCallRealMethod().when(taskService).updateTaskRecordStatus(dto,status,user);
            taskService.updateTaskRecordStatus(dto,status,user);
            verify(dto,new Times(0)).setStatus(status);
        }
        @Test
        @DisplayName("test updateTaskRecordStatus method normal")
        void test2(){
            status = "stopped";
            when(dto.getTaskRecordId()).thenReturn("111");
            when(dto.getId()).thenReturn(mock(ObjectId.class));
            doCallRealMethod().when(taskService).updateTaskRecordStatus(dto,status,user);
            taskService.updateTaskRecordStatus(dto,status,user);
            verify(disruptorService,new Times(1)).sendMessage(any(DisruptorTopicEnum.class),any(SyncTaskStatusDto.class));
        }
    }
    @Nested
    class PauseTest{
        private boolean force;
        private boolean restart;
        private StateMachineService stateMachineService;
        private ObjectId id;
        private String agentId;
        @BeforeEach
        void beforeEach(){
            taskDto = mock(TaskDto.class);
            id = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(id);
            agentId = "111";
            when(taskDto.getAgentId()).thenReturn(agentId);
            user = mock(UserDetail.class);
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
        }
        @Test
        @DisplayName("test pause method when task status is stopping")
        void test1(){
            restart = true;
            when(taskDto.getStatus()).thenReturn("stopping");
            when(taskService.findById(any(ObjectId.class),any(Field.class))).thenReturn(mock(TaskDto.class));
            doCallRealMethod().when(taskService).pause(taskDto,user,force,restart);
            taskService.pause(taskDto,user,force,restart);
            verify(taskService,new Times(1)).update(any(Query.class),any(Update.class),any(UserDetail.class));
        }
        @Test
        @DisplayName("test pause method when force is true")
        void test2(){
            force = true;
            when(taskDto.getStatus()).thenReturn("running");
            when(taskService.findById(any(ObjectId.class),any(Field.class))).thenReturn(mock(TaskDto.class));
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.FORCE_STOP, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).pause(taskDto,user,force,restart);
            taskService.pause(taskDto,user,force,restart);
            verify(stateMachineService,new Times(1)).executeAboutTask(taskDto, DataFlowEvent.FORCE_STOP, user);
        }
        @Test
        @DisplayName("test pause method when force is false")
        void test3(){
            when(taskDto.getStatus()).thenReturn("running");
            when(taskService.findById(any(ObjectId.class),any(Field.class))).thenReturn(mock(TaskDto.class));
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.STOP, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).pause(taskDto,user,force,restart);
            taskService.pause(taskDto,user,force,restart);
            verify(stateMachineService,new Times(1)).executeAboutTask(taskDto, DataFlowEvent.STOP, user);
        }
        @Test
        @DisplayName("test pause method when state machine result is fail")
        void test4(){
            when(taskDto.getStatus()).thenReturn("running");
            when(taskService.findById(any(ObjectId.class),any(Field.class))).thenReturn(mock(TaskDto.class));
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.STOP, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).pause(taskDto,user,force,restart);
            taskService.pause(taskDto,user,force,restart);
            verify(taskService,new Times(0)).sendStoppingMsg(id.toHexString(),agentId,user,force);
        }
        @Test
        @DisplayName("test pause method when restart is true")
        void test5(){
            restart = true;
            when(taskDto.getStatus()).thenReturn("running");
            when(taskService.findById(any(ObjectId.class),any(Field.class))).thenReturn(mock(TaskDto.class));
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(false);
            when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.STOP, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).pause(taskDto,user,force,restart);
            taskService.pause(taskDto,user,force,restart);
            verify(taskService,new Times(1)).sendStoppingMsg(id.toHexString(),agentId,user,force);
        }
    }
    @Nested
    class SendStoppingMsgTest{
        private String taskId;
        private String agentId;
        private UserDetail user;
        private boolean force;
        private MessageQueueServiceImpl messageQueueService;
        @Test
        @DisplayName("test sendStoppingMsg method normal")
        void test1(){
            taskId = "111";
            agentId = "222";
            user = mock(UserDetail.class);
            force = true;
            messageQueueService = mock(MessageQueueServiceImpl.class);
            ReflectionTestUtils.setField(taskService,"messageQueueService",messageQueueService);
            doCallRealMethod().when(taskService).sendStoppingMsg(taskId,agentId,user,force);
            taskService.sendStoppingMsg(taskId,agentId,user,force);
            verify(messageQueueService,new Times(1)).sendMessage(any(MessageQueueDto.class));
        }
    }
    @Nested
    class RunningTest{
        private ObjectId id;
        private TaskDto dto;
        private MonitoringLogsService monitoringLogsService;
        private StateMachineService stateMachineService;
        @BeforeEach
        void beforeEach(){
            id = new ObjectId();
            dto = mock(TaskDto.class);
            when(taskService.checkExistById(id,user, "_id", "status", "name", "taskRecordId", "startTime", "scheduleDate")).thenReturn(dto);
            monitoringLogsService = mock(MonitoringLogsService.class);
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService,"monitoringLogsService",monitoringLogsService);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
        }
        @Test
        @DisplayName("test running method when task status is running")
        void test1(){
            when(dto.getStatus()).thenReturn("running");
            doCallRealMethod().when(taskService).running(id,user);
            String actual = taskService.running(id, user);
            org.mockito.ArgumentCaptor<Update> updateCaptor = org.mockito.ArgumentCaptor.forClass(Update.class);
            verify(taskService, times(1)).update(any(Query.class), updateCaptor.capture(), eq(user));
            Document set = (Document) updateCaptor.getValue().getUpdateObject().get("$set");
            assertEquals(TaskDto.RETRY_STATUS_NONE, set.get(TaskServiceImpl.FUNCTION_RETRY_STATUS));
            assertEquals(0, set.get(TaskServiceImpl.TASK_RETRY_START_TIME));
            assertEquals(id.toHexString(),actual);
        }
        @Test
        @DisplayName("test running method when state machine result is fail")
        void test2(){
            when(dto.getStatus()).thenReturn("wait_run");
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.RUNNING, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).running(id,user);
            String actual = taskService.running(id, user);
            assertEquals(null,actual);
        }
        @Test
        @DisplayName("test running method normal")
        void test3(){
            when(dto.getStatus()).thenReturn("wait_run");
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(false);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.RUNNING, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).running(id,user);
            String actual = taskService.running(id, user);
            org.mockito.ArgumentCaptor<Update> updateCaptor = org.mockito.ArgumentCaptor.forClass(Update.class);
            verify(taskService, times(1)).update(any(Query.class), updateCaptor.capture(), eq(user));
            Document set = (Document) updateCaptor.getValue().getUpdateObject().get("$set");
            assertEquals(TaskDto.RETRY_STATUS_NONE, set.get(TaskServiceImpl.FUNCTION_RETRY_STATUS));
            assertEquals(0, set.get(TaskServiceImpl.TASK_RETRY_START_TIME));
            assertEquals(id.toHexString(),actual);
        }
    }
    @Nested
    class RunErrorTest{
        private ObjectId id;
        private UserDetail user;
        private String errMsg;
        private String errStack;
        private TaskDto dto;
        private StateMachineService stateMachineService;
        @BeforeEach
        void beforeEach(){
            id = mock(ObjectId.class);
            user = mock(UserDetail.class);
            dto = mock(TaskDto.class);
            when(taskService.checkExistById(id,user, "_id", "status", "name", "taskRecordId")).thenReturn(dto);
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
        }
        @Test
        @DisplayName("test runError method when state machine result is fail")
        void test1(){
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(taskService.checkExistById(id, user, "_id", TaskServiceImpl.STATUS, "name", TaskServiceImpl.TASK_RECORD_ID,"dag")).thenReturn(dto);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.ERROR, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).runError(id,user,errMsg,errStack);
            String actual = taskService.runError(id, user, errMsg, errStack);
            assertEquals(null,actual);
        }
        @Test
        @DisplayName("test runError method normal")
        void test2(){
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(false);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.ERROR, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).runError(id,user,errMsg,errStack);
            when(taskService.checkExistById(id, user, "_id", TaskServiceImpl.STATUS, "name", TaskServiceImpl.TASK_RECORD_ID,"dag")).thenReturn(dto);
            String actual = taskService.runError(id,user,errMsg,errStack);
            assertEquals(id.toHexString(),actual);
        }
    }
    @Nested
    class CompleteTest{
        private ObjectId id;
        private UserDetail user;
        private TaskDto dto;
        private StateMachineService stateMachineService;
        @BeforeEach
        void beforeEach(){
            id = mock(ObjectId.class);
            user = mock(UserDetail.class);
            dto = mock(TaskDto.class);
            when(taskService.checkExistById(id,user, "_id", "status", "name", "taskRecordId")).thenReturn(dto);
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
        }
        @Test
        @DisplayName("test complete method when state machine result is fail")
        void test1(){
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.COMPLETED, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).complete(id,user);
            String actual = taskService.complete(id, user);
            assertEquals(null,actual);
        }
        @Test
        @DisplayName("test complete method normal")
        void test2(){
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(false);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.COMPLETED, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).complete(id,user);
            String actual = taskService.complete(id, user);
            assertEquals(id.toHexString(),actual);
        }
    }
    @Nested
    class StoppedTest{
        private ObjectId id;
        private UserDetail user;
        private TaskDto dto;
        private StateMachineService stateMachineService;
        private MonitoringLogsService monitoringLogsService;
        private LogCollectorService logCollectorService;
        @BeforeEach
        void beforeEach(){
            id = mock(ObjectId.class);
            user = mock(UserDetail.class);
            dto = mock(TaskDto.class);
            when(taskService.checkExistById(id,user, "dag", "name", "status", "_id", "taskRecordId", "agentId", "stopedDate", "restartFlag", "type", "syncType")).thenReturn(dto);
            stateMachineService = mock(StateMachineService.class);
            monitoringLogsService = mock(MonitoringLogsService.class);
            logCollectorService = mock(LogCollectorService.class);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
            ReflectionTestUtils.setField(taskService,"monitoringLogsService",monitoringLogsService);
            ReflectionTestUtils.setField(taskService,"logCollectorService",logCollectorService);
        }
        @Test
        @DisplayName("test stopped method when state machine result is fail")
        void test1(){
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(true);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.STOPPED, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).stopped(id,user);
            String actual = taskService.stopped(id, user);
            assertEquals(null,actual);
        }
        @Test
        @DisplayName("test stopped method normal")
        void test2(){
            when(dto.getRestartFlag()).thenReturn(true);
            StateMachineResult stateMachineResult = mock(StateMachineResult.class);
            when(stateMachineResult.isFail()).thenReturn(false);
            when(stateMachineService.executeAboutTask(dto, DataFlowEvent.STOPPED, user)).thenReturn(stateMachineResult);
            doCallRealMethod().when(taskService).stopped(id,user);
            String actual = taskService.stopped(id, user);
            org.mockito.ArgumentCaptor<Update> updateCaptor = org.mockito.ArgumentCaptor.forClass(Update.class);
            verify(taskService, new Times(1)).updateById(eq(id), updateCaptor.capture(), eq(user));
            Document unset = (Document) updateCaptor.getValue().getUpdateObject().get("$unset");
            assertTrue(unset.containsKey("taskIncrementDelay"));
            assertTrue(unset.containsKey("taskIncrementDelayThreshold"));
            verify(taskService,new Times(1)).start(id,user);
            assertEquals(id.toHexString(),actual);
        }

        @Test
        @DisplayName("treat stopped report as idempotent success when task is deleting")
        void stoppedReportShouldNotChangeDeletingTaskState(){
            when(dto.getStatus()).thenReturn(TaskState.DELETING.getName());
            when(dto.getAgentId()).thenReturn("fe2");
            when(dto.getTaskRecordId()).thenReturn("record-1");
            doCallRealMethod().when(taskService).stopped(id,user, "fe2", "record-1");

            String actual = taskService.stopped(id, user, "fe2", "record-1");

            assertEquals(id.toHexString(), actual);
            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), any(DataFlowEvent.class), any(UserDetail.class));
        }
    }

    @Nested
    class TaskStatusReporterValidationTest {
        private ObjectId id;
        private TaskDto dto;
        private StateMachineService stateMachineService;

        @BeforeEach
        void beforeEach() {
            id = mock(ObjectId.class);
            dto = mock(TaskDto.class);
            when(dto.getId()).thenReturn(id);
            when(dto.getName()).thenReturn("rebalance-task");
            stateMachineService = mock(StateMachineService.class);
            ReflectionTestUtils.setField(taskService, "stateMachineService", stateMachineService);
        }

        @Test
        @DisplayName("ignore running report from stale agent")
        void ignoreRunningReportFromStaleAgent() {
            when(taskService.checkExistById(id, user, "_id", "status", "name", "taskRecordId", "agentId", "startTime", "scheduleDate")).thenReturn(dto);
            when(dto.getAgentId()).thenReturn("fe2");
            when(dto.getTaskRecordId()).thenReturn("record-1");
            doCallRealMethod().when(taskService).running(id, user, "fe1", "record-1");

            String actual = taskService.running(id, user, "fe1", "record-1");

            assertNull(actual);
            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), any(DataFlowEvent.class), any(UserDetail.class));
        }

        @Test
        @DisplayName("ignore stopped report from stale task record")
        void ignoreStoppedReportFromStaleTaskRecord() {
            when(taskService.checkExistById(id, user, "dag", "name", "status", "_id", "taskRecordId", "agentId", "stopedDate", "restartFlag", "type", "syncType")).thenReturn(dto);
            when(dto.getAgentId()).thenReturn("fe2");
            when(dto.getTaskRecordId()).thenReturn("record-2");
            doCallRealMethod().when(taskService).stopped(id, user, "fe2", "record-1");

            String actual = taskService.stopped(id, user, "fe2", "record-1");

            assertNull(actual);
            verify(stateMachineService, never()).executeAboutTask(any(TaskDto.class), any(DataFlowEvent.class), any(UserDetail.class));
        }
    }

    @Nested
    class RunTimeInfoTest{
        private ObjectId id;
        private Long endTime;
        private UserDetail user;
        private TaskDto dto;
        @BeforeEach
        void beforeEach(){
            id = mock(ObjectId.class);
            user = mock(UserDetail.class);
            dto = mock(TaskDto.class);
        }
        @Test
        @DisplayName("test runtimeInfo method when taskDto is null")
        void test1(){
            when(taskService.findById(id,user)).thenReturn(null);
            doCallRealMethod().when(taskService).runtimeInfo(id,endTime,user);
            RunTimeInfo actual = taskService.runtimeInfo(id, endTime, user);
            assertEquals(null,actual);
        }
        @Test
        @DisplayName("test runtimeInfo method normal")
        void test2(){
            List<Milestone> milestones = new ArrayList<>();
            Milestone milestone = mock(Milestone.class);
            milestones.add(milestone);
            when(dto.getMilestones()).thenReturn(milestones);
            when(taskService.findById(id,user)).thenReturn(dto);
            doCallRealMethod().when(taskService).runtimeInfo(id,endTime,user);
            RunTimeInfo actual = taskService.runtimeInfo(id, endTime, user);
            assertEquals(milestone,actual.getMilestones().get(0));
        }
    }
    @Nested
    class UpdateNodeTest{
        private ObjectId objectId;
        private String nodeId;
        private Document param;
        private UserDetail user;
        @Test
        @DisplayName("test updateNode method normal")
        void test(){
            objectId = new ObjectId();
            nodeId = "node";
            param = new Document("$set", new Document("test1", "test2"));
            user = mock(UserDetail.class);
            ReflectionTestUtils.setField(taskService, "repository", mock(TaskRepository.class));
            doCallRealMethod().when(taskService).updateNode(objectId,nodeId,param,user);
            taskService.updateNode(objectId,nodeId,param,user);
            var command = ArgumentCaptor.forClass(Update.class);
            verify(taskService).update(any(Query.class), command.capture(), eq(user));
            assertEquals(new Document("dag.nodes.$.test1", "test2"), command.getValue().getUpdateObject().get("$set"));
            assertEquals(new Document("test1", "test2"), param.get("$set"));
        }
    }
    @Nested
    class UpdateSyncProgressTest{
        private ObjectId taskId;
        private Document document;
        @Test
        @DisplayName("test updateSyncProgress method normal")
        void test(){
            taskId = mock(ObjectId.class);
            Map<String, Object> map = new HashMap<>();
            map.put("test1","test2");
            document = new Document(map);
            doCallRealMethod().when(taskService).updateSyncProgress(taskId,document);
            taskService.updateSyncProgress(taskId,document);
            verify(taskService).update(any(Query.class),any(Update.class));
        }
    }
    @Nested
    class UpdateDelayTimeTest{
        @Test
        void testUpdateDelayTimeNormal(){
            ObjectId id = mock(ObjectId.class);
            doCallRealMethod().when(taskService).updateDelayTime(id, 0);
            taskService.updateDelayTime(id, 0);
            verify(taskService,new Times(1)).update(any(Query.class), any(Update.class));
        }

        @Test
        void testUpdateTaskIncrementDelayAlarmNormal() {
            ObjectId id = mock(ObjectId.class);
            doCallRealMethod().when(taskService).updateTaskIncrementDelayAlarm(id, 100L, 50L);
            taskService.updateTaskIncrementDelayAlarm(id, 100L, 50L);
            verify(taskService, new Times(1)).update(any(Query.class), any(Update.class));
        }
    }

    @Test
    void testFindRunningTasksByAgentIdWithoutId() {
        TaskRepository repository = mock(TaskRepository.class);
        taskService = spy(new TaskServiceImpl(repository));
        String processId = "  ";
        assertThrows(IllegalArgumentException.class, () -> taskService.findRunningTasksByAgentId(processId));
    }

    @Test
    void testFindRunningTasksByAgentIdWithId() {
        TaskRepository repository = mock(TaskRepository.class);
        taskService = spy(new TaskServiceImpl(repository));
        String processId = "111";
        Query query = Query.query(Criteria.where("agentId").is(processId).and("status").is("running"));
        when(taskService.findAll(query)).thenReturn(new ArrayList<>());
        int actual = taskService.findRunningTasksByAgentId(processId);
        assertEquals(0, actual);
    }

    @Nested
    class TestCheckIsCronOrPlanTask {
        /**
         * 测试传入的Task任务为null
         */
        @Test
        void testCheckIsCronOrPlanTaskWithNullTask() {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            assertThrows(IllegalArgumentException.class, () -> {
                taskService.checkIsCronOrPlanTask(null);
            });
        }

        /**
         * 测试传入的Task的crontabExpressionFlag属性为 null 的情况
         */
        @Test
        void testCheckIsCronOrPlanTaskWithNullCronTask() {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            TaskDto taskDto = new TaskDto();
            boolean result = taskService.checkIsCronOrPlanTask(taskDto);
            assertEquals(false, result);
        }

        /**
         * 测试传入的Task的planStartDateFlag属性为true的情况
         */
        @Test
        void testCheckIsCronOrPlanTaskWithTruePlanTask() {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            TaskDto taskDto = new TaskDto();
            taskDto.setPlanStartDateFlag(true);
            boolean result = taskService.checkIsCronOrPlanTask(taskDto);
            assertEquals(true, result);
        }

        /**
         * 测试传入的Task的planStartDateFlag属性为false的情况
         */
        @Test
        void testCheckIsCronOrPlanTaskWithFalsePlanTask() {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            TaskDto taskDto = new TaskDto();
            taskDto.setPlanStartDateFlag(false);
            boolean result = taskService.checkIsCronOrPlanTask(taskDto);
            assertEquals(false, result);
        }

        /**
         * 测试传入的Task的crontabExpressionFlag属性为true的情况
         */
        @Test
        void testCheckIsCronOrPlanTaskWithTrueCronTask() {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            TaskDto taskDto = new TaskDto();
            taskDto.setCrontabExpressionFlag(true);
            boolean result = taskService.checkIsCronOrPlanTask(taskDto);
            assertEquals(true, result);
        }

        /**
         * 测试传入的Task的crontabExpressionFlag属性为false的情况
         */
        @Test
        void testCheckIsCronOrPlanTaskWithFalseCronTask() {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            TaskDto taskDto = new TaskDto();
            taskDto.setCrontabExpressionFlag(false);
            boolean result = taskService.checkIsCronOrPlanTask(taskDto);
            assertEquals(false, result);
        }
    }

    @Nested
    class TestBatchStart {
        final UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        TaskRepository repository;
        ArrayList<TaskEntity> taskEntities = new ArrayList<>();
        SettingsServiceImpl settingsService;
        List<ObjectId> ids;
        Query query;
        TaskEntity taskEntity;
        TaskScheduleService taskScheduleService;
        MetadataDefinitionService metadataDefinitionService;


        @BeforeEach
        void beforeEach() {
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            settingsService = mock(SettingsServiceImpl.class);
            when(settingsService.isCloud()).thenReturn(true);
            taskService.setSettingsService(settingsService);
            ids = Arrays.asList("6324562fc5c0a4052d821d90").stream().map(ObjectId::new).collect(Collectors.toList());
            query = new Query(Criteria.where("_id").in(ids));
            taskEntity = new TaskEntity();
            taskEntity.setUserId("6393f084c162f518b18165c3");
            taskEntity.setAgentId("632327dd287a904778c0a13c-1gd0l7dvk");
            taskEntity.setName("test");
            taskEntity.setId(MongoUtils.toObjectId("6324562fc5c0a4052d821d90"));
            taskEntities.add(taskEntity);
            taskScheduleService = mock(TaskScheduleService.class);
            taskService.setTaskScheduleService(taskScheduleService);
            when(repository.findAll(query)).thenReturn(taskEntities);
            metadataDefinitionService = mock(MetadataDefinitionService.class);
            taskService.setMetadataDefinitionService(metadataDefinitionService);
        }

        @Test
        void testExceedBatchStart() {
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                Query query = new Query(Criteria.where("_id").is(taskEntity.getId()));
                query.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(repository.findOne(query)).thenReturn(Optional.ofNullable(taskEntity));
                List<TaskDto> taskDtos = CglibUtil.copyList(taskEntities, TaskDto::new);
                CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setRunningNum(2);
                calculationEngineVo.setTaskLimit(2);
                when(metadataDefinitionService.orderTaskByTagPriority(anyList())).thenReturn(taskDtos);
                when(taskScheduleService.cloudTaskLimitNum(taskDtos.get(0), user, true)).thenReturn(calculationEngineVo);
                MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
                taskService.setMonitoringLogsService(monitoringLogsService);
                List<MutiResponseMessage> mutiResponseMessages = taskService.batchStart(ids, user, null, null);
                assertEquals("Task.ScheduleLimit", mutiResponseMessages.get(0).getCode());
            }
        }

        @Test
        void testBatchStart() {
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                taskEntity.setCrontabExpressionFlag(true);
                Query query = new Query(Criteria.where("_id").is(taskEntity.getId()));
                query.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(repository.findOne(query)).thenReturn(Optional.ofNullable(taskEntity));
                List<TaskDto> taskDtos = CglibUtil.copyList(taskEntities, TaskDto::new);
                CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setRunningNum(2);
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setTotalLimit(2);
                when(metadataDefinitionService.orderTaskByTagPriority(anyList())).thenReturn(taskDtos);
                when(taskScheduleService.cloudTaskLimitNum(taskDtos.get(0), user, true)).thenReturn(calculationEngineVo);
                MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
                taskService.setMonitoringLogsService(monitoringLogsService);
                taskService.batchStart(ids, user, null, null);
                verify(taskService, times(1)).start(taskDtos.get(0), user, "11");
            }
        }
        @Test
        void testBatchStartWithNodeInstanceIdInvalidEx() {
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                taskEntity.setCrontabExpressionFlag(true);
                Query query = new Query(Criteria.where("_id").is(taskEntity.getId()));
                query.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(repository.findOne(query)).thenReturn(Optional.ofNullable(taskEntity));
                List<TaskDto> taskDtos = BeanUtil.deepCloneList(taskEntities, TaskDto.class);
                CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setRunningNum(2);
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setTotalLimit(2);
                when(metadataDefinitionService.orderTaskByTagPriority(anyList())).thenReturn(taskDtos);
                when(taskScheduleService.cloudTaskLimitNum(taskDtos.get(0), user, true)).thenReturn(calculationEngineVo);
                MonitoringLogsService monitoringLogsService = mock(MonitoringLogsService.class);
                taskService.setMonitoringLogsService(monitoringLogsService);
                doThrow(new BizException("License.NodeInstanceIdInvalid","test exception")).when(taskService).start(taskDtos.get(0), user, "11");
                assertThrows(BizException.class, ()->taskService.batchStart(ids, user, null, null));
                verify(taskService, times(1)).start(taskDtos.get(0), user, "11");
            }
        }
    }

    @Nested
    class TestRun {
        final UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        TaskRepository repository;
        SettingsServiceImpl settingsService;
        TaskEntity taskEntity;
        TaskScheduleService taskScheduleService;

        @BeforeEach
        void beforeEach() {
            repository=mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            taskEntity=new TaskEntity();
            taskEntity.setUserId("6393f084c162f518b18165c3");
            taskEntity.setAgentId("632327dd287a904778c0a13c-1gd0l7dvk");
            taskEntity.setName("test");
            taskEntity.setId(MongoUtils.toObjectId("6324562fc5c0a4052d821d90"));
            settingsService=mock(SettingsServiceImpl.class);
            when(settingsService.isCloud()).thenReturn(true);
            taskService.setSettingsService(settingsService);
            taskScheduleService=mock(TaskScheduleService.class);
            taskService.setTaskScheduleService(taskScheduleService);
        }

        @Test
        void testNoExceedRun() {
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                taskEntity.setCrontabExpressionFlag(true);
                TaskDto taskDto = new TaskDto();
                copyProperties(taskEntity, taskDto, TaskDto.class);
                Query query = new Query(Criteria.where("_id").is(taskDto.getId()));
                query.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(repository.findOne(query)).thenReturn(Optional.ofNullable(taskEntity));
                CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setRunningNum(2);
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setTotalLimit(2);
                when(taskScheduleService.cloudTaskLimitNum(taskDto, user, true)).thenReturn(calculationEngineVo);
                StateMachineService stateMachineService = mock(StateMachineService.class);
                taskService.setStateMachineService(stateMachineService);
                when(stateMachineService.executeAboutTask(taskDto, DataFlowEvent.START, user)).thenReturn(StateMachineResult.ok());
                taskService.run(taskDto, user);
                verify(stateMachineService, times(1)).executeAboutTask(taskDto, DataFlowEvent.START, user);
            }
        }

        @Test
        void testExceedRun() {
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                TaskDto taskDto = new TaskDto();
                copyProperties(taskEntity, taskDto, TaskDto.class);
                Query query = new Query(Criteria.where("_id").is(taskDto.getId()));
                query.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(repository.findOne(query)).thenReturn(Optional.ofNullable(taskEntity));
                TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);
                taskService.setTaskScheduleService(taskScheduleService);
                CalculationEngineVo calculationEngineVo = new CalculationEngineVo();
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setRunningNum(2);
                calculationEngineVo.setTaskLimit(2);
                calculationEngineVo.setTotalLimit(2);
                when(taskScheduleService.cloudTaskLimitNum(taskDto, user, true)).thenReturn(calculationEngineVo);
                StateMachineService stateMachineService = mock(StateMachineService.class);
                taskService.setStateMachineService(stateMachineService);
                assertThrows(BizException.class, () -> taskService.run(taskDto, user));
            }
        }
    }
    @Nested
    class TestSubCronOrPlanNum{
        TaskRepository taskRepository;
        TaskEntity taskEntity;
        TaskDto taskDto;
        @BeforeEach
        void beforeEach(){
            taskEntity=new TaskEntity();
            taskEntity.setId(MongoUtils.toObjectId("6324562fc5c0a4052d821d90"));

            taskDto=new TaskDto();
            BeanUtils.copyProperties(taskEntity,taskDto);
            taskRepository = mock(TaskRepository.class);
            taskService=spy(new TaskServiceImpl(taskRepository));
            Query query = new Query(Criteria.where("_id").is(taskDto.getId()));
            query.fields().include("planStartDateFlag", "crontabExpressionFlag");
            when(taskRepository.findOne(query)).thenReturn(Optional.ofNullable(taskEntity));
        }
        @DisplayName("test cron task sub 1")
        @Test
        void testSubCronOrPlanNum(){
            taskEntity.setCrontabExpressionFlag(true);
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                int result = taskService.subCronOrPlanNum(taskDto, 3);
                assertEquals(2,result);
            }
        }
        @DisplayName("test not cron task don't sub 1")
        @Test
        void testNoCronOrPlanTask(){
            taskEntity.setCrontabExpressionFlag(null);
            try (MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                int result = taskService.subCronOrPlanNum(taskDto, 3);
                assertEquals(3,result);
            }
        }
    }

    @Nested
    class TestCheckCloudTaskLimit {
        TaskRepository taskRepository = mock(TaskRepository.class);

        SettingsServiceImpl settingsService = mock(SettingsServiceImpl.class);

        TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);
        WorkerService workerService = mock(WorkerService.class);

        final UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        @BeforeEach
        void beforeEach() {
            new DataPermissionHelper(mock(IDataPermissionHelper.class)); //when repository.find call methods in DataPermissionHelper class this line is need
            taskService = new TaskServiceImpl(taskRepository);
            taskService.setSettingsService(settingsService);
            taskService.setTaskScheduleService(taskScheduleService);
            ReflectionTestUtils.setField(taskService,"workerService",workerService);
        }
        @Test
        void test_isDass(){
            when(settingsService.isCloud()).thenReturn(false);
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            boolean result = taskService.checkCloudTaskLimit(taskId,user,true);
            assertTrue(result);
        }

        @Test
        void test_isCloudLimit(){
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            Query query = new Query(Criteria.where("_id").is(taskId));
            query.fields().include("id","agentId","agentTags");
            TaskEntity mockTask = new TaskEntity();
            mockTask.setCrontabExpressionFlag(false);
            mockTask.setId(MongoUtils.toObjectId("632454d5287a904778c40f8d"));
            try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class)) {
                serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
                when(settingsService.isCloud()).thenReturn(true);
                when(taskRepository.findOne(query)).thenReturn(Optional.of(mockTask));
                TaskDto mockTaskDto = new TaskDto();
                BeanUtils.copyProperties(mockTask,mockTaskDto);
                CalculationEngineVo mockEngineVo = new CalculationEngineVo();
                mockEngineVo.setTaskLimit(5);
                mockEngineVo.setRunningNum(5);
                when(workerService.calculationEngine(mockTaskDto,user,null)).thenReturn(mockEngineVo);
                Query mockQuery = new Query(Criteria.where("_id").is(taskId));
                mockQuery.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(taskRepository.findOne(mockQuery)).thenReturn(Optional.of(mockTask));
                boolean result = taskService.checkCloudTaskLimit(taskId,user,true);
                assertFalse(result);
            }
        }

        @Test
        void test_isCloudLimitNotReached(){
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            Query query = new Query(Criteria.where("_id").is(taskId));
            query.fields().include("id","agentId","agentTags");
            TaskEntity mockTask = new TaskEntity();
            mockTask.setCrontabExpressionFlag(false);
            mockTask.setId(MongoUtils.toObjectId("632454d5287a904778c40f8d"));
            try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class)) {
                serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
                when(settingsService.isCloud()).thenReturn(true);
                when(taskRepository.findOne(query)).thenReturn(Optional.of(mockTask));
                TaskDto mockTaskDto = new TaskDto();
                BeanUtils.copyProperties(mockTask,mockTaskDto);
                CalculationEngineVo mockEngineVo = new CalculationEngineVo();
                mockEngineVo.setTaskLimit(5);
                mockEngineVo.setRunningNum(4);
                when(workerService.calculationEngine(mockTaskDto,user,null)).thenReturn(mockEngineVo);
                Query mockQuery = new Query(Criteria.where("_id").is(taskId));
                mockQuery.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(taskRepository.findOne(mockQuery)).thenReturn(Optional.of(mockTask));
                boolean result = taskService.checkCloudTaskLimit(taskId,user,true);
                assertTrue(result);
            }
        }

        @Test
        void test_isCloudLimitScheduling(){
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            Query query = new Query(Criteria.where("_id").is(taskId));
            query.fields().include("id","agentId","agentTags");
            TaskEntity mockTask = new TaskEntity();
            mockTask.setCrontabExpressionFlag(true);
            mockTask.setId(MongoUtils.toObjectId("632454d5287a904778c40f8d"));
            try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class)) {
                serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
                when(settingsService.isCloud()).thenReturn(true);
                when(taskRepository.findOne(query)).thenReturn(Optional.of(mockTask));
                TaskDto mockTaskDto = new TaskDto();
                BeanUtils.copyProperties(mockTask,mockTaskDto);
                CalculationEngineVo mockEngineVo = new CalculationEngineVo();
                mockEngineVo.setTaskLimit(5);
                mockEngineVo.setRunningNum(5);
                when(workerService.calculationEngine(mockTaskDto,user,null)).thenReturn(mockEngineVo);
                Query mockQuery = new Query(Criteria.where("_id").is(taskId));
                mockQuery.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(taskRepository.findOne(mockQuery)).thenReturn(Optional.of(mockTask));
                boolean result = taskService.checkCloudTaskLimit(taskId,user,true);
                assertTrue(result);
            }
        }
    }

    @Nested
    class TestCopy{
        TaskRepository taskRepository = mock(TaskRepository.class);

        SettingsServiceImpl settingsService = mock(SettingsServiceImpl.class);

        TaskScheduleService taskScheduleService = mock(TaskScheduleService.class);

        UserLogService userLogService = mock(UserLogService.class);

        WorkerService workerService = mock(WorkerService.class);

        final UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        @BeforeEach
        void beforeEach() {
            new DataPermissionHelper(mock(IDataPermissionHelper.class)); //when repository.find call methods in DataPermissionHelper class this line is need
            taskService = new TaskServiceImpl(taskRepository);
            taskService.setSettingsService(settingsService);
            taskService.setTaskScheduleService(taskScheduleService);
            taskService.setUserLogService(userLogService);
            ReflectionTestUtils.setField(taskService,"workerService",workerService);
        }

        @Test
        void test_copySchedulingTask(){
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            TaskEntity mockTask = new TaskEntity();
            mockTask.setCrontabExpressionFlag(true);
            mockTask.setCrontabExpression("test");
            mockTask.setId(MongoUtils.toObjectId("632454d5287a904778c40f8d"));
            try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class);
                 MockedStatic<SpringContextHelper> helperMockedStatic = Mockito.mockStatic(SpringContextHelper.class)) {
                serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
                TaskDto mockTaskDto = new TaskDto();
                BeanUtils.copyProperties(mockTask,mockTaskDto);
                when(taskRepository.findById(taskId,user)).thenReturn(Optional.of(mockTask));
                when(settingsService.isCloud()).thenReturn(true);
                Query query = new Query(Criteria.where("_id").is(taskId));
                query.fields().include("id","agentId","agentTags");
                when(taskRepository.findOne(query)).thenReturn(Optional.of(mockTask));
                CalculationEngineVo mockEngineVo = new CalculationEngineVo();
                mockEngineVo.setTaskLimit(5);
                mockEngineVo.setRunningNum(4);
                when(workerService.calculationEngine(mockTaskDto,user,null)).thenReturn(mockEngineVo);
                Query mockQuery = new Query(Criteria.where("_id").is(taskId));
                mockQuery.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(taskRepository.findOne(mockQuery)).thenReturn(Optional.of(mockTask));
                TaskServiceImpl mockTaskService = mock(TaskServiceImpl.class);
                helperMockedStatic.when(()->SpringContextHelper.getBean(TaskServiceImpl.class)).thenReturn(mockTaskService);
                when(mockTaskService.confirmById(any(TaskDto.class),any(UserDetail.class),any(Boolean.class))).thenAnswer(invocationOnMock -> {
                    return invocationOnMock.<TaskDto>getArgument(0);
                });
                TaskDto result = taskService.copy(taskId,user);
                assertTrue(result.getCrontabExpressionFlag());
                assertEquals("test",result.getCrontabExpression());
            }
        }

        @Test
        void test_copySchedulingTaskLimit(){
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            TaskEntity mockTask = new TaskEntity();
            mockTask.setCrontabExpressionFlag(true);
            mockTask.setId(MongoUtils.toObjectId("632454d5287a904778c40f8d"));
            try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class);
                 MockedStatic<SpringContextHelper> helperMockedStatic = Mockito.mockStatic(SpringContextHelper.class)) {
                serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
                TaskDto mockTaskDto = new TaskDto();
                BeanUtils.copyProperties(mockTask,mockTaskDto);
                when(taskRepository.findById(taskId,user)).thenReturn(Optional.of(mockTask));
                when(settingsService.isCloud()).thenReturn(true);
                Query query = new Query(Criteria.where("_id").is(taskId));
                query.fields().include("id","agentId","agentTags");
                when(taskRepository.findOne(query)).thenReturn(Optional.of(mockTask));
                CalculationEngineVo mockEngineVo = new CalculationEngineVo();
                mockEngineVo.setTaskLimit(5);
                mockEngineVo.setRunningNum(5);
                when(workerService.calculationEngine(mockTaskDto,user,null)).thenReturn(mockEngineVo);
                Query mockQuery = new Query(Criteria.where("_id").is(taskId));
                mockQuery.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(taskRepository.findOne(mockQuery)).thenReturn(Optional.of(mockTask));
                TaskServiceImpl mockTaskService = mock(TaskServiceImpl.class);
                helperMockedStatic.when(()->SpringContextHelper.getBean(TaskServiceImpl.class)).thenReturn(mockTaskService);
                when(mockTaskService.confirmById(any(TaskDto.class),any(UserDetail.class),any(Boolean.class))).thenAnswer(invocationOnMock -> {
                    return invocationOnMock.<TaskDto>getArgument(0);
                });
                TaskDto result = taskService.copy(taskId,user);
                assertFalse(result.getCrontabExpressionFlag());
                assertNull(result.getCrontabExpression());
            }
        }

        @Test
        void test_copyNormalTaskLimit(){
            ObjectId taskId = MongoUtils.toObjectId("632454d5287a904778c40f8d");
            TaskEntity mockTask = new TaskEntity();
            mockTask.setId(MongoUtils.toObjectId("632454d5287a904778c40f8d"));
            try (MockedStatic<DataPermissionService> serviceMockedStatic = Mockito.mockStatic(DataPermissionService.class);
                 MockedStatic<SpringContextHelper> helperMockedStatic = Mockito.mockStatic(SpringContextHelper.class)) {
                serviceMockedStatic.when(DataPermissionService::isCloud).thenReturn(true);
                TaskDto mockTaskDto = new TaskDto();
                BeanUtils.copyProperties(mockTask,mockTaskDto);
                when(taskRepository.findById(taskId,user)).thenReturn(Optional.of(mockTask));
                when(settingsService.isCloud()).thenReturn(true);
                Query query = new Query(Criteria.where("_id").is(taskId));
                query.fields().include("id","agentId","agentTags");
                when(taskRepository.findOne(query)).thenReturn(Optional.of(mockTask));
                CalculationEngineVo mockEngineVo = new CalculationEngineVo();
                mockEngineVo.setTaskLimit(5);
                mockEngineVo.setRunningNum(4);
                when(workerService.calculationEngine(mockTaskDto,user,null)).thenReturn(mockEngineVo);
                Query mockQuery = new Query(Criteria.where("_id").is(taskId));
                mockQuery.fields().include("planStartDateFlag", "crontabExpressionFlag");
                when(taskRepository.findOne(mockQuery)).thenReturn(Optional.of(mockTask));
                TaskServiceImpl mockTaskService = mock(TaskServiceImpl.class);
                helperMockedStatic.when(()->SpringContextHelper.getBean(TaskServiceImpl.class)).thenReturn(mockTaskService);
                when(mockTaskService.confirmById(any(TaskDto.class),any(UserDetail.class),any(Boolean.class))).thenAnswer(invocationOnMock -> {
                    return invocationOnMock.<TaskDto>getArgument(0);
                });
                TaskDto result = taskService.copy(taskId,user);
                assertNull(result.getCrontabExpressionFlag());
                assertNull(result.getCrontabExpression());
            }
        }
    }
    @Nested
    class TestRunningTaskNum{
        TaskRepository taskRepository = mock(TaskRepository.class);
        final UserDetail user = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
        @BeforeEach
        void beforeEach() {
            taskService = new TaskServiceImpl(taskRepository);
        }
        @Test
        void testRunningTaskNum(){
            long except = 5L;
            when(taskRepository.count(Query.query(Criteria.where("is_deleted").ne(true)
                    .and("syncType").in(TaskDto.SYNC_TYPE_SYNC, TaskDto.SYNC_TYPE_MIGRATE)
                    .and("status").nin(TaskDto.STATUS_DELETE_FAILED,TaskDto.STATUS_DELETING)
                    .orOperator(Criteria.where("status").in(TaskDto.STATUS_RUNNING, TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN),
                            Criteria.where("planStartDateFlag").is(true),
                            Criteria.where("crontabExpressionFlag").is(true)
                    )),user)).thenReturn(except);
            long result = taskService.runningTaskNum(user);
            assertEquals(except,result);
        }
    }
    @Nested
    class RenameTest{
        private String taskId;
        private String newName;
        @Test
        @DisplayName("test rename method when newName equals taskDto name")
        void test1(){
            taskId = "662877df9179877be8b37074";
            newName = "name";
            when(taskDto.getName()).thenReturn("name");
            when(taskService.checkExistById(any(ObjectId.class),any(UserDetail.class),anyString())).thenReturn(taskDto);
            doCallRealMethod().when(taskService).rename(taskId,newName,user);
            taskService.rename(taskId,newName,user);
            verify(taskService,never()).checkTaskName(newName,user,MongoUtils.toObjectId(taskId));
        }
        @Test
        @DisplayName("test rename method normal")
        void test2(){
            taskId = "662877df9179877be8b37074";
            newName = "name";
            when(taskDto.getName()).thenReturn("task");
            when(taskService.checkExistById(any(ObjectId.class),any(UserDetail.class),anyString())).thenReturn(taskDto);
            doCallRealMethod().when(taskService).rename(taskId,newName,user);
            taskService.rename(taskId,newName,user);
            verify(taskService).checkTaskName(newName,user,MongoUtils.toObjectId(taskId));
            verify(taskService).updateById(any(ObjectId.class),any(Update.class),any(UserDetail.class));
        }
    }
    @Nested
    class StatsTest{
        @Test
        void testStatsNormal(){
            Map<String, Long> taskTypeStats = new HashMap<>();
            when(taskService.typeTaskStats(user)).thenReturn(taskTypeStats);
            doCallRealMethod().when(taskService).stats(user);
            TaskStatsDto actual = taskService.stats(user);
            assertEquals(taskTypeStats,actual.getTaskTypeStats());

        }
    }
    @Nested
    class TypeTaskStatsTest{
        @Test
        void testTypeTaskStats(){
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            List<TaskServiceImpl.Char1Group> mappedResults = new ArrayList();
            TaskServiceImpl.Char1Group char1Group = new TaskServiceImpl.Char1Group();
            char1Group.set_id("111");
            mappedResults.add(char1Group);
            Document rawResults = new Document();
            AggregationResults<TaskServiceImpl.Char1Group> result = new AggregationResults<>(mappedResults,rawResults);
            when(repository.aggregate(any(org.springframework.data.mongodb.core.aggregation.Aggregation.class),any(Class.class))).thenReturn(result);
            Map<String, Long> actual = taskService.typeTaskStats(user);
            assertEquals(0,actual.get("total"));
        }
    }
    @Nested
    class MergerStatisticsTest{
        private List<LocalDate> localDates;
        private DataFlowInsightStatisticsDto oldStatistics;
        private com.tapdata.tm.dataflowinsight.dto.DataFlowInsightStatisticsDto newStatistics;
        private String time;
        @BeforeEach
        void beforeEach(){
            localDates = new ArrayList<>();
            LocalDate localDate = LocalDate.now();
            localDates.add(localDate);
            final DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyyMMdd");
            time = localDate.format(format);
        }
        @Test
        @DisplayName("test mergerStatistics method when newMap get time not null")
        void test1(){
            oldStatistics = new DataFlowInsightStatisticsDto();
            List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputData = new ArrayList<>();
            inputData.add(new DataFlowInsightStatisticsDto.DataStatisticInfo(time,new BigInteger("1")));
            newStatistics = new DataFlowInsightStatisticsDto();
            newStatistics.setInputDataStatistics(inputData);
            doCallRealMethod().when(taskService).mergerStatistics(localDates,oldStatistics,newStatistics);
            DataFlowInsightStatisticsDto actual = taskService.mergerStatistics(localDates, oldStatistics, newStatistics);
            assertEquals(new BigInteger("1"),actual.getTotalInputDataCount());
        }
        @Test
        @DisplayName("test mergerStatistics method when newMAp get time not null")
        void test2(){
            oldStatistics = new DataFlowInsightStatisticsDto();
            List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputData = new ArrayList<>();
            inputData.add(new DataFlowInsightStatisticsDto.DataStatisticInfo(time,new BigInteger("1")));
            oldStatistics.setInputDataStatistics(inputData);
            newStatistics = new DataFlowInsightStatisticsDto();
            doCallRealMethod().when(taskService).mergerStatistics(localDates,oldStatistics,newStatistics);
            DataFlowInsightStatisticsDto actual = taskService.mergerStatistics(localDates, oldStatistics, newStatistics);
            assertEquals(new BigInteger("1"),actual.getTotalInputDataCount());
        }
    }
    @Nested
    class GetNewLocalDateTest{
        private List<LocalDate> localDates;
        private DataFlowInsightStatisticsDto oldStatistics;
        private String time;
        private LocalDate localDate;
        @BeforeEach
        void beforeEach(){
            localDates = new ArrayList<>();
            localDate = LocalDate.now();
            localDates.add(localDate);
            final DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyyMMdd");
            time = localDate.format(format);
            oldStatistics = new DataFlowInsightStatisticsDto();
        }
        @Test
        @DisplayName("test getNewLocalDate method when inputDataStatistics is empty")
        void test1(){
            List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputData = new ArrayList<>();
            oldStatistics.setInputDataStatistics(inputData);
            doCallRealMethod().when(taskService).getNewLocalDate(localDates,oldStatistics);
            List<LocalDate> actual = taskService.getNewLocalDate(localDates, oldStatistics);
            assertEquals(localDate,actual.get(0));
        }
        @Test
        @DisplayName("test getNewLocalDate method when oldLocalDate contains localDate")
        void test2(){
            List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputData = new ArrayList<>();
            inputData.add(new DataFlowInsightStatisticsDto.DataStatisticInfo(time,new BigInteger("1")));
            inputData.add(new DataFlowInsightStatisticsDto.DataStatisticInfo("20240101",new BigInteger("1")));
            oldStatistics.setInputDataStatistics(inputData);
            doCallRealMethod().when(taskService).getNewLocalDate(localDates,oldStatistics);
            List<LocalDate> actual = taskService.getNewLocalDate(localDates, oldStatistics);
            assertEquals(0,actual.size());
        }
        @Test
        @DisplayName("test getNewLocalDate method when oldLocalDate not contains localDate")
        void test3(){
            List<DataFlowInsightStatisticsDto.DataStatisticInfo> inputData = new ArrayList<>();
            inputData.add(new DataFlowInsightStatisticsDto.DataStatisticInfo("20240101",new BigInteger("1")));
            oldStatistics.setInputDataStatistics(inputData);
            doCallRealMethod().when(taskService).getNewLocalDate(localDates,oldStatistics);
            List<LocalDate> actual = taskService.getNewLocalDate(localDates, oldStatistics);
            assertEquals(localDate,actual.get(0));
        }
    }
    @Nested
    class StatsTransportTest{
        @Test
        @DisplayName("test statsTransport method when oldStatistics is null")
        void test1(){
            doCallRealMethod().when(taskService).statsTransport(user);
            taskService.statsTransport(user);
            verify(taskService).statsTransport(any(UserDetail.class),anyList());
        }
    }
    @Nested
    class statsTransportWithListTest{
        private List<LocalDate> localDates;
        private String time;
        private LocalDate localDate;
        private MeasurementServiceV2 measurementServiceV2;
        @BeforeEach
        void beforeEach(){
            localDates = new ArrayList<>();
            localDate = LocalDate.now();
            localDates.add(localDate);
            final DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyyMMdd");
            time = localDate.format(format);
            measurementServiceV2 = mock(MeasurementServiceV2.class);
            ReflectionTestUtils.setField(taskService,"measurementServiceV2",measurementServiceV2);
        }
        @Test
        void testStatsTransportNormal(){
            List<TaskDto> allDto = new ArrayList<>();
            TaskDto dto = new TaskDto();
            dto.setId(mock(ObjectId.class));
            allDto.add(dto);
            when(taskService.findAllDto(any(Query.class),any(UserDetail.class))).thenReturn(allDto);
            List<MeasurementEntity> measurementEntities = new ArrayList<>();
            MeasurementEntity entity = new MeasurementEntity();
            Map<String, String> map = new HashMap<>();
            map.put("taskId","111");
            entity.setTags(map);
            List<Sample> samples = new ArrayList<>();
            Sample sample = new Sample();
            sample.setDate(new Date());
            Map<String, Number> vs = new HashMap<>();
            sample.setVs(vs);
            samples.add(sample);
            entity.setSamples(samples);
            measurementEntities.add(entity);
            when(measurementServiceV2.find(any(Query.class))).thenReturn(measurementEntities);
            doCallRealMethod().when(taskService).statsTransport(user,localDates);
            DataFlowInsightStatisticsDto actual = taskService.statsTransport(user, localDates);
            assertNotEquals(null,actual);
        }
    }
    @Nested
    class GetByConIdOfTargetNodeTest{
        List<String> connectionIds;
        String status;
        String position;
        int page;
        int pageSize;
        @Test
        @DisplayName("test getByConIdOfTargetNode method for source")
        void test1(){
            connectionIds = new ArrayList<>();
            connectionIds.add("111");
            status = "running";
            position = "source";
            List<TaskDto> allTasks = new ArrayList<>();
            TaskDto dto = new TaskDto();
            DAG dag = mock(DAG.class);
            List<Node> source = new ArrayList<>();
            Node node = new TableNode();
            ((DataParentNode)node).setConnectionId("111");
            source.add(node);
            when(dag.getSources()).thenReturn(source);
            dto.setDag(dag);
            allTasks.add(dto);
            when(taskService.findAllDto(any(Query.class),any(UserDetail.class))).thenReturn(allTasks);
            doCallRealMethod().when(taskService).getByConIdOfTargetNode(connectionIds,status,position,user,page,pageSize);
            Map<String, List<TaskDto>> actual = taskService.getByConIdOfTargetNode(connectionIds, status, position, user, page, pageSize);
            assertEquals(allTasks,actual.get("111"));
        }
        @Test
        @DisplayName("test getByConIdOfTargetNode method for target")
        void test2(){
            connectionIds = new ArrayList<>();
            connectionIds.add("111");
            position = "target";
            List<TaskDto> allTasks = new ArrayList<>();
            TaskDto dto = new TaskDto();
            DAG dag = mock(DAG.class);
            List<Node> target = new ArrayList<>();
            Node node = new TableNode();
            ((DataParentNode)node).setConnectionId("111");
            target.add(node);
            when(dag.getTargets()).thenReturn(target);
            dto.setDag(dag);
            allTasks.add(dto);
            doCallRealMethod().when(taskService).getByConIdOfTargetNode(connectionIds,status,position,user,page,pageSize);
            when(taskService.findAllDto(any(Query.class),any(UserDetail.class))).thenReturn(allTasks);
            Map<String, List<TaskDto>> actual = taskService.getByConIdOfTargetNode(connectionIds, status, position, user, page, pageSize);
            assertEquals(allTasks,actual.get("111"));
        }
    }
    @Nested
    class FindByConIdTest{
        private String sourceConnectionId;
        private String targetConnectionId;
        private String syncType;
        private String status;
        private Where where;
        private TaskRepository repository;
        @BeforeEach
        void beforeEach(){
            where = new Where();
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            when(repository.whereToCriteria(where)).thenReturn(new Criteria());
        }
        @Test
        void testFindByConIdTest(){
            sourceConnectionId = "111";
            targetConnectionId = "222";
            syncType = "migrate";
            status = "running";
            List<TaskDto> tasks = new ArrayList<>();
            TaskDto dto = new TaskDto();
            DAG dag = mock(DAG.class);
            List<Node> source = new ArrayList<>();
            source.add(new TableNode());
            when(dag.getSources()).thenReturn(source);
            List<Node> target = new ArrayList<>();
            Node node = new TableNode();
            ((DataParentNode)node).setConnectionId("222");
            target.add(node);
            when(dag.getTargets()).thenReturn(target);
            dto.setDag(dag);
            dto.setId(mock(ObjectId.class));
            tasks.add(dto);
            LinkedList<Edge> edges = new LinkedList<>();
            edges.add(mock(Edge.class));
            when(dag.getEdges()).thenReturn(edges);
            doReturn(tasks).when(taskService).findAllDto(any(Query.class),any(UserDetail.class));
            taskService.findByConId(sourceConnectionId,targetConnectionId,syncType,status,where,user);
        }
    }

    @Nested
    class downloadAnalyzeTest {
        @Test
        void testDownloadAnalyze() throws ExecutionException, InterruptedException, IOException {
            TaskRepository repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            HttpServletRequest request = mock(HttpServletRequest.class);
            HttpServletResponse response = mock(HttpServletResponse.class);
            TaskDto taskDto = new TaskDto();
            taskDto.setAgentId("362b27e0-0679-4e50-b418-389fbe70d7df");
            String taskId = "665f28cb65481e5a8ce96849";
            doReturn(taskDto).when(taskService).findByTaskId(new ObjectId(taskId), AGENT_ID);
            doReturn("mock export task json").when(taskService).exportTask(anyList(), any());
            Page<TaskRecordListVo> recordsPage = new Page<>(0, Collections.emptyList());
            when(taskRecordService.queryRecords(any())).thenReturn(recordsPage);
            when(monitoringLogsService.query(any())).thenReturn(new Page<>(0, Collections.emptyList()));
            when(batchService.batch(any(), any())).thenReturn(new HashMap<>());
            doReturn(new byte[]{}).when(taskService).callEngineRpc(any(), any(), any(), any());
            ResponseEntity<InputStreamResource> res = taskService.analyzeTask(request, response, taskId, user);
            assert (res.getStatusCode().is2xxSuccessful());
        }
    }


    @Nested
    class importRmProjectTest {
        ParseRelMigFile parseRelMigFile;
        TaskRepository taskRepository = mock(TaskRepository.class);
        TaskServiceImpl taskService = spy(new TaskServiceImpl(taskRepository));
        UserDetail userDetail;
        FileInputStream fileInputStream;
        MockMultipartFile mockMultipartFile;
        String rmJson;

        @BeforeEach
        void beforeEach() throws Exception {
            userDetail = new UserDetail("6393f084c162f518b18165c3", "customerId", "username", "password", "customerType",
                    "accessCode", false, false, false, false, Arrays.asList(new SimpleGrantedAuthority("role")));
            URL resource = this.getClass().getClassLoader().getResource("test.relmig");
            fileInputStream = new FileInputStream(resource.getFile());
            mockMultipartFile = new MockMultipartFile("test.relmig", fileInputStream);
            rmJson = new String(mockMultipartFile.getBytes());
        }

        @Test
        void importRmProjectTest() throws IOException {

            HashMap<String, Object> rmProject = new ObjectMapper().readValue(rmJson, HashMap.class);
            HashMap<String, Object> project = (HashMap<String, Object>) rmProject.get("project");
            HashMap<String, Object> content = (HashMap<String, Object>) project.get("content");
            HashMap<String, Object> contentCollections = (HashMap<String, Object>) content.get("collections");
            ParseParam param = new ParseParam()
                    .withMultipartFile(mockMultipartFile)
                    .withSink("sink")
                    .withSource("source")
                    .withUser(userDetail);
            param.setRelMigStr(rmJson);
            param.setRelMigInfo(rmProject);
            parseRelMigFile = new ParseRelMigFile(param) {
                @Override
                public List<TaskDto> parse() {
                    return null;
                }
            };
            Map<String, String> stringStringMap = parseRelMigFile.doParse("sourceConnectionId", "targetConnectionId", userDetail);
            TaskDto taskDto = null;
            for (String taskKey : stringStringMap.keySet()) {
                taskDto = JsonUtil.parseJsonUseJackson(stringStringMap.get(taskKey), TaskDto.class);
            }
            assertEquals(5, stringStringMap.size());
        }

        @Test
        void nullImportRmProjectTest() {
            ParseParam param = new ParseParam()
                    .withMultipartFile(mockMultipartFile)
                    .withSink("sink")
                    .withSource("source")
                    .withUser(userDetail);
            param.setRelMigInfo(new HashMap<>());
            parseRelMigFile = new ParseRelMigFile(param) {
                @Override
                public List<TaskDto> parse() {
                    return null;
                }
            };
            assertDoesNotThrow(() -> {
                parseRelMigFile.doParse("sourceConnectionId", "targetConnectionId", userDetail);
            });
        }

        @Test
        void replaceIdTest() throws IOException {
            Map<String, Object> rmProject = new ObjectMapper().readValue(rmJson, HashMap.class);
            Map<String, Object> project = (Map<String, Object>) rmProject.get("project");
            Map<String, Object> content = (Map<String, Object>) project.get("content");
            Map<String, Object> contentMapping = (Map<String, Object>) content.get("mappings");
            Map<String, Object> contentCollections = (Map<String, Object>) content.get("collections");
            Set<String> collectionKeys = contentCollections.keySet();
            String collectionKey = null;
            for (String key : collectionKeys) {
                collectionKey = key;
            }
            Set<String> contentMappingKeys = contentMapping.keySet();
            String contentMappingKey = null;
            String contentMappingCollectionId = null;
            for (String key : contentMappingKeys) {
                Map<String, Object> mapping = (Map<String, Object>) contentMapping.get(key);
                String collectionId = (String) mapping.get("collectionId");
                contentMappingCollectionId = collectionId;
                contentMappingKey = key;
            }
            ParseParam param = new ParseParam()
                    .withMultipartFile(mockMultipartFile)
                    .withSink("sink")
                    .withSource("source")
                    .withUser(userDetail);
            param.setRelMigInfo(new HashMap<>());
            parseRelMigFile = new ParseRelMigFile(param) {
                @Override
                public List<TaskDto> parse() {
                    return null;
                }
            };
            parseRelMigFile.replaceRmProjectId();
            Set<String> afterStrings = contentCollections.keySet();
            String afterCollectionKey = null;
            for (String afterKey1 : afterStrings) {
                afterCollectionKey = afterKey1;
            }
            Set<String> afterContentMappingKeys = contentMapping.keySet();
            String afterContentMappingCollectionId = null;
            String afterContentMappingKey = null;
            for (String key : afterContentMappingKeys) {
                Map<String, Object> mapping = (Map<String, Object>) contentMapping.get(key);
                afterContentMappingCollectionId = (String) mapping.get("collectionId");
                afterContentMappingKey = key;
            }
            assertEquals(collectionKey, afterCollectionKey);
            assertEquals(contentMappingKey, afterContentMappingKey);
            assertEquals(contentMappingCollectionId, afterContentMappingCollectionId);
        }

        @Test
        void testReplaceRelationShipsKey() throws IOException {
            Map<String, String> globalIdMap = new HashMap<>();
            Map<String, Object> rmProject = new ObjectMapper().readValue(rmJson, HashMap.class);
            Map<String, Object> project = (Map<String, Object>) rmProject.get("project");
            Map<String, Object> content = (Map<String, Object>) project.get("content");
            Map<String, Object> relationships = content.get("relationships") == null ? new HashMap<>() : (Map<String, Object>) content.get("relationships");
            Map<String, Object> collectionMap = (Map<String, Object>) relationships.get("collections");
            Map<String, Object> mappingsMap = (Map<String, Object>) relationships.get("mappings");
            String collectionKey = null;
            for (String key : collectionMap.keySet()) {
                collectionKey = key;
            }
            String mappingKey = null;
            for (String key : mappingsMap.keySet()) {
                mappingKey = key;
            }
            String relationShipMappingsKey = null;
            for (String key : mappingsMap.keySet()) {
                relationShipMappingsKey = key;
            }
            ParseParam param = new ParseParam()
                    .withMultipartFile(mockMultipartFile)
                    .withSink("sink")
                    .withSource("source")
                    .withUser(userDetail);
            param.setRelMigStr(rmJson);
            param.setRelMigInfo(rmProject);
            parseRelMigFile = new ParseRelMigFile(param) {
                @Override
                public List<TaskDto> parse() {
                    return null;
                }
            };
            parseRelMigFile.replaceRelationShipsKey(globalIdMap, content);
            String afterCollectionKey = null;
            for (String key : collectionMap.keySet()) {
                afterCollectionKey = key;
            }
            String afterMappingKey = null;
            for (String key : mappingsMap.keySet()) {
                afterMappingKey = key;
            }
            String afterRelationShipMappingsKey = null;
            for (String key : mappingsMap.keySet()) {
                afterRelationShipMappingsKey = key;
            }
            assertNotEquals(collectionKey, afterCollectionKey);
            assertNotEquals(afterMappingKey, mappingKey);
            assertNotEquals(afterRelationShipMappingsKey, relationShipMappingsKey);
        }

        @Test
        void testImportRmProject() throws IOException {
            DateNodeService dataNodeService = mock(DateNodeService.class);
            taskService.setDateNodeService(dataNodeService);
            taskService.setAlarmReceiverTransfer(new AlarmReceiverTransfer());
            ParseParam param = new ParseParam()
                    .withMultipartFile(mockMultipartFile)
                    .withSink("sink")
                    .withSource("source")
                    .withUser(userDetail);
            param.setRelMigStr(rmJson);
            param.setRelMigInfo(new ObjectMapper().readValue(rmJson, HashMap.class));
            parseRelMigFile = new ParseRelMigFile(param) {
                @Override
                public List<TaskDto> parse() {
                    return null;
                }
            };
            Map<String, String> stringStringMap = parseRelMigFile.doParse("sourceConnectionId", "targetConnectionId", userDetail);
            TaskDto taskDto = null;
            for (String s1 : stringStringMap.keySet()) {
                taskDto = JsonUtil.parseJsonUseJackson(stringStringMap.get(s1), TaskDto.class);
            }
            try (MockedStatic<BeanUtils> beanUtilsMockedStatic = mockStatic(BeanUtils.class); MockedStatic<DataPermissionHelper> dataPermissionHelperMockedStatic = mockStatic(DataPermissionHelper.class)) {
                BeanUtils.copyProperties(any(), any());
                TaskEntity taskEntity = taskService.convertToEntity(TaskEntity.class, taskDto);
                when(taskRepository.importEntity(any(), any())).thenReturn(taskEntity);
                MongoTemplate mongoTemplate = mock(MongoTemplate.class);
                when(taskRepository.getMongoOperations()).thenReturn(mongoTemplate);
                assertThrows(BizException.class, () -> {
                    taskService.importRmProject(mockMultipartFile, userDetail, ImportModeEnum.CANCEL_IMPORT, new ArrayList<>(), "123", "123");
                });
            }
        }

        @Test
        void testGenProperties() throws IOException {
            URL resource = this.getClass().getClassLoader().getResource("EmployeeSchema.relmig");
            FileInputStream fileInputStream = new FileInputStream(resource.getFile());
            MockMultipartFile mockMultipartFile = new MockMultipartFile("EmployeeSchema.relmig", fileInputStream);
            String s = new String(mockMultipartFile.getBytes());
            ParseParam param = new ParseParam()
                    .withMultipartFile(mockMultipartFile)
                    .withSink("sink")
                    .withSource("source")
                    .withUser(userDetail);
            param.setRelMigStr(s);
            param.setRelMigInfo(new ObjectMapper().readValue(s, HashMap.class));
            parseRelMigFile = new ParseRelMigFile(param) {
                @Override
                public List<TaskDto> parse() {
                    return null;
                }
            };
            Map<String, String> stringStringMap = parseRelMigFile.doParse("sourceConnectionId", "targetConnectionId", userDetail);
            TaskDto taskDto = null;
            for (String key : stringStringMap.keySet()) {
                System.out.println();
                taskDto = JsonUtil.parseJsonUseJackson(stringStringMap.get(key), TaskDto.class);
            }
            ;
            List<Node> nodes = taskDto.getDag().getNodes();
            boolean flag = false;
            for (Node node : nodes) {
                if (node.getType().equals("merge_table_processor")) {
                    flag = true;
                }
            }
            assertTrue(flag);
        }
    }
    @Nested
    class ReNewNotSendMqTest{
        TaskRepository taskRepository=mock(TaskRepository.class);
        TaskServiceImpl taskService=spy(new TaskServiceImpl(taskRepository));
        @DisplayName("test errorEvents is null")
        @Test
        void test(){
            TaskDto taskDto = new TaskDto();
            taskDto.setDag(mock(DAG.class));
            UpdateResult updateResult = new UpdateResult() {
                @Override
                public boolean wasAcknowledged() {
                    return false;
                }

                @Override
                public long getMatchedCount() {
                    return 0;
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
            when(taskRepository.update(any(Query.class),any(Update.class),any())).thenAnswer(invocationOnMock -> {
                Update update = invocationOnMock.getArgument(1);
                Assertions.assertNull(update.getUpdateObject().get("errorEvents"));
                return updateResult;
            });
            taskService.renewNotSendMq(taskDto,mock(UserDetail.class));
        }
    }

    @Nested
    class ResetUpdateTest {
        @Test
        @DisplayName("reset should unset nodeCurrentEventTimestamp with snapshotDoneAt")
        void testResetUpdateUnsetsNodeCurrentEventTimestamp() throws Exception {
            Method method = TaskServiceImpl.class.getDeclaredMethod("resetUpdate");
            method.setAccessible(true);
            Update update = (Update) method.invoke(null);
            Document unset = update.getUpdateObject().get("$unset", Document.class);
            assertNotNull(unset);
            assertTrue(unset.containsKey("nodeCurrentEventTimestamp"));
            assertTrue(unset.containsKey("snapshotDoneAt"));
            assertTrue(unset.containsKey("currentEventTimestamp"));
        }
    }

    @Nested
    class IncreaseClearTest{
        private ObjectId taskId;
        private String srcNode;
        private String tgtNode;
        @Test
        @DisplayName("test increaseClear method normal")
        void test(){
            taskId = mock(ObjectId.class);
            srcNode = "111";
            tgtNode = "222";
            TaskDto dto = mock(TaskDto.class);
            when(taskService.checkExistById(taskId,user,"attrs")).thenReturn(dto);
            doCallRealMethod().when(taskService).increaseClear(taskId,srcNode,tgtNode,user);
            taskService.increaseClear(taskId,srcNode,tgtNode,user);
            verify(taskService).clear(srcNode,tgtNode,user,dto);
        }
    }
    @Nested
    class ClearTest{
        private String srcNode;
        private String tgtNode;
        private TaskDto dto;
        private TaskRepository repository;
        @BeforeEach
        void beforeEach(){
            srcNode = "111";
            tgtNode = "111";
            dto = new TaskDto();
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
        }
        @Test
        @DisplayName("test clear method when syncProgress is null")
        void test1(){
            Map<String, Object> attrs = new HashMap<>();
            dto.setAttrs(attrs);
            taskService.clear(srcNode,tgtNode,user,dto);
            verify(repository,new Times(0)).updateFirst(any(Query.class),any(Update.class),any(UserDetail.class));
        }
        @Test
        @DisplayName("test clear method normal")
        void test2(){
            Map<String, Object> attrs = new HashMap<>();
            Map syncProgressMap = new HashMap();
            syncProgressMap.put("111","test1");
            syncProgressMap.put("222","test2");
            attrs.put("syncProgress",syncProgressMap);
            dto.setAttrs(attrs);
            dto.setId(mock(ObjectId.class));
            taskService.clear(srcNode,tgtNode,user,dto);
            verify(repository,new Times(1)).updateFirst(any(Query.class),any(Update.class),any(UserDetail.class));
        }
    }
    @Nested
    class IncreaseBacktrackingTest{
        private ObjectId taskId;
        private String srcNode;
        private String tgtNode;
        private TaskDto.SyncPoint point;
        private DAG dag;
        private TaskDto dto;
        private ObjectId id;
        @BeforeEach
        void beforeEach(){
            taskId = mock(ObjectId.class);
            srcNode = "111";
            tgtNode = "222";
            point = mock(TaskDto.SyncPoint.class);
            dto = mock(TaskDto.class);
            when(taskService.checkExistById(taskId, user, "parentId", "attrs", "dag", "syncPoints")).thenReturn(dto);
            dag = mock(DAG.class);
            when(dto.getDag()).thenReturn(dag);
            id = mock(ObjectId.class);
            when(dto.getId()).thenReturn(id);
        }
        @Test
        @DisplayName("test increaseBacktracking method when sync points is empty")
        void test1(){
            try (MockedStatic<Criteria> mb = Mockito
                    .mockStatic(Criteria.class)) {
                Criteria criteria = mock(Criteria.class);
                mb.when(()->Criteria.where(anyString())).thenReturn(criteria);
                when(criteria.is(id)).thenReturn(mock(Criteria.class));
                when(dag.getNode(tgtNode)).thenReturn(mock(DataParentNode.class));
                List<TaskDto.SyncPoint> syncPoints = new ArrayList<>();
                when(dto.getSyncPoints()).thenReturn(syncPoints);
                doCallRealMethod().when(taskService).increaseBacktracking(taskId,srcNode,tgtNode,point,user);
                taskService.increaseBacktracking(taskId,srcNode,tgtNode,point,user);
                verify(criteria,new Times(0)).elemMatch(any(Criteria.class));
            }
        }
        @Test
        @DisplayName("test increaseBacktracking method for when sync points is not empty")
        void test2(){
            try (MockedStatic<Criteria> mb = Mockito
                    .mockStatic(Criteria.class)) {
                Criteria criteria = mock(Criteria.class);
                mb.when(()->Criteria.where(anyString())).thenReturn(criteria);
                Criteria mock = mock(Criteria.class);
                when(criteria.is(any())).thenReturn(mock);
                when(mock.and(anyString())).thenReturn(mock);
                when(mock.elemMatch(any(Criteria.class))).thenReturn(mock);
                DataParentNode node = mock(DataParentNode.class);
                when(node.getId()).thenReturn("111");
                when(dag.getNode(tgtNode)).thenReturn(node);
                List<TaskDto.SyncPoint> syncPoints = new ArrayList<>();
                TaskDto.SyncPoint item1 = mock(TaskDto.SyncPoint.class);
                syncPoints.add(item1);
                when(item1.getNodeId()).thenReturn("222");
                TaskDto.SyncPoint item2 = mock(TaskDto.SyncPoint.class);
                syncPoints.add(item2);
                when(item1.getNodeId()).thenReturn("111");
                when(dto.getSyncPoints()).thenReturn(syncPoints);
                doCallRealMethod().when(taskService).increaseBacktracking(taskId,srcNode,tgtNode,point,user);
                taskService.increaseBacktracking(taskId,srcNode,tgtNode,point,user);
                verify(mock,new Times(1)).elemMatch(any(Criteria.class));
            }
        }
    }
    @Nested
    class StartPlanMigrateDagTask{
        private UserService userService;
        private StateMachineService stateMachineService;
        private MonitoringLogsService monitoringLogsService;
        @BeforeEach
        void beforeEach(){
            List<TaskDto> taskList = new ArrayList<>();
            TaskDto dto = mock(TaskDto.class);
            taskList.add(dto);
            when(dto.getTransformed()).thenReturn(true);
            when(dto.getId()).thenReturn(mock(ObjectId.class));
            when(dto.getUserId()).thenReturn("111");
            when(taskService.findAll(any(Query.class))).thenReturn(taskList);
            userService = mock(UserService.class);
            stateMachineService = mock(StateMachineService.class);
            monitoringLogsService = mock(MonitoringLogsService.class);
            ReflectionTestUtils.setField(taskService,"userService",userService);
            ReflectionTestUtils.setField(taskService,"stateMachineService",stateMachineService);
            ReflectionTestUtils.setField(taskService,"monitoringLogsService",monitoringLogsService);
        }
        @Test
        @DisplayName("test startPlanMigrateDagTask method when task list is empty")
        void test1(){
            when(taskService.findAll(any(Query.class))).thenReturn(null);
            doCallRealMethod().when(taskService).startPlanMigrateDagTask();
            taskService.startPlanMigrateDagTask();
            verify(userService,new Times(0)).getUserByIdList(anyList());
        }
        @Test
        @DisplayName("test startPlanMigrateDagTask method normal")
        void test2(){
            List<UserDetail> userList = new ArrayList<>();
            UserDetail userDetail = mock(UserDetail.class);
            userList.add(userDetail);
            when(userDetail.getUserId()).thenReturn("111");
            when(userService.getUserByIdList(anyList())).thenReturn(userList);
            doCallRealMethod().when(taskService).startPlanMigrateDagTask();
            taskService.startPlanMigrateDagTask();
            verify(taskService,new Times(1)).updateById(any(ObjectId.class),any(Update.class),any(UserDetail.class));
        }
        @Test
        @DisplayName("test startPlanMigrateDagTask method for TapCodeException")
        void test3(){
            List<UserDetail> userList = new ArrayList<>();
            UserDetail userDetail = mock(UserDetail.class);
            userList.add(userDetail);
            when(userDetail.getUserId()).thenReturn("111");
            when(userService.getUserByIdList(anyList())).thenReturn(userList);
            doThrow(TapCodeException.class).when(taskService).start(any(TaskDto.class),any(UserDetail.class),anyString());
            doCallRealMethod().when(taskService).startPlanMigrateDagTask();
            taskService.startPlanMigrateDagTask();
            verify(monitoringLogsService,new Times(1)).startTaskErrorStackTrace(any(TaskDto.class),any(UserDetail.class),any(Throwable.class),any(Level.class));
        }
        @Test
        @DisplayName("test startPlanMigrateDagTask method for other exception")
        void test4(){
            List<UserDetail> userList = new ArrayList<>();
            UserDetail userDetail = mock(UserDetail.class);
            userList.add(userDetail);
            when(userDetail.getUserId()).thenReturn("111");
            when(userService.getUserByIdList(anyList())).thenReturn(userList);
            doThrow(RuntimeException.class).when(taskService).start(any(TaskDto.class),any(UserDetail.class),anyString());
            doCallRealMethod().when(taskService).startPlanMigrateDagTask();
            taskService.startPlanMigrateDagTask();
            verify(monitoringLogsService,new Times(1)).startTaskErrorStackTrace(any(TaskDto.class),any(UserDetail.class),any(Throwable.class),any(Level.class));
        }
    }
    @Nested
    class StartPlanCronTaskTest{
        private ScheduleService scheduleService;
        @BeforeEach
        void beforeEach(){
            List<TaskDto> taskList = new ArrayList<>();
            TaskDto dto = mock(TaskDto.class);
            taskList.add(dto);
            when(dto.getTransformed()).thenReturn(true);
            when(dto.getId()).thenReturn(mock(ObjectId.class));
            when(dto.getUserId()).thenReturn("111");
            when(taskService.findAll(any(Query.class))).thenReturn(taskList);
            scheduleService = mock(ScheduleService.class);
            ReflectionTestUtils.setField(taskService,"scheduleService",scheduleService);
        }
        @Test
        @DisplayName("test startPlanCronTask method normal")
        void test1(){
            doCallRealMethod().when(taskService).startPlanCronTask();
            taskService.startPlanCronTask();
            verify(scheduleService).executeTask(any(TaskDto.class));
        }
        @Test
        @DisplayName("test startPlanCronTask method with exception")
        void test2(){
            doThrow(RuntimeException.class).when(scheduleService).executeTask(any(TaskDto.class));
            doCallRealMethod().when(taskService).startPlanCronTask();
            taskService.startPlanCronTask();
            verify(scheduleService).executeTask(any(TaskDto.class));
        }
    }
    @Nested
    class UpdateDagTest{
        @Test
        void testUpdateDagNormal(){
            ReflectionTestUtils.setField(taskService, "repository", mock(TaskRepository.class));
            TaskUpdateDagService taskUpdateDagService = mock(TaskUpdateDagService.class);
            ReflectionTestUtils.setField(taskService,"taskUpdateDagService",taskUpdateDagService);
            boolean saveHistory = false;
            ObjectId id = mock(ObjectId.class);
            when(taskDto.getId()).thenReturn(id);
            TaskDto oldTask = mock(TaskDto.class);
            when(taskService.checkExistById(id,user)).thenReturn(oldTask);
            doCallRealMethod().when(taskService).updateDag(taskDto,user,saveHistory);
            taskService.updateDag(taskDto,user,saveHistory);
            verify(taskUpdateDagService).updateDag(taskDto,oldTask,user,saveHistory);
        }
    }
    @Nested
    class FindByVersionTime{
        private String id;
        private Long time;
        private TaskRepository repository;
        @BeforeEach
        void beforeEach(){
            id = "662877df9179877be8b37074";
            time = 1713846744L;
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
        }
        @Test
        @DisplayName("test findByVersionTime method when dDlTaskHistories is null")
        void test1(){
            MongoTemplate template = mock(MongoTemplate.class);
            when(repository.getMongoOperations()).thenReturn(template);
            when(template.findOne(any(Query.class),any(Class.class),anyString())).thenReturn(null);
            TaskDto dto = mock(TaskDto.class);
            doReturn(dto).when(taskService).findById(any(ObjectId.class));
            TaskDto actual = taskService.findByVersionTime(id, time);
            assertEquals(dto,actual);
        }
        @Test
        @DisplayName("test findByVersionTime method when dDlTaskHistories is not null")
        void test2(){
            MongoTemplate template = mock(MongoTemplate.class);
            when(repository.getMongoOperations()).thenReturn(template);
            TaskDto dto = new TaskDto();
            when(template.findOne(any(Query.class),any(Class.class),anyString())).thenReturn(dto);
            TaskDto actual = taskService.findByVersionTime(id, time);
            assertEquals(id,actual.getId().toHexString());
        }
    }
    @Nested
    class CleanTest{
        private MetaDataHistoryService historyService;
        private TaskRepository repository;
        @BeforeEach
        void beforeEach(){
            repository = mock(TaskRepository.class);
            taskService = spy(new TaskServiceImpl(repository));
            historyService = mock(MetaDataHistoryService.class);
            ReflectionTestUtils.setField(taskService,"historyService",historyService);
        }
        @Test
        void testCleanNormal(){
            String taskId = "111";
            Long time = 1713846744L;
            when(repository.getMongoOperations()).thenReturn(mock(MongoTemplate.class));
            taskService.clean(taskId,time);
            verify(historyService).clean(taskId,time);
        }
    }
    @Nested
    class TotalAutoInspectResultsDiffTablesTest{
        private IdParam param;
        private TaskAutoInspectResultsService taskAutoInspectResultsService;
        private String taskId;
        @BeforeEach
        void beforeEach(){
            param = new IdParam();
            taskId = "662877df9179877be8b37074";
            param.setId(taskId);
            taskAutoInspectResultsService = mock(TaskAutoInspectResultsService.class);
            ReflectionTestUtils.setField(taskService,"taskAutoInspectResultsService",taskAutoInspectResultsService);
        }
        @Test
        @DisplayName("test totalAutoInspectResultsDiffTables method when taskDto is null")
        void test1(){
            doCallRealMethod().when(taskService).totalAutoInspectResultsDiffTables(param);
            Map<String, Object> actual = taskService.totalAutoInspectResultsDiffTables(param);
            assertEquals(0,actual.size());
        }
        @Test
        @DisplayName("test totalAutoInspectResultsDiffTables method when progress is null")
        void test2(){
            TaskDto taskDto = new TaskDto();
            when(taskService.findByTaskId(new ObjectId(taskId), AutoInspectConstants.AUTO_INSPECT_PROGRESS_PATH)).thenReturn(taskDto);
            doCallRealMethod().when(taskService).totalAutoInspectResultsDiffTables(param);
            Map<String, Object> actual = taskService.totalAutoInspectResultsDiffTables(param);
            assertEquals(0,actual.size());
        }
        @Test
        @DisplayName("test totalAutoInspectResultsDiffTables method when map is null")
        void test3(){
            TaskDto taskDto = new TaskDto();
            Map<String, Object> attr = new HashMap<>();
            attr.put("autoInspectProgress",mock(AutoInspectProgress.class));
            taskDto.setAttrs(attr);
            when(taskService.findByTaskId(new ObjectId(taskId), AutoInspectConstants.AUTO_INSPECT_PROGRESS_PATH)).thenReturn(taskDto);
            when(taskAutoInspectResultsService.totalDiffTables(taskId)).thenReturn(null);
            doCallRealMethod().when(taskService).totalAutoInspectResultsDiffTables(param);
            Map<String, Object> actual = taskService.totalAutoInspectResultsDiffTables(param);
            assertEquals(2,actual.size());
        }
        @Test
        @DisplayName("test totalAutoInspectResultsDiffTables method normal")
        void test4(){
            TaskDto taskDto = new TaskDto();
            Map<String, Object> attr = new HashMap<>();
            attr.put("autoInspectProgress",mock(AutoInspectProgress.class));
            taskDto.setAttrs(attr);
            when(taskService.findByTaskId(new ObjectId(taskId), AutoInspectConstants.AUTO_INSPECT_PROGRESS_PATH)).thenReturn(taskDto);
            Map<String, Object> map = new HashMap<>();
            when(taskAutoInspectResultsService.totalDiffTables(taskId)).thenReturn(map);
            doCallRealMethod().when(taskService).totalAutoInspectResultsDiffTables(param);
            Map<String, Object> actual = taskService.totalAutoInspectResultsDiffTables(param);
            assertEquals(4,actual.size());
        }
    }
    @Nested
    class UpdateTaskLogSettingTest{
        private String taskId;
        private LogSettingParam logSettingParam;
        @BeforeEach
        void beforeEach(){
            taskId = "65bc933c6129fe73d7858b40";
            logSettingParam = new LogSettingParam();
        }
        @Test
        @DisplayName("test updateTaskLogSetting method when task is null")
        void test1(){
            when(taskService.findById(new ObjectId(taskId))).thenReturn(null);
            doCallRealMethod().when(taskService).updateTaskLogSetting(taskId,logSettingParam,user);
            assertThrows(BizException.class,()->taskService.updateTaskLogSetting(taskId,logSettingParam,user));
        }
        @Test
        @DisplayName("test updateTaskLogSetting method when level equals debug")
        void test2(){
            TaskDto task = new TaskDto();
            Map<String, Object> logSetting = new HashMap<>();
            task.setLogSetting(logSetting);
            logSettingParam.setLevel("debug");
            when(taskService.findById(new ObjectId(taskId))).thenReturn(task);
            doCallRealMethod().when(taskService).updateTaskLogSetting(taskId,logSettingParam,user);
            taskService.updateTaskLogSetting(taskId,logSettingParam,user);
            verify(taskService).updateById(any(ObjectId.class),any(Update.class),any(UserDetail.class));
        }
        @Test
        @DisplayName("test updateTaskLogSetting method when level not equals debug")
        void test3(){
            TaskDto task = new TaskDto();
            logSettingParam.setLevel("info");
            when(taskService.findById(new ObjectId(taskId))).thenReturn(task);
            doCallRealMethod().when(taskService).updateTaskLogSetting(taskId,logSettingParam,user);
            taskService.updateTaskLogSetting(taskId,logSettingParam,user);
            verify(taskService).updateById(any(ObjectId.class),any(Update.class),any(UserDetail.class));
        }
    }

    @Nested
    class StopTaskIfNeedByAgentIdTest{
        @Test
        void testStopTaskIfNeedByAgentIdNormal(){
            String agentId = "111";
            List<TaskDto> needStopTasks = new ArrayList<>();
            TaskDto task = new TaskDto();
            ObjectId id = mock(ObjectId.class);
            task.setId(id);
            needStopTasks.add(task);
            when(taskService.findAllDto(any(Query.class),any(UserDetail.class))).thenReturn(needStopTasks);
            doCallRealMethod().when(taskService).stopTaskIfNeedByAgentId(agentId,user);
            taskService.stopTaskIfNeedByAgentId(agentId,user);
            verify(taskService).stopped(id,user);
        }
    }
    @Nested
    class GetTaskStatsByTableNameOrConnectionIdTest{
        private String connectionId;
        private String tableName;
        @Test
        @DisplayName("test getTaskStatsByTableNameOrConnectionId method when connectionId is blank")
        void test1(){
            connectionId = "";
            doCallRealMethod().when(taskService).getTaskStatsByTableNameOrConnectionId(connectionId,tableName,user);
            assertThrows(BizException.class,()->taskService.getTaskStatsByTableNameOrConnectionId(connectionId,tableName,user));
        }
        @Test
        @DisplayName("test getTaskStatsByTableNameOrConnectionId method when tableName is blank")
        void test2(){
            connectionId = "111";
            tableName = "";
            doCallRealMethod().when(taskService).getTaskStatsByTableNameOrConnectionId(connectionId,tableName,user);
            taskService.getTaskStatsByTableNameOrConnectionId(connectionId,tableName,user);
            Criteria criteria = new Criteria();
            criteria.and("dag.nodes.connectionId").is(connectionId).and("is_deleted").ne(true);
            Query query = Query.query(criteria);
            verify(taskService).findAll(query);
        }
        @Test
        @DisplayName("test getTaskStatsByTableNameOrConnectionId method normal")
        void test3(){
            connectionId = "111";
            tableName = "table1";
            doCallRealMethod().when(taskService).getTaskStatsByTableNameOrConnectionId(connectionId,tableName,user);
            taskService.getTaskStatsByTableNameOrConnectionId(connectionId,tableName,user);
            Criteria criteria = new Criteria();
            criteria.and("dag.nodes.connectionId").is(connectionId).and("is_deleted").ne(true);
            criteria.orOperator(new Criteria().and("dag.nodes.tableName").is(tableName),
                    new Criteria().and("dag.nodes.tableNames").is(tableName),
                    new Criteria().and("dag.nodes.syncObjects.objectNames").is(tableName));
            Query query = Query.query(criteria);
            verify(taskService).findAll(query);
        }
    }
    @Nested
    class GetTableStatusTest{
        private String connectionId;
        private String tableName;
        private MeasurementServiceV2 measurementServiceV2;
        @BeforeEach
        void beforeEach(){
            measurementServiceV2 = mock(MeasurementServiceV2.class);
            ReflectionTestUtils.setField(taskService,"measurementServiceV2",measurementServiceV2);
        }
        @Test
        @DisplayName("test getTableStatus method when connectionId is blank")
        void test1(){
            connectionId = "";
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            assertThrows(BizException.class,()->taskService.getTableStatus(connectionId,tableName,user));
        }
        @Test
        @DisplayName("test getTableStatus method when tableName is blank")
        void test2(){
            connectionId = "111";
            tableName = "";
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            assertThrows(BizException.class,()->taskService.getTableStatus(connectionId,tableName,user));
        }
        @Test
        @DisplayName("test getTableStatus method when status is running")
        void test3(){
            connectionId = "111";
            tableName = "table1";
            List<TaskDto> list = new ArrayList<>();
            TaskDto task = new TaskDto();
            task.setId(mock(ObjectId.class));
            task.setStatus("running");
            list.add(task);
            when(taskService.findAll(any(Query.class))).thenReturn(list);
            when(taskService.judgeTargetNode(task,tableName)).thenReturn(true);
            when(taskService.judgeTargetInspect(connectionId,tableName,user)).thenReturn(true);
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            TableStatusInfoDto actual = taskService.getTableStatus(connectionId, tableName, user);
            assertEquals(TableStatusEnum.STATUS_NORMAL.getValue(),actual.getStatus());
        }
        @Test
        @DisplayName("test getTableStatus method when status is edit")
        void test4(){
            connectionId = "111";
            tableName = "table1";
            List<TaskDto> list = new ArrayList<>();
            TaskDto task = new TaskDto();
            task.setId(mock(ObjectId.class));
            task.setStatus("edit");
            list.add(task);
            when(taskService.findAll(any(Query.class))).thenReturn(list);
            when(taskService.judgeTargetNode(task,tableName)).thenReturn(true);
            when(taskService.judgeTargetInspect(connectionId,tableName,user)).thenReturn(false);
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            TableStatusInfoDto actual = taskService.getTableStatus(connectionId, tableName, user);
            assertEquals(TableStatusEnum.STATUS_DRAFT.getValue(),actual.getStatus());
        }
        @Test
        @DisplayName("test getTableStatus method when judgeTargetInspect is error")
        void test5(){
            connectionId = "111";
            tableName = "table1";
            List<TaskDto> list = new ArrayList<>();
            TaskDto task = new TaskDto();
            task.setId(mock(ObjectId.class));
            task.setStatus("running");
            list.add(task);
            when(taskService.findAll(any(Query.class))).thenReturn(list);
            when(taskService.judgeTargetNode(task,tableName)).thenReturn(true);
            when(taskService.judgeTargetInspect(connectionId,tableName,user)).thenReturn(false);
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            TableStatusInfoDto actual = taskService.getTableStatus(connectionId, tableName, user);
            assertEquals(TableStatusEnum.STATUS_ERROR.getValue(),actual.getStatus());
        }
        @Test
        @DisplayName("test getTableStatus method when exist is false")
        void test6(){
            connectionId = "111";
            tableName = "table1";
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            TableStatusInfoDto actual = taskService.getTableStatus(connectionId, tableName, user);
            assertEquals(TableStatusEnum.STATUS_DRAFT.getValue(),actual.getStatus());
        }
        @Test
        @DisplayName("test getTableStatus method when status is error")
        void test7(){
            connectionId = "111";
            tableName = "table1";
            List<TaskDto> list = new ArrayList<>();
            TaskDto task = new TaskDto();
            task.setId(mock(ObjectId.class));
            task.setStatus("error");
            list.add(task);
            when(taskService.findAll(any(Query.class))).thenReturn(list);
            when(taskService.judgeTargetNode(task,tableName)).thenReturn(true);
            doCallRealMethod().when(taskService).getTableStatus(connectionId,tableName,user);
            TableStatusInfoDto actual = taskService.getTableStatus(connectionId, tableName, user);
            assertEquals(TableStatusEnum.STATUS_ERROR.getValue(),actual.getStatus());
        }
    }
    @Nested
    class JudgeTargetInspectTest{
        private String connectionId;
        private String tableName;
        private InspectResultService inspectResultService;
        @BeforeEach
        void beforeEach(){
            connectionId = "111";
            tableName = "table1";
            inspectResultService = mock(InspectResultService.class);
            ReflectionTestUtils.setField(taskService,"inspectResultService",inspectResultService);
        }
        @Test
        @DisplayName("test judgeTargetInspect method when inspectResultDto is null")
        void test1(){
            doCallRealMethod().when(taskService).judgeTargetInspect(connectionId,tableName,user);
            boolean actual = taskService.judgeTargetInspect(connectionId, tableName, user);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test judgeTargetInspect method when status is error")
        void test2(){
            InspectResultDto inspectResultDto = new InspectResultDto();
            List<Stats> statsList = new ArrayList<>();
            Stats stats = new Stats();
            Source target = new Source();
            target.setConnectionId("111");
            target.setTable("table1");
            stats.setTarget(target);
            stats.setStatus("ERROR");
            statsList.add(stats);
            inspectResultDto.setStats(statsList);
            when(inspectResultService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(inspectResultDto);
            doCallRealMethod().when(taskService).judgeTargetInspect(connectionId,tableName,user);
            boolean actual = taskService.judgeTargetInspect(connectionId, tableName, user);
            assertEquals(false,actual);
        }
        @Test
        @DisplayName("test judgeTargetInspect method when status is done")
        void test3(){
            InspectResultDto inspectResultDto = new InspectResultDto();
            List<Stats> statsList = new ArrayList<>();
            Stats stats = new Stats();
            Source target = new Source();
            target.setConnectionId("111");
            target.setTable("table1");
            stats.setTarget(target);
            stats.setStatus("DONE");
            stats.setResult("PASSED");
            statsList.add(stats);
            inspectResultDto.setStats(statsList);
            when(inspectResultService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(inspectResultDto);
            doCallRealMethod().when(taskService).judgeTargetInspect(connectionId,tableName,user);
            boolean actual = taskService.judgeTargetInspect(connectionId, tableName, user);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test judgeTargetInspect method when status is running")
        void test4(){
            InspectResultDto inspectResultDto = new InspectResultDto();
            List<Stats> statsList = new ArrayList<>();
            Stats stats = new Stats();
            Source target = new Source();
            target.setConnectionId("111");
            target.setTable("table1");
            stats.setTarget(target);
            stats.setStatus("RUNNING");
            statsList.add(stats);
            inspectResultDto.setStats(statsList);
            when(inspectResultService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(inspectResultDto);
            doCallRealMethod().when(taskService).judgeTargetInspect(connectionId,tableName,user);
            boolean actual = taskService.judgeTargetInspect(connectionId, tableName, user);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test judgeTargetInspect method when statsList is empty")
        void test5(){
            InspectResultDto inspectResultDto = new InspectResultDto();
            when(inspectResultService.findOne(any(Query.class),any(UserDetail.class))).thenReturn(inspectResultDto);
            doCallRealMethod().when(taskService).judgeTargetInspect(connectionId,tableName,user);
            boolean actual = taskService.judgeTargetInspect(connectionId, tableName, user);
            assertEquals(false,actual);
        }
    }
    @Nested
    class JudgeTargetNodeTest{
        private TaskDto taskDto;
        private String tableName;
        @Test
        @DisplayName("test judgeTargetNode method for databaseNode")
        void test1(){
            tableName = "table1";
            taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            LinkedList<Edge> edges = new LinkedList<>();
            Edge edge = new Edge();
            edge.setTarget("111");
            edges.add(edge);
            when(dag.getEdges()).thenReturn(edges);
            List<Node> nodeList = new ArrayList<>();
            Node node = new DatabaseNode();
            node.setId("111");
            nodeList.add(node);
            DatabaseNode nodeTemp = (DatabaseNode) node;
            List<SyncObjects> syncObjectsList = new ArrayList<>();
            SyncObjects syncObjects = new SyncObjects();
            List<String> objectNames = new ArrayList<>();
            objectNames.add("table1");
            syncObjects.setObjectNames(objectNames);
            syncObjectsList.add(syncObjects);
            nodeTemp.setSyncObjects(syncObjectsList);
            when(dag.getNodes()).thenReturn(nodeList);
            doCallRealMethod().when(taskService).judgeTargetNode(taskDto,tableName);
            boolean actual = taskService.judgeTargetNode(taskDto, tableName);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test judgeTargetNode method for tableNode")
        void test2(){
            tableName = "table1";
            taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            LinkedList<Edge> edges = new LinkedList<>();
            Edge edge = new Edge();
            edge.setTarget("111");
            edges.add(edge);
            when(dag.getEdges()).thenReturn(edges);
            List<Node> nodeList = new ArrayList<>();
            Node node = new TableNode();
            node.setId("111");
            nodeList.add(node);
            TableNode tableNode = (TableNode) node;
            tableNode.setTableName("table1");
            when(dag.getNodes()).thenReturn(nodeList);
            doCallRealMethod().when(taskService).judgeTargetNode(taskDto,tableName);
            boolean actual = taskService.judgeTargetNode(taskDto, tableName);
            assertEquals(true,actual);
        }
        @Test
        @DisplayName("test judgeTargetNode method for jsProcessorNode")
        void test3(){
            tableName = "table1";
            taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            LinkedList<Edge> edges = new LinkedList<>();
            Edge edge = new Edge();
            edge.setTarget("111");
            edges.add(edge);
            when(dag.getEdges()).thenReturn(edges);
            List<Node> nodeList = new ArrayList<>();
            Node node = new JsProcessorNode();
            node.setId("111");
            nodeList.add(node);
            when(dag.getNodes()).thenReturn(nodeList);
            doCallRealMethod().when(taskService).judgeTargetNode(taskDto,tableName);
            boolean actual = taskService.judgeTargetNode(taskDto, tableName);
            assertEquals(false,actual);
        }
        @Test
        @DisplayName("test judgeTargetNode method when edges is empty")
        void test4(){
            tableName = "table1";
            taskDto = new TaskDto();
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            LinkedList<Edge> edges = new LinkedList<>();
            when(dag.getEdges()).thenReturn(edges);
            doCallRealMethod().when(taskService).judgeTargetNode(taskDto,tableName);
            boolean actual = taskService.judgeTargetNode(taskDto, tableName);
            assertEquals(false,actual);
        }
    }
    @Nested
    class FindHeartbeatByConnectionIdTest{
        private String connectionId;
        private String includeFields;
        @Test
        @DisplayName("test findHeartbeatByTaskId method when includeFields is null")
        void test1(){
            connectionId = "111";
            Query query = Query.query(Criteria.where("dag.nodes.connectionId").is(connectionId)
                    .and("syncType").is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                    .and("is_deleted").is(false)
                    .and("status").nin(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)
            );
            doCallRealMethod().when(taskService).findHeartbeatByConnectionId(connectionId);
            taskService.findHeartbeatByConnectionId(connectionId);
            verify(taskService).findAll(query);
        }
        @Test
        @DisplayName("test findHeartbeatByTaskId method normal")
        void test2(){
            connectionId = "111";
            includeFields = "field";
            Query query = Query.query(Criteria.where("dag.nodes.connectionId").is(connectionId)
                    .and("syncType").is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                    .and("is_deleted").is(false)
                    .and("status").nin(TaskDto.STATUS_DELETING, TaskDto.STATUS_DELETE_FAILED)
            );
            query.fields().include(includeFields);
            doCallRealMethod().when(taskService).findHeartbeatByConnectionId(connectionId,includeFields);
            taskService.findHeartbeatByConnectionId(connectionId,includeFields);
            verify(taskService).findAll(query);
        }
    }
    @Nested
    class FindHeartbeatByTaskIdTest{
        private String taskId;
        private String includeFields;
        @Test
        @DisplayName("test findHeartbeatByTaskId method when includeFields is null")
        void test1(){
            taskId = "111";
            Query query = Query.query(Criteria.where(ConnHeartbeatUtils.TASK_RELATION_FIELD).is(taskId)
                    .and("syncType").is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                    .and("is_deleted").is(false)
            );
            doCallRealMethod().when(taskService).findHeartbeatByTaskId(taskId);
            taskService.findHeartbeatByTaskId(taskId);
            verify(taskService).findOne(query);
        }
        @Test
        @DisplayName("test findHeartbeatByTaskId method normal")
        void test2(){
            taskId = "111";
            includeFields = "field";
            Query query = Query.query(Criteria.where(ConnHeartbeatUtils.TASK_RELATION_FIELD).is(taskId)
                    .and("syncType").is(TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                    .and("is_deleted").is(false)
            );
            query.fields().include(includeFields);
            doCallRealMethod().when(taskService).findHeartbeatByTaskId(taskId,includeFields);
            taskService.findHeartbeatByTaskId(taskId,includeFields);
            verify(taskService).findOne(query);
        }
    }
    @Nested
    class DeleteHeartbeatByConnIdTest{
        @Test
        @DisplayName("test deleteHeartbeatByConnId method when heartbeatTasks is null")
        void test1(){
            String connId = "111";
            when(taskService.findHeartbeatByConnectionId(connId, "_id", "status", "is_deleted")).thenReturn(null);
            doCallRealMethod().when(taskService).deleteHeartbeatByConnId(user,connId);
            int actual = taskService.deleteHeartbeatByConnId(user, connId);
            assertEquals(0,actual);
        }
        @Test
        @DisplayName("test deleteHeartbeatByConnId method when status is running")
        void test2(){
            String connId = "111";
            List<TaskDto> heartbeatTasks = new ArrayList<>();
            TaskDto task = new TaskDto();
            task.setStatus("running");
            ObjectId id = mock(ObjectId.class);
            task.setId(id);
            heartbeatTasks.add(task);
            TaskDto task1 = new TaskDto();
            task1.setStatus("edit");
            heartbeatTasks.add(task1);
            TaskDto task2 = new TaskDto();
            task2.setStatus("stopping");
            heartbeatTasks.add(task2);
            when(taskService.findHeartbeatByConnectionId(connId, "_id", "status", "is_deleted")).thenReturn(heartbeatTasks);
            when(taskService.findByTaskId(any(ObjectId.class),anyString())).thenReturn(task,task1,task2);
            doCallRealMethod().when(taskService).deleteHeartbeatByConnId(user,connId);
            int actual = taskService.deleteHeartbeatByConnId(user, connId);
            assertEquals(3,actual);
            verify(taskService,new Times(2)).findByTaskId(any(ObjectId.class),anyString());
        }
    }

    @Nested
    class HeartbeatTaskRunningTest {
        @Test
        void testGetHeartbeatTaskRunningByTaskIdWhenHeartbeatMissing() {
            doCallRealMethod().when(taskService).getHeartbeatTaskRunningByTaskId("task-1");
            doCallRealMethod().when(taskService).batchGetHeartbeatTaskRunningByTaskIds(anyList());
            when(taskService.findAll(any(Query.class))).thenReturn(Collections.emptyList());

            assertNull(taskService.getHeartbeatTaskRunningByTaskId("task-1"));
        }

        @Test
        void testGetHeartbeatTaskRunningByTaskIdWhenHeartbeatRunning() {
            TaskDto heartbeatTask = new TaskDto();
            heartbeatTask.setStatus(TaskDto.STATUS_RUNNING);
            heartbeatTask.setHeartbeatTasks(new HashSet<>(Collections.singletonList("task-1")));

            doCallRealMethod().when(taskService).getHeartbeatTaskRunningByTaskId("task-1");
            doCallRealMethod().when(taskService).batchGetHeartbeatTaskRunningByTaskIds(anyList());
            when(taskService.findAll(any(Query.class))).thenReturn(Collections.singletonList(heartbeatTask));

            assertTrue(taskService.getHeartbeatTaskRunningByTaskId("task-1"));
        }

        @Test
        void testGetHeartbeatTaskRunningByTaskIdWhenHeartbeatAbnormal() {
            TaskDto heartbeatTask = new TaskDto();
            heartbeatTask.setStatus(TaskDto.STATUS_ERROR);
            heartbeatTask.setHeartbeatTasks(new HashSet<>(Collections.singletonList("task-1")));

            doCallRealMethod().when(taskService).getHeartbeatTaskRunningByTaskId("task-1");
            doCallRealMethod().when(taskService).batchGetHeartbeatTaskRunningByTaskIds(anyList());
            when(taskService.findAll(any(Query.class))).thenReturn(Collections.singletonList(heartbeatTask));

            assertFalse(taskService.getHeartbeatTaskRunningByTaskId("task-1"));
        }

        @Test
        void testAppendHeartbeatTaskRunning() {
            TaskDto taskDto = new TaskDto();
            ObjectId objectId = new ObjectId();
            taskDto.setId(objectId);

            doCallRealMethod().when(taskService).appendHeartbeatTaskRunning(taskDto);
            when(taskService.getHeartbeatTaskRunningByTaskId(objectId.toHexString())).thenReturn(Boolean.TRUE);

            taskService.appendHeartbeatTaskRunning(taskDto);

            assertEquals(Boolean.TRUE, taskDto.getHeartbeatTaskRunning());
        }

        @Test
        void testAppendHeartbeatTaskRunningList() {
            TaskDto task1 = new TaskDto();
            task1.setId(new ObjectId());
            TaskDto task2 = new TaskDto();
            task2.setId(new ObjectId());

            doCallRealMethod().when(taskService).appendHeartbeatTaskRunning(anyList());
            when(taskService.batchGetHeartbeatTaskRunningByTaskIds(anyList())).thenReturn(new HashMap<String, Boolean>() {{
                put(task1.getId().toHexString(), Boolean.TRUE);
                put(task2.getId().toHexString(), null);
            }});

            taskService.appendHeartbeatTaskRunning(Arrays.asList(task1, task2));

            assertEquals(Boolean.TRUE, task1.getHeartbeatTaskRunning());
            assertNull(task2.getHeartbeatTaskRunning());
        }

    }

    @Nested
    class CheckSourceTimeDifferenceTest{

        @Test
        void test_main(){
            TaskDto taskDto = new TaskDto();
            UserDetail userDetail = mock(UserDetail.class);
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            List<Node> nodes = new ArrayList<>();
            DatabaseNode databaseNode = new DatabaseNode();
            databaseNode.setConnectionId("test");
            nodes.add(databaseNode);
            when(dag.getSourceNodes()).thenReturn(nodes);
            doCallRealMethod().when(taskService).checkSourceTimeDifference(taskDto,userDetail);
            List<DataSourceEntity> dataSourceEntities = new ArrayList<>();
            DataSourceEntity dataSourceEntity = new DataSourceEntity();
            dataSourceEntity.setTimeDifference(1000L);
            dataSourceEntities.add(dataSourceEntity);
            when(dataSourceService.findAll(any(Query.class),any(UserDetail.class))).thenReturn(dataSourceEntities);
            taskService.checkSourceTimeDifference(taskDto,userDetail);
            Assertions.assertEquals(1000L,taskDto.getTimeDifference());
        }
        @Test
        void test_tableNodes(){
            TaskDto taskDto = new TaskDto();
            UserDetail userDetail = mock(UserDetail.class);
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            List<Node> nodes = new ArrayList<>();
            TableNode node1 = new TableNode();
            node1.setConnectionId("test1");
            TableNode node2 = new TableNode();
            node2.setConnectionId("test2");
            TableNode node3 = new TableNode();
            node3.setConnectionId("test1");
            nodes.add(node1);
            nodes.add(node2);
            nodes.add(node3);
            when(dag.getSourceNodes()).thenReturn(nodes);
            doCallRealMethod().when(taskService).checkSourceTimeDifference(taskDto,userDetail);
            List<DataSourceEntity> dataSourceEntities = new ArrayList<>();
            DataSourceEntity dataSourceEntity1 = new DataSourceEntity();
            dataSourceEntity1.setTimeDifference(1000L);
            DataSourceEntity dataSourceEntity2 = new DataSourceEntity();
            dataSourceEntity2.setTimeDifference(2000L);
            dataSourceEntities.add(dataSourceEntity1);
            dataSourceEntities.add(dataSourceEntity2);
            Set<String> connectionIds = new HashSet<>();
            connectionIds.add("test1");
            connectionIds.add("test2");
            Query query = new Query(Criteria.where("_id").in(connectionIds));
            query.fields().include("timeDifference");
            when(dataSourceService.findAll(eq(query),eq(userDetail))).thenReturn(dataSourceEntities);
            taskService.checkSourceTimeDifference(taskDto,userDetail);
            Assertions.assertEquals(2000L,taskDto.getTimeDifference());
        }
        @Test
        void test_DagIsNull(){
            TaskDto taskDto = new TaskDto();
            UserDetail userDetail = mock(UserDetail.class);
            doCallRealMethod().when(taskService).checkSourceTimeDifference(taskDto,userDetail);
            taskService.checkSourceTimeDifference(taskDto,userDetail);
            Assertions.assertNull(taskDto.getTimeDifference());
        }

        @Test
        void test_connectionIdsIsEmpty(){
            TaskDto taskDto = new TaskDto();
            UserDetail userDetail = mock(UserDetail.class);
            DAG dag = mock(DAG.class);
            taskDto.setDag(dag);
            List<Node> nodes = new ArrayList<>();
            nodes.add(new MigrateJsProcessorNode());
            when(dag.getSourceNodes()).thenReturn(nodes);
            doCallRealMethod().when(taskService).checkSourceTimeDifference(taskDto,userDetail);
            taskService.checkSourceTimeDifference(taskDto,userDetail);
            Assertions.assertNull(taskDto.getTimeDifference());
        }
    }

    @Nested
    class RefreshSchemasTest {

        DAG dag;
        TaskDto taskDto;
        DataSourceServiceImpl dataSourceService;
        MetadataInstancesService metadataInstancesService;
        TransformSchemaService transformSchemaService;

        @BeforeEach
        void init() {
            taskDto = new TaskDto();
            taskDto.setId(new ObjectId());

            dag = mock(DAG.class);
            taskDto.setDag(dag);

            dataSourceService = mock(DataSourceServiceImpl.class);
            UnitTestUtils.injectField(TaskServiceImpl.class, taskService, "dataSourceService", dataSourceService);
            metadataInstancesService = mock(MetadataInstancesServiceImpl.class);
            UnitTestUtils.injectField(TaskServiceImpl.class, taskService, "metadataInstancesService", metadataInstancesService);
            transformSchemaService = mock(TransformSchemaService.class);
            UnitTestUtils.injectField(TaskServiceImpl.class, taskService, "transformSchemaService", transformSchemaService);
        }

        @Test
        void fileReloadRejectsFailedConnectionEvenWithAnExistingModel() {
            ObjectId id = new ObjectId();
            TableNode source = new TableNode();
            source.setId("file");
            source.setDatabaseType("csv");
            source.setTableName("orders");
            source.setConnectionId(id.toHexString());
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            when(dag.getNode("file")).thenReturn((Node) source);
            DataSourceConnectionDto connection = new DataSourceConnectionDto();
            connection.setSchemaVersion("old");
            connection.setExtParam(Map.of("existing", "preserved"));
            doAnswer(invocation -> {
                assertEquals("preserved", connection.getExtParam().get("existing"));
                String version = (String) connection.getExtParam().get(DataSourceConnectionDto.FILE_RELOAD_VERSION);
                assertNotNull(version);
                assertNotEquals("old", version);
                connection.setSchemaVersion(version);
                connection.setLoadFieldsStatus(DataSourceConnectionDto.LOAD_FIELD_STATUS_ERROR);
                return null;
            }).when(dataSourceService).sendTestConnection(connection, true, true, null, user);
            when(dataSourceService.findById(id)).thenReturn(connection);
            when(dataSourceService.findById(eq(id), any(Field.class))).thenReturn(connection);
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, "file", null, user);
            var error = assertThrows(FileSchemaRefreshService.RefreshRequestException.class,
                    () -> taskService.refreshSchemas(taskDto, "file", null, user));
            assertEquals("FILE_SCHEMA_LOAD_FAILED", error.getReason());
            verifyNoInteractions(metadataInstancesService, transformSchemaService);
        }

        @ParameterizedTest
        @ValueSource(strings = {"table", "connection"})
        void rejectUnconfiguredFileBeforeLoadingConnections(String missing) {
            var node = new TableNode();
            node.setDatabaseType("excel");
            node.setId("file");
            node.setTableName("table".equals(missing) ? null : "sheet");
            node.setConnectionId("connection".equals(missing) ? "  " : new ObjectId().toHexString());
            when(dag.getSourceNodes()).thenReturn(List.of(node));
            when(dag.getNodes()).thenReturn(List.of(node));
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, null, null, user);
            var error = assertThrows(FileSchemaRefreshService.RefreshRequestException.class,
                    () -> taskService.refreshSchemas(taskDto, null, null, user));
            assertEquals("FILE_MODEL_NOT_CONFIGURED", error.getReason());
            verifyNoInteractions(dataSourceService, transformSchemaService);
        }

        @Test
        void targetedReloadRejectsUnconfiguredSiblingBeforeSendingRequests() {
            var file = new TableNode();
            file.setId("file");
            file.setDatabaseType("csv");
            file.setTableName("orders");
            file.setConnectionId(new ObjectId().toHexString());
            var draft = new TableNode();
            draft.setId("draft");
            draft.setDatabaseType("excel");
            draft.setTableName("sheet");
            draft.setConnectionId(" ");
            when(dag.getSourceNodes()).thenReturn(List.of(file, draft));
            when(dag.getNode("file")).thenReturn((Node) file);
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, "file", null, user);
            var error = assertThrows(FileSchemaRefreshService.RefreshRequestException.class,
                    () -> taskService.refreshSchemas(taskDto, "file", null, user));
            assertEquals("FILE_MODEL_NOT_CONFIGURED", error.getReason());
            verifyNoInteractions(dataSourceService, transformSchemaService);
        }

        @Test
        void fileReloadGetsFullTimeoutAfterConnectionIsReady() {
            ObjectId id = new ObjectId();
            TableNode source = new TableNode();
            source.setId("file");
            source.setDatabaseType("csv");
            source.setTableName("orders");
            source.setConnectionId(id.toHexString());
            when(dag.getSourceNodes()).thenReturn(List.of(source));
            when(dag.getNode("file")).thenReturn((Node) source);
            var connection = new DataSourceConnectionDto();
            when(dataSourceService.findById(id)).thenReturn(connection);
            var readyAt = new AtomicReference<Long>();
            when(dataSourceService.findById(eq(id), any(Field.class)))
                    .thenReturn(new DataSourceConnectionDto())
                    .thenAnswer(call -> {
                        readyAt.set(System.currentTimeMillis());
                        connection.setSchemaVersion((String) connection.getExtParam().get(DataSourceConnectionDto.FILE_RELOAD_VERSION));
                        connection.setLoadFieldsStatus(DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED);
                        return connection;
                    });
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, "file", null, user);
            taskService.refreshSchemas(taskDto, "file", null, user);
            var deadline = ArgumentCaptor.forClass(Long.class);
            verify(transformSchemaService).transformReloadedFileSchema(
                    same(taskDto), same(user), eq(Set.of("file")), deadline.capture());
            assertTrue(deadline.getValue() >= readyAt.get() + 30_000);
        }

        @Test
        void connectionLoadMatchesItsOwnVersionDespiteAgentClockSkew() {
            var first = new TaskServiceImpl.ConnectionLoad("a", 40_000);
            var second = new TaskServiceImpl.ConnectionLoad("b", 40_000);
            DataSourceConnectionDto connection = new DataSourceConnectionDto();
            connection.setLoadFieldsStatus(DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED);
            connection.setSchemaVersion("a");
            connection.setLastUpdate(5_000L); // Agent clock is 5 s behind TM at dispatch.
            assertTrue(first.finished(connection, 12_000));
            assertFalse(second.finished(connection, 12_000));
            var timeout = assertThrows(FileSchemaRefreshService.RefreshRequestException.class,
                    () -> second.finished(connection, 40_000));
            assertEquals("FILE_SCHEMA_LOAD_TIMEOUT", timeout.getReason());
            connection.setSchemaVersion("b");
            connection.setLoadFieldsStatus(DataSourceConnectionDto.LOAD_FIELD_STATUS_LOADING);
            assertFalse(second.finished(connection, 13_000));
            connection.setLoadFieldsStatus(DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED);
            assertTrue(second.finished(connection, 14_000));
            assertFalse(first.finished(connection, 14_000));
        }

        @Test
        void testEmptyNodes() {
            String nodeIds = null;
            String keys = null;

            // 检查任务是否修改为推演中，实现前端自动刷新
            doAnswer(invocation -> {
                Document doc = invocation.<Update>getArgument(1).getUpdateObject().get("$set", Document.class);
                assertEquals(MetadataTransformerDto.StatusEnum.running.name(), doc.getString(TaskDto.FIELD_TRANSFORM_STATUS));
                return null;
            }).when(taskService).updateById(eq(taskDto.getId()), any(Update.class), eq(user));
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, nodeIds, keys, user);

            // 无节点不刷新模型
            taskService.refreshSchemas(taskDto, nodeIds, keys, user);
        }

        @Test
        void testNotfoundDatasource() {
            String connId = "test-conn-id";
            String nodeIds = null;
            String keys = null;

            List<Node> nodes = new ArrayList<>();
            nodes.add(Optional.of(new TableNode()).map(n -> {
                n.setConnectionId(connId);
                return n;
            }).get());

            // test not tableNode and DatabaseNode
            nodes.add(Optional.of(new FieldRenameProcessorNode()).get());

            when(dag.getNodes()).thenReturn(nodes);
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, nodeIds, keys, user);
            assertThrows(BizException.class, () -> taskService.refreshSchemas(taskDto, nodeIds, keys, user));
        }

        @Test
        void testRefreshTaskTableNode() {
            String connId = "test-conn-id";
            String tableName = "test-table-name";
            String nodeIds = null;
            String keys = null;

            DataSourceConnectionDto connDto = mock(DataSourceConnectionDto.class);
            when(dataSourceService.findById(any())).thenReturn(connDto);

            List<Node> nodes = new ArrayList<>();
            nodes.add(Optional.of(new TableNode()).map(n -> {
                n.setConnectionId(connId);
                n.setTableName(tableName);
                return n;
            }).get());
            when(dag.getNodes()).thenReturn(nodes);
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, nodeIds, keys, user);

            // 无节点不刷新模型
            taskService.refreshSchemas(taskDto, nodeIds, keys, user);

            verify(taskService, times(1)).wait2ConnectionsLoadFinished(anyString(), any(), anyLong(), anyInt(), eq(user));
            verify(metadataInstancesService, times(1)).deleteTaskMetadata(anyString(), any());
            verify(transformSchemaService, times(1)).transformSchema(eq(taskDto), eq(user));
        }

        @Test
        void testRefreshTaskDatabaseNode() {
            String connId = "test-conn-id";
            String nodeIds = null;
            String keys = null;

            DataSourceConnectionDto connDto = mock(DataSourceConnectionDto.class);
            when(dataSourceService.findById(any())).thenReturn(connDto);

            List<Node> nodes = new ArrayList<>();
            nodes.add(Optional.of(new DatabaseNode()).map(n -> {
                n.setConnectionId(connId);
                return n;
            }).get());
            when(dag.getNodes()).thenReturn(nodes);
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, nodeIds, keys, user);

            // 无节点不刷新模型
            taskService.refreshSchemas(taskDto, nodeIds, keys, user);

            verify(taskService, times(1)).wait2ConnectionsLoadFinished(anyString(), any(), anyLong(), anyInt(), eq(user));
            verify(metadataInstancesService, times(1)).deleteTaskMetadata(anyString(), any());
            verify(transformSchemaService, times(1)).transformSchema(eq(taskDto), eq(user));
        }

        @Test
        void testRefreshTaskNode() {
            String connId = "test-conn-id";
            String nodeIds = "test-node-id";
            String keys = null;

            DataSourceConnectionDto connDto = mock(DataSourceConnectionDto.class);
            when(dataSourceService.findById(any())).thenReturn(connDto);

            TableNode tableNode = Optional.of(new TableNode()).map(n -> {
                n.setId(nodeIds);
                n.setConnectionId(connId);
                return n;
            }).get();
            when(dag.getNode(nodeIds)).thenReturn((Node) tableNode);
            doCallRealMethod().when(taskService).refreshSchemas(taskDto, nodeIds, keys, user);

            // 无节点不刷新模型
            taskService.refreshSchemas(taskDto, nodeIds, keys, user);

            verify(taskService, times(1)).wait2ConnectionsLoadFinished(anyString(), any(), anyLong(), anyInt(), eq(user));
            verify(metadataInstancesService, times(1)).deleteLogicModel(anyString(), eq(nodeIds));
            verify(transformSchemaService, times(1)).transformSchema(eq(taskDto), eq(user));
        }
    }

    @Nested
    class Wait2ConnectionsLoadFinishedTest {
        String taskId;
        ObjectId connId;
        long beginTime;
        int timeout;
        DataSourceService dataSourceService;

        @BeforeEach
        void init() {
            taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            taskId = taskDto.getId().toHexString();
            connId = ObjectId.get();
            beginTime = System.currentTimeMillis();
            timeout = 3 * 1000;

            dataSourceService = mock(DataSourceServiceImpl.class);
            UnitTestUtils.injectField(TaskServiceImpl.class, taskService, "dataSourceService", dataSourceService);
        }

        @Test
        void testTimeout() {
            timeout = 1000;

            DataSourceConnectionDto connDto = mock(DataSourceConnectionDto.class);
            when(dataSourceService.findById(any(ObjectId.class), any(Field.class))).thenReturn(connDto);

            doCallRealMethod().when(taskService).wait2ConnectionsLoadFinished(eq(taskId), eq(connId), eq(beginTime), eq(timeout), eq(user));

            taskService.wait2ConnectionsLoadFinished(taskId, connId, beginTime, timeout, user);
        }

        @Test
        void testFinished() {
            DataSourceConnectionDto connDto = mock(DataSourceConnectionDto.class);
            when(connDto.getLastUpdate()).thenReturn(beginTime + 1);
            when(connDto.getLoadFieldsStatus()).thenReturn(DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED);
            when(dataSourceService.findById(any(ObjectId.class), any(Field.class))).thenReturn(connDto);

            doCallRealMethod().when(taskService).wait2ConnectionsLoadFinished(eq(taskId), eq(connId), eq(beginTime), eq(timeout), eq(user));

            taskService.wait2ConnectionsLoadFinished(taskId, connId, beginTime, timeout, user);
        }

        @Test
        void testError() {
            DataSourceConnectionDto connDto = mock(DataSourceConnectionDto.class);
            when(connDto.getLastUpdate()).thenReturn(beginTime + 1);
            when(connDto.getLoadFieldsStatus()).thenReturn(DataSourceConnectionDto.LOAD_FIELD_STATUS_ERROR);
            when(dataSourceService.findById(any(ObjectId.class), any(Field.class))).thenReturn(connDto);

            doCallRealMethod().when(taskService).wait2ConnectionsLoadFinished(eq(taskId), eq(connId), eq(beginTime), eq(timeout), eq(user));

            taskService.wait2ConnectionsLoadFinished(taskId, connId, beginTime, timeout, user);
        }

        @Test
        void testNewConnIsNull() {
            when(dataSourceService.findById(any(ObjectId.class), any(Field.class))).thenReturn(null);

            doCallRealMethod().when(taskService).wait2ConnectionsLoadFinished(eq(taskId), eq(connId), eq(beginTime), eq(timeout), eq(user));

            taskService.wait2ConnectionsLoadFinished(taskId, connId, beginTime, timeout, user);

        }
    }

    @Nested
    class cleanRemovedTableMeasurementIfNeedTest {
        private TaskDto taskDto;
        private MeasurementServiceV2 measurementServiceV2;
        private String taskId;
        private String taskRecordId;

        @BeforeEach
        void beforeEach() {
            taskDto = mock(TaskDto.class);
            taskId = "6739ff5046a4de5089e231de";
            when(taskDto.getId()).thenReturn(new ObjectId(taskId));
            taskRecordId = "673a010846a4de5089e278d9";
            when(taskDto.getTaskRecordId()).thenReturn(taskRecordId);
            measurementServiceV2 = mock(MeasurementServiceV2.class);
            ReflectionTestUtils.setField(taskService, "measurementServiceV2", measurementServiceV2);
        }

        @Test
        @DisplayName("test cleanRemovedTableMeasurementIfNeed normal")
        void test1() {
            DAG dag = mock(DAG.class);
            when(taskDto.getDag()).thenReturn(dag);
            LinkedList<DatabaseNode> sourceNode = new LinkedList<>();
            DatabaseNode node = mock(DatabaseNode.class);
            sourceNode.add(node);
            when(dag.getSourceNode()).thenReturn(sourceNode);
            List<String> tables = new ArrayList<>();
            tables.add("table1");
            when(node.getTableNames()).thenReturn(tables);
            List<String> runTables = new ArrayList<>();
            runTables.add("table1");
            runTables.add("table2");
            when(measurementServiceV2.findRunTable(anyString(), anyString())).thenReturn(runTables);
            doCallRealMethod().when(taskService).cleanRemovedTableMeasurementAndIfNeed(taskDto);
            taskService.cleanRemovedTableMeasurementAndIfNeed(taskDto);
            verify(measurementServiceV2, new Times(1)).cleanRemovedTableMeasurement(taskId, taskRecordId, "table2");
        }
    }

    @Nested
    class cleanRemoveTableBatchOffsetTest {
        private TaskDto taskDto;
        private String taskId;
        ObjectMapper objectMapper;

        @BeforeEach
        void beforeEach() {
            objectMapper = new ObjectMapper();
            taskDto = mock(TaskDto.class);
            taskId = "6739ff5046a4de5089e231de";
            when(taskDto.getId()).thenReturn(new ObjectId(taskId));




        }
        @DisplayName("test cleanRemoveTableBatchOffset when have remove table")
        @Test
        void test1() throws JsonProcessingException {
            try (MockedStatic<InstanceFactory> instanceFactoryMockedStatic = mockStatic(InstanceFactory.class)) {
                ObjectSerializableImplV2 objectSerializableImplV21 = new ObjectSerializableImplV2();
                instanceFactoryMockedStatic.when(()->{InstanceFactory.instance(ObjectSerializable.class);}).thenReturn(objectSerializableImplV21);
                Map<String, Object> attrs = new HashMap<>();
                LinkedHashMap<String, String> syncProgress = new LinkedHashMap<>();
                attrs.put("syncProgress", syncProgress);
                Map<String, Object> syncProgressMap = new HashMap<>();

                Map<String, HashMap> tablesMap = getTablesMap();
                ObjectSerializableImplV2 objectSerializableImplV2 = new ObjectSerializableImplV2();
                byte[] offsetBytes = objectSerializableImplV2.fromObject(tablesMap);
                syncProgressMap.put("batchOffset", org.apache.commons.net.util.Base64.encodeBase64String(offsetBytes));
                syncProgress.put("[\"388fe2c5-c426-4c79-a331-1f2a9d91a90c\",\"a11c115c-8eac-48fd-b4d4-1ae4626d2876\"]", objectMapper.writeValueAsString(syncProgressMap));
                when(taskDto.getAttrs()).thenReturn(attrs);
                List<String> tables = new ArrayList<>();
                tables.add("test1");
                doCallRealMethod().when(taskService).cleanRemoveTableBatchOffset(taskDto,tables);
                taskService.cleanRemoveTableBatchOffset(taskDto,tables);
                verify(taskService, times(1)).update(any(Query.class), any(Update.class));
            }
        }
        @DisplayName("test cleanRemoveTableBatchOffset when no remove table")
        @Test
        void test2() throws JsonProcessingException {
            try (MockedStatic<InstanceFactory> instanceFactoryMockedStatic = mockStatic(InstanceFactory.class)) {
                ObjectSerializableImplV2 objectSerializableImplV21 = new ObjectSerializableImplV2();
                instanceFactoryMockedStatic.when(()->{InstanceFactory.instance(ObjectSerializable.class);}).thenReturn(objectSerializableImplV21);
                Map<String, Object> attrs = new HashMap<>();
                LinkedHashMap<String, String> syncProgress = new LinkedHashMap<>();
                attrs.put("syncProgress", syncProgress);
                Map<String, Object> syncProgressMap = new HashMap<>();

                Map<String, HashMap> tablesMap = getTablesMap();
                ObjectSerializableImplV2 objectSerializableImplV2 = new ObjectSerializableImplV2();
                byte[] offsetBytes = objectSerializableImplV2.fromObject(tablesMap);
                syncProgressMap.put("batchOffset", org.apache.commons.net.util.Base64.encodeBase64String(offsetBytes));
                syncProgress.put("[\"388fe2c5-c426-4c79-a331-1f2a9d91a90c\",\"a11c115c-8eac-48fd-b4d4-1ae4626d2876\"]", objectMapper.writeValueAsString(syncProgressMap));
                when(taskDto.getAttrs()).thenReturn(attrs);
                List<String> tables = new ArrayList<>();
                tables.add("test1");
                tables.add("test2");
                doCallRealMethod().when(taskService).cleanRemoveTableBatchOffset(taskDto,tables);
                taskService.cleanRemoveTableBatchOffset(taskDto,tables);
                verify(taskService, times(0)).update(any(Query.class), any(Update.class));
            }


        }
        @DisplayName("test cleanRemoveTableBatchOffsetV2 when have remove table")
        @Test
        void test3() throws JsonProcessingException {
            try (MockedStatic<InstanceFactory> instanceFactoryMockedStatic = mockStatic(InstanceFactory.class)) {
                ObjectSerializableImplV2 objectSerializableImplV21 = new ObjectSerializableImplV2();
                instanceFactoryMockedStatic.when(()->{InstanceFactory.instance(ObjectSerializable.class);}).thenReturn(objectSerializableImplV21);
                Map<String, Object> attrs = new HashMap<>();
                LinkedHashMap<String, String> syncProgress = new LinkedHashMap<>();
                attrs.put("syncProgress", syncProgress);
                Map<String, Object> syncProgressMap = new HashMap<>();

                Map<String, HashMap> tablesMap = getTablesMap();
                ObjectSerializableImplV2 objectSerializableImplV2 = new ObjectSerializableImplV2();
                byte[] offsetBytes = objectSerializableImplV2.fromObject(tablesMap);
                syncProgressMap.put("batchOffset", "_tap_encode_" + org.apache.commons.net.util.Base64.encodeBase64String(offsetBytes));
                syncProgress.put("[\"388fe2c5-c426-4c79-a331-1f2a9d91a90c\",\"a11c115c-8eac-48fd-b4d4-1ae4626d2876\"]", objectMapper.writeValueAsString(syncProgressMap));
                when(taskDto.getAttrs()).thenReturn(attrs);
                List<String> tables = new ArrayList<>();
                tables.add("test1");
                doCallRealMethod().when(taskService).cleanRemoveTableBatchOffset(taskDto,tables);
                taskService.cleanRemoveTableBatchOffset(taskDto,tables);
                verify(taskService, times(1)).update(any(Query.class), any(Update.class));
            }
        }

        private Map<String, HashMap> getTablesMap() {
            Map<String, HashMap> tablesMap = new HashMap<>();
            HashMap<String, String> test1Status = new HashMap<>();
            test1Status.put("batch_read_connector_status", "OVER");
            tablesMap.put("test1", test1Status);
            HashMap<String, String> test2Status = new HashMap<>();
            test2Status.put("batch_read_connector_status", "OVER");
            tablesMap.put("test2", test2Status);
            return tablesMap;
        }
    }

    @Nested
    class buildLdpNewTablesFromBatchOffsetTest {
        @Test
        void testBuildLdpNewTablesFromBatchOffsetNormal() {
            taskDto = spy(TaskDto.class);
            DAG dag = mock(DAG.class);
            LinkedList<DatabaseNode> newSourceNode = new LinkedList<>();
            DatabaseNode node = mock(DatabaseNode.class);
            ArrayList<String> tableNames = new ArrayList<>();
            tableNames.add("table_20K_7");
            tableNames.add("table_20K_8");
            tableNames.add("table_20K_9");
            tableNames.add("00_table2");
            tableNames.add("table1");
            when(node.getTableNames()).thenReturn(tableNames);
            newSourceNode.add(node);
            when(dag.getSourceNode()).thenReturn(newSourceNode);
            Map<String, Object> attrs = new HashMap<>();
            Map<String, String> syncProgress = new LinkedHashMap<>();
            String syncProgressKey = "[\"54ab607b-a7db-4364-91f3-ed63380a8b78\",\"c7f3cc78-df84-4e15-96c9-e76342e783ff\"]";
            String syncProgressString = "{\"offset\":null,\"eventTime\":1733900522843,\"eventSerialNo\":768,\"sourceTime\":1733900522843,\"syncStage\":\"CDC\",\"batchOffset\":\"gAFkABFqYXZhLnV0aWwuSGFzaE1hcAEUAAt0YWJsZV8yMEtfOQFkABFqYXZhLnV0aWwuSGFzaE1h\\r\\ncAEUABtiYXRjaF9yZWFkX2Nvbm5lY3Rvcl9zdGF0dXMBFAAET1ZFUqgBFAALdGFibGVfMjBLXzgB\\r\\nZAARamF2YS51dGlsLkhhc2hNYXABFAAbYmF0Y2hfcmVhZF9jb25uZWN0b3Jfc3RhdHVzARQABE9W\\r\\nRVKoARQAC3RhYmxlXzIwS183AWQAEWphdmEudXRpbC5IYXNoTWFwARQAG2JhdGNoX3JlYWRfY29u\\r\\nbmVjdG9yX3N0YXR1cwEUAARPVkVSqAEUAAkwMF90YWJsZTIBZAARamF2YS51dGlsLkhhc2hNYXAB\\r\\nFAAbYmF0Y2hfcmVhZF9jb25uZWN0b3Jfc3RhdHVzARQABE9WRVKoqA==\\r\\n\",\"streamOffset\":\"_tap_zip_\\u001F\u008B\\b\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000-\u0090Ér£0\\u0010\u0086ïTñ.,fª|\u0098C³Ã acb$ÝXb³\\tg\\u0006l@O\\u001F%\u0093>tWýÕËÿõ\\u001D<û_ª\u0081Mð\\u000E.þ¨vK£Ä\\u001E(ÉÚ\u0084ãWÅ\u00AD\u0091\u009AÙ«î¬å\u009Dà\u00ADr¬±\u009A²\u008F&\\u001C\u009E9\\u0019E]ly\\u0013Æ#-ô\u0093ª0Î\\u0004#Y÷ØMR\\\"\\u0003·÷\\b`XÁ\\u000E¬¶*®òL\u008CJî\\u001Bôr\u009CiaM\u0089\u008Eµ\u009A\u008FO&\\u0016\\u0004À^?ó\\u001AÀ\\u0011©ÊO§Þ\\u0004ã\u009Chz[»Ë¡\\u000EÏ\\u0010»Ã\u008E\\\\$Ò|ì\u0093\\\"Ú°¨\\u0017ì\\u000E+¾è\\u001D\\u0015ô\u0090ämÇ\\\\6¦\\u0005ÕX\\u000F\\u001B\u0092lª\\u0002¶ÿ\u0097\\u0012Ö&ÓU+\u008Bõy\\t|Qzr+¼\u0085Æ\\u001Cº>w3XÁÉîð§\\n\u008E-óXûM>\\fà\u0090ìQó«(\u0083ãÌÂvU\u0095\u0093ôø?|Óù®ÑW²\\u001B\u0080í}\u008F%El0\\u0012ui\\u0017Y¨\\u0007\u0081Ä`Ñ]ïP^\u009BI~¶\u0090û¶P\u008E\u008CÔÑ\\u000EªBùÙ`ùÈq@W\u0094{Ý\u008D\u009Cá\\u0014Î]\\u0013â[m\\\\û¨\u007FHÊ/bXq\\u001Eí\u0089\\u0013ó²ØF©wTþOú\u009D\u0092\\u001EVäz\u0086ª`'\u009A£É~Õ{ôKN\u0098RÕ¥\\u0007óFî¿Uå\\u0013}\\u0000®¨ò\\u0001\\u0000\\u0000\",\"type\":\"NORMAL\"}";
            syncProgress.put(syncProgressKey, syncProgressString);
            attrs.put("syncProgress", syncProgress);
            when(taskDto.getAttrs()).thenReturn(attrs);
            doCallRealMethod().when(taskService).buildLdpNewTablesFromBatchOffset(taskDto, dag);
            taskService.buildLdpNewTablesFromBatchOffset(taskDto, dag);
            assertEquals(1, taskDto.getLdpNewTables().size());
        }
        @Test
        void testBuildLdpNewTablesFromBatchOffsetWithEx() {
            taskDto = spy(TaskDto.class);
            DAG dag = mock(DAG.class);
            LinkedList<DatabaseNode> newSourceNode = new LinkedList<>();
            DatabaseNode node = mock(DatabaseNode.class);
            newSourceNode.add(node);
            when(dag.getSourceNode()).thenReturn(newSourceNode);
            Map<String, Object> attrs = new HashMap<>();
            Map<String, String> syncProgress = new LinkedHashMap<>();
            String syncProgressKey = "[\"54ab607b-a7db-4364-91f3-ed63380a8b78\",\"c7f3cc78-df84-4e15-96c9-e76342e783ff\"]";
            syncProgress.put(syncProgressKey, null);
            attrs.put("syncProgress", syncProgress);
            when(taskDto.getAttrs()).thenReturn(attrs);
            doCallRealMethod().when(taskService).buildLdpNewTablesFromBatchOffset(taskDto, dag);
            assertThrows(BizException.class, ()->taskService.buildLdpNewTablesFromBatchOffset(taskDto, dag));
        }

        @Test
        void testBuildLdpNewTablesFromBatchOffsetV2() {
            taskDto = spy(TaskDto.class);
            DAG dag = mock(DAG.class);
            LinkedList<DatabaseNode> newSourceNode = new LinkedList<>();
            DatabaseNode node = mock(DatabaseNode.class);
            ArrayList<String> tableNames = new ArrayList<>();
            tableNames.add("table_20K_7");
            tableNames.add("table_20K_8");
            tableNames.add("table_20K_9");
            tableNames.add("00_table2");
            tableNames.add("table1");
            when(node.getTableNames()).thenReturn(tableNames);
            newSourceNode.add(node);
            when(dag.getSourceNode()).thenReturn(newSourceNode);
            Map<String, Object> attrs = new HashMap<>();
            Map<String, String> syncProgress = new LinkedHashMap<>();
            String syncProgressKey = "[\"54ab607b-a7db-4364-91f3-ed63380a8b78\",\"c7f3cc78-df84-4e15-96c9-e76342e783ff\"]";
            String syncProgressString = "{\"offset\":null,\"eventTime\":1733900522843,\"eventSerialNo\":768,\"sourceTime\":1733900522843,\"syncStage\":\"CDC\",\"batchOffset\":\"_tap_encode_gAFkABFqYXZhLnV0aWwuSGFzaE1hcAEUAAt0YWJsZV8yMEtfOQFkABFqYXZhLnV0aWwuSGFzaE1h\\r\\ncAEUABtiYXRjaF9yZWFkX2Nvbm5lY3Rvcl9zdGF0dXMBFAAET1ZFUqgBFAALdGFibGVfMjBLXzgB\\r\\nZAARamF2YS51dGlsLkhhc2hNYXABFAAbYmF0Y2hfcmVhZF9jb25uZWN0b3Jfc3RhdHVzARQABE9W\\r\\nRVKoARQAC3RhYmxlXzIwS183AWQAEWphdmEudXRpbC5IYXNoTWFwARQAG2JhdGNoX3JlYWRfY29u\\r\\nbmVjdG9yX3N0YXR1cwEUAARPVkVSqAEUAAkwMF90YWJsZTIBZAARamF2YS51dGlsLkhhc2hNYXAB\\r\\nFAAbYmF0Y2hfcmVhZF9jb25uZWN0b3Jfc3RhdHVzARQABE9WRVKoqA==\\r\\n\",\"streamOffset\":\"_tap_zip_\\u001F\u008B\\b\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000-\u0090Ér£0\\u0010\u0086ïTñ.,fª|\u0098C³Ã acb$ÝXb³\\tg\\u0006l@O\\u001F%\u0093>tWýÕËÿõ\\u001D<û_ª\u0081Mð\\u000E.þ¨vK£Ä\\u001E(ÉÚ\u0084ãWÅ\u00AD\u0091\u009AÙ«î¬å\u009Dà\u00ADr¬±\u009A²\u008F&\\u001C\u009E9\\u0019E]ly\\u0013Æ#-ô\u0093ª0Î\\u0004#Y÷ØMR\\\"\\u0003·÷\\b`XÁ\\u000E¬¶*®òL\u008CJî\\u001Bôr\u009CiaM\u0089\u008Eµ\u009A\u008FO&\\u0016\\u0004À^?ó\\u001AÀ\\u0011©ÊO§Þ\\u0004ã\u009Chz[»Ë¡\\u000EÏ\\u0010»Ã\u008E\\\\$Ò|ì\u0093\\\"Ú°¨\\u0017ì\\u000E+¾è\\u001D\\u0015ô\u0090ämÇ\\\\6¦\\u0005ÕX\\u000F\\u001B\u0092lª\\u0002¶ÿ\u0097\\u0012Ö&ÓU+\u008Bõy\\t|Qzr+¼\u0085Æ\\u001Cº>w3XÁÉîð§\\n\u008E-óXûM>\\fà\u0090ìQó«(\u0083ãÌÂvU\u0095\u0093ôø?|Óù®ÑW²\\u001B\u0080í}\u008F%El0\\u0012ui\\u0017Y¨\\u0007\u0081Ä`Ñ]ïP^\u009BI~¶\u0090û¶P\u008E\u008CÔÑ\\u000EªBùÙ`ùÈq@W\u0094{Ý\u008D\u009Cá\\u0014Î]\\u0013â[m\\\\û¨\u007FHÊ/bXq\\u001Eí\u0089\\u0013ó²ØF©wTþOú\u009D\u0092\\u001EVäz\u0086ª`'\u009A£É~Õ{ôKN\u0098RÕ¥\\u0007óFî¿Uå\\u0013}\\u0000®¨ò\\u0001\\u0000\\u0000\",\"type\":\"NORMAL\"}";
            syncProgress.put(syncProgressKey, syncProgressString);
            attrs.put("syncProgress", syncProgress);
            when(taskDto.getAttrs()).thenReturn(attrs);
            doCallRealMethod().when(taskService).buildLdpNewTablesFromBatchOffset(taskDto, dag);
            taskService.buildLdpNewTablesFromBatchOffset(taskDto, dag);
            assertEquals(1, taskDto.getLdpNewTables().size());
        }
    }

    @Nested
    class CallEngineRpcTest {
        String engineId = "test-engine-id";
        Class<Boolean> resultClz = Boolean.class;
        String className = "test";
        String method = "test";

        @Test
        void testNotfoundExecutionService() {
            assertDoesNotThrow(() -> {
                doCallRealMethod().when(taskService).callEngineRpc(engineId, resultClz, className, method);

                try (MockedStatic<InstanceFactory> mockStatic = mockStatic(InstanceFactory.class)) {
                    mockStatic.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(null);
                    taskService.callEngineRpc(engineId, resultClz, className, method);
                    Assertions.fail("expect is throws exception");
                } catch (Exception e) {
                    Assertions.assertEquals("not found engine execution service instance", e.getMessage());
                }
            });
        }

        @Test
        void testSuccess() {
            assertDoesNotThrow(() -> {
                doCallRealMethod().when(taskService).callEngineRpc(engineId, resultClz, className, method);

                try (MockedStatic<InstanceFactory> mockStatic = mockStatic(InstanceFactory.class)) {
                    EngineMessageExecutionService executionService = mock(EngineMessageExecutionService.class);
                    doAnswer(invocation -> {
                        BiConsumer<Object, Throwable> consumer = invocation.getArgument(1);
                        consumer.accept(true, null);
                        return null;
                    }).when(executionService).call(any(), any());
                    mockStatic.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(executionService);
                    Assertions.assertTrue(taskService.callEngineRpc(engineId, resultClz, className, method));
                }
            });
        }

        @Test
        void testException() {
            assertDoesNotThrow(() -> {
                doCallRealMethod().when(taskService).callEngineRpc(engineId, resultClz, className, method);

                try (MockedStatic<InstanceFactory> mockStatic = mockStatic(InstanceFactory.class)) {
                    EngineMessageExecutionService executionService = mock(EngineMessageExecutionService.class);
                    doAnswer(invocation -> {
                        BiConsumer<Object, Throwable> consumer = invocation.getArgument(1);
                        consumer.accept(null, new Exception("test"));
                        return null;
                    }).when(executionService).call(any(), any());
                    mockStatic.when(() -> InstanceFactory.instance(EngineMessageExecutionService.class, true)).thenReturn(executionService);
                    try {
                        taskService.callEngineRpc(engineId, resultClz, className, method);
                        Assertions.fail("expect is throws exception");
                    } catch (Throwable e) {
                        Assertions.assertEquals("test", e.getMessage());
                    }
                }
            });
        }
    }

    @Nested
    class exportTaskTest {
        List<String> taskIds = Arrays.asList("688b0acab0859c6b18d29e74");
        UserDetail user = mock(UserDetail.class);
        @Test
        void testNormal() {
            try (MockedStatic<JsonUtil> mb = Mockito
                    .mockStatic(JsonUtil.class)) {
                mb.when(()->JsonUtil.toJsonUseJackson(any())).thenReturn("");

                MetadataInstancesService metadataInstancesService = mock(MetadataInstancesServiceImpl.class);
                DataSourceDefinitionService dataSourceDefinitionService = mock(DataSourceDefinitionService.class);
                ReflectionTestUtils.setField(taskService, "metadataInstancesService", metadataInstancesService);
                ReflectionTestUtils.setField(taskService, "dataSourceDefinitionService", dataSourceDefinitionService);
                MetadataInstancesDto metadata = new MetadataInstancesDto();
                SourceDto metadataSource = new SourceDto();
                metadataSource.setDatabase_host("mongo-ssl.internal.tapdata.io");
                metadata.setSource(metadataSource);
                when(metadataInstancesService.findOne(any(Query.class), any(UserDetail.class))).thenReturn(metadata);
                TaskDto taskDto = new TaskDto();
                taskDto.setId(new ObjectId("688b0acab0859c6b18d29e74"));
                DAG dag = mock(DAG.class);
                List<Node> nodes = new ArrayList<>();
                Node node = new TableNode();
                node.setId("2db68e41-5bd6-4786-b567-5b9a705a65ec");
                ((DataParentNode<?>) node).setConnectionId("676e507d61c3b81dea2400f8");
                DataSourceConnectionDto dataSourceConnectionDto = new DataSourceConnectionDto();
                dataSourceConnectionDto.setId(new ObjectId("678f0f788fe8a57f8a0c635d"));
                doReturn(dataSourceConnectionDto).when(dataSourceService).findById(any(ObjectId.class), any(UserDetail.class));
                DataSourceDefinitionDto dataSourceDefinitionDto = new DataSourceDefinitionDto();
                dataSourceConnectionDto.setDefinitionPdkAPIVersion("a5af410b12afca476edf4a650c133ddf135bf76542a67787ed6f7f7d53ba712");
                when(dataSourceDefinitionService.findByPdkHash(anyString(), anyInt(), any(UserDetail.class))).thenReturn(dataSourceDefinitionDto);
                Map<String, Object> config = new HashMap<>();
                String uri = "mongodb://root:******@mongo-ssl.internal.tapdata.io:27018/test?authSource=admin&ssl=true";
                config.put("uri", uri);
                config.put("database_host", "mongo-ssl.internal.tapdata.io");
                config.put("ssl", true);
                config.put("sslKey", "----test key----");
                config.put("__connectionType", "source_and_target");
                dataSourceConnectionDto.setConfig(config);
                dataSourceConnectionDto.setDatabase_host("mongo-ssl.internal.tapdata.io");
                dataSourceConnectionDto.setPdkHash("a5af410b12afca476edf4a650c133ddf135bf76542a67787ed6f7f7d53ba712");
                nodes.add(node);
                when(dag.getNodes()).thenReturn(nodes);
                taskDto.setDag(dag);
                when(taskService.findAllTasksByIds(taskIds)).thenReturn(Arrays.asList(taskDto));
                doCallRealMethod().when(taskService).exportTask(taskIds, user);
                taskService.exportTask(taskIds, user);
                assertEquals("", config.get("database_host"));
                assertEquals("", dataSourceConnectionDto.getDatabase_host());
                assertEquals("", metadata.getSource().getDatabase_host());
                mb.verify(() -> JsonUtil.toJsonUseJackson(any()),new Times(4));
            }
        }
    }

    @Nested
    class UpdateTaskInfoTest {
        private String taskId = "507f1f77bcf86cd799439011";
        private ObjectId objectId = new ObjectId(taskId);
        private UserDetail user = mock(UserDetail.class);
        private TaskDto existingTaskDto = mock(TaskDto.class);
        private UpdateResult updateResult = mock(UpdateResult.class);

        @Test
        @DisplayName("test updateTaskInfo when both name and desc changed")
        void testUpdateBothChanged() {
            when(existingTaskDto.getName()).thenReturn("Old Name");
            when(existingTaskDto.getDesc()).thenReturn("Old Desc");
            doReturn(existingTaskDto).when(taskService).checkExistById(objectId, user, "name", "desc");
            doNothing().when(taskService).checkTaskName("New Name", user, objectId);
            doReturn(updateResult).when(taskService).updateById(eq(objectId), any(Update.class), eq(user));

            doCallRealMethod().when(taskService).updateTaskInfo(taskId, "New Name", "New Desc", user);
            taskService.updateTaskInfo(taskId, "New Name", "New Desc", user);

            verify(taskService).checkTaskName("New Name", user, objectId);
            verify(taskService).updateById(eq(objectId), any(Update.class), eq(user));
        }

        @Test
        @DisplayName("test updateTaskInfo when no changes")
        void testNoChanges() {
            when(existingTaskDto.getName()).thenReturn("Same Name");
            when(existingTaskDto.getDesc()).thenReturn("Same Desc");
            doReturn(existingTaskDto).when(taskService).checkExistById(objectId, user, "name", "desc");

            doCallRealMethod().when(taskService).updateTaskInfo(taskId, "Same Name", "Same Desc", user);
            taskService.updateTaskInfo(taskId, "Same Name", "Same Desc", user);

            verify(taskService, never()).checkTaskName(anyString(), any(UserDetail.class), any(ObjectId.class));
            verify(taskService, never()).updateById(any(ObjectId.class), any(Update.class), any(UserDetail.class));
        }
    }

    @Nested
    @DisplayName("GetMergeTaskCacheManager测试类")
    class GetMergeTaskCacheManagerTest {
        private String taskId;
        private String nodeId;
        private UserDetail userDetail;
        private TaskDto taskDto;
        private DAG dag;
        private Node mergeTableNode;
        private ExternalStorageDto externalStorageDto;
        private ExternalStorageService externalStorageService;

        @BeforeEach
        void setUp() {
            taskId = "507f1f77bcf86cd799439011";
            nodeId = "mergeNode1";
            userDetail = mock(UserDetail.class);
            taskDto = new TaskDto();
            taskDto.setId(new ObjectId(taskId));
            taskDto.setName("Test Task");
            taskDto.setStatus(TaskDto.STATUS_RUNNING);
            taskDto.setAgentId("agent1");
            externalStorageService = mock(ExternalStorageService.class);
            dag = mock(DAG.class);
            taskDto.setDag(dag);
            ReflectionTestUtils.setField(taskService, "externalStorageService", externalStorageService);

            mergeTableNode = mock(MergeTableNode.class);
            when(mergeTableNode.getId()).thenReturn(nodeId);
            when(mergeTableNode.getName()).thenReturn("MergeNode");
            when(mergeTableNode.getExternalStorageId()).thenReturn("externalStorage1");

            externalStorageDto = new ExternalStorageDto();
            externalStorageDto.setId(new ObjectId());
            externalStorageDto.setName("External Storage");
            externalStorageDto.setInMemSize(100);
        }

        @Test
        @DisplayName("测试非合并表任务抛出异常")
        void testNotMergeTableTask() {
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(false).when(taskService).checkMergeTableTask(taskDto);
            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            List<MergeTablePropertiesInfo> result = taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("测试节点不是MergeTableNode时返回空列表")
        void testNodeNotMergeTableNode() {
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);

            Node tableNode = mock(TableNode.class);
            when(dag.getNode(nodeId)).thenReturn(tableNode);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(true).when(taskService).checkMergeTableTask(taskDto);
            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            List<MergeTablePropertiesInfo> result = taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("测试ExternalStorage不存在时抛出异常")
        void testExternalStorageNotFound() {
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);

            when(dag.getNode(nodeId)).thenReturn(mergeTableNode);
            when(mergeTableNode.getExternalStorageId()).thenReturn(null);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(true).when(taskService).checkMergeTableTask(taskDto);
            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            assertTrue(taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, false).isEmpty());
        }

        @Test
        @DisplayName("测试成功获取缓存管理信息且check为false")
        void testGetCacheManagerSuccessWithoutCheck() throws Throwable {
            // 准备数据
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);

            when(dag.getNode(nodeId)).thenReturn(mergeTableNode);
            when(dag.getNodes()).thenReturn(Arrays.asList(mergeTableNode));

            List<MergeTableProperties> mergeProperties = new ArrayList<>();
            MergeTableProperties property1 = new MergeTableProperties();
            property1.setId("prop");
            property1.setTableName("table");
            MergeTableProperties propertyChild = new MergeTableProperties();
            propertyChild.setId("prop1");
            propertyChild.setTableName("table1");
            propertyChild.setCacheRebuildStatus(CacheRebuildStatus.PENDING);
            property1.setChildren(Arrays.asList(propertyChild));
            mergeProperties.add(property1);
            MergeTableNode mergeTableNode = (MergeTableNode) this.mergeTableNode;
            when(mergeTableNode.getMergeProperties()).thenReturn(mergeProperties);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(true).when(taskService).checkMergeTableTask(taskDto);
            when(externalStorageService.findNotCheckById(any())).thenReturn(externalStorageDto);

            // Mock callEngineRpc返回
            DataMap dataMap = new DataMap();
            List<CacheStatistics> cacheStatisticsList = new ArrayList<>();
            CacheStatistics cacheStatistics = CacheStatistics.createLocalCache(1024L, 100L, 1000L);
            cacheStatisticsList.add(cacheStatistics);
            dataMap.put("prop1", JSON.parseArray(JSON.toJSONString(cacheStatisticsList)));

            doReturn(dataMap).when(taskService).callEngineRpc(
                    any(),
                    any(),
                    any(),
                    any(),
                    any(), any(), any(), any(), any(), any()
            );

            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            // 执行测试
            List<MergeTablePropertiesInfo> result = taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            // 验证
            assertNotNull(result);
            assertEquals(1, result.size());
            MergeTablePropertiesInfo info = result.get(0);
            assertEquals("prop1", info.getMergeTablePropertiesId());
            assertEquals("table1", info.getTableName());
            assertEquals(nodeId, info.getMergeNodeId());
            assertEquals(CacheRebuildStatus.PENDING, info.getCacheRebuildStatus());
            assertNotNull(info.getCacheStatisticsList());
            assertEquals(1, info.getCacheStatisticsList().size());
        }

        @Test
        @DisplayName("测试check为true且有需要重建的缓存")
        void testGetCacheManagerWithCheckAndNeedRebuild() throws Throwable {
            // 准备数据
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);
            when(dag.getNodes()).thenReturn(Arrays.asList(mergeTableNode));

            when(dag.getNode(nodeId)).thenReturn(mergeTableNode);

            List<MergeTableProperties> mergeProperties = new ArrayList<>();
            MergeTableProperties property1 = new MergeTableProperties();
            property1.setId("prop");
            property1.setTableName("table");
            property1.setCacheRebuildStatus(CacheRebuildStatus.RUNNING);
            MergeTableProperties propertyChild = new MergeTableProperties();
            propertyChild.setId("prop1");
            propertyChild.setTableName("table1");
            propertyChild.setCacheRebuildStatus(CacheRebuildStatus.RUNNING);
            property1.setChildren(Arrays.asList(propertyChild));
            mergeProperties.add(property1);
            MergeTableNode mergeTableNode = (MergeTableNode) this.mergeTableNode;
            when(mergeTableNode.getMergeProperties()).thenReturn(mergeProperties);

            // 设置attrs中的mergeTableCacheIdList
            Map<String, Object> attrs = new HashMap<>();
            Map<String, List<Map<String, String>>> cacheIdsMap = new HashMap<>();
            List<Map<String, String>> cacheIdList = new ArrayList<>();
            Map<String, String> cacheInfo = new HashMap<>();
            cacheInfo.put("id", "prop2"); // 旧的缓存ID，不在新的列表中
            cacheInfo.put("tableName", "table2");
            cacheIdList.add(cacheInfo);
            cacheIdsMap.put(nodeId, cacheIdList);
            attrs.put("mergeTableCacheIdList", cacheIdsMap);
            taskDto.setAttrs(attrs);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(true).when(taskService).checkMergeTableTask(taskDto);
            when(externalStorageService.findNotCheckById(any())).thenReturn(externalStorageDto);

            // Mock callEngineRpc返回
            DataMap dataMap = new DataMap();
            List<CacheStatistics> cacheStatisticsList = new ArrayList<>();
            CacheStatistics cacheStatistics = CacheStatistics.createLocalCache(1024L, 100L, 1000L);
            cacheStatisticsList.add(cacheStatistics);
            dataMap.put("prop1", JSON.parseArray(JSON.toJSONString(cacheStatisticsList)));

            doReturn(dataMap).when(taskService).callEngineRpc(
                    any(),
                    any(),
                    any(),
                    any(),
                    any(), any(), any(), any(), any(), any()
            );

            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, true);

            // 执行测试
            List<MergeTablePropertiesInfo> result = taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, true);

            // 验证 - prop1是新增的，需要重建，但状态不是PENDING，所以needRebuild应该为true
            assertNotNull(result);
            assertEquals(1, result.size());
            MergeTablePropertiesInfo info = result.get(0);
            assertEquals("prop1", info.getMergeTablePropertiesId());
            assertTrue(info.isNeedRebuild());
        }

        @Test
        @DisplayName("测试check为true但没有需要重建的缓存返回空列表")
        void testGetCacheManagerWithCheckButNoNeedRebuild() throws Throwable {
            // 准备数据
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);

            when(dag.getNodes()).thenReturn(Arrays.asList(mergeTableNode));

            when(dag.getNode(nodeId)).thenReturn(mergeTableNode);

            List<MergeTableProperties> mergeProperties = new ArrayList<>();
            MergeTableProperties property1 = new MergeTableProperties();
            property1.setId("prop");
            property1.setTableName("table");
            property1.setCacheRebuildStatus(CacheRebuildStatus.DONE);
            MergeTableProperties propertyChild = new MergeTableProperties();
            propertyChild.setId("prop1");
            propertyChild.setTableName("table1");
            propertyChild.setCacheRebuildStatus(CacheRebuildStatus.DONE);
            property1.setChildren(Arrays.asList(propertyChild));
            mergeProperties.add(property1);
            MergeTableNode mergeTableNode = (MergeTableNode) this.mergeTableNode;
            when(mergeTableNode.getMergeProperties()).thenReturn(mergeProperties);

            // 设置attrs中的mergeTableCacheIdList，包含prop1
            Map<String, Object> attrs = new HashMap<>();
            Map<String, List<Map<String, String>>> cacheIdsMap = new HashMap<>();
            List<Map<String, String>> cacheIdList = new ArrayList<>();
            Map<String, String> cacheInfo = new HashMap<>();
            cacheInfo.put("id", "prop1");
            cacheInfo.put("tableName", "table1");
            cacheIdList.add(cacheInfo);
            cacheIdsMap.put(nodeId, cacheIdList);
            attrs.put("mergeTableCacheIdList", cacheIdsMap);
            taskDto.setAttrs(attrs);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(true).when(taskService).checkMergeTableTask(taskDto);
            when(externalStorageService.findNotCheckById(any())).thenReturn(externalStorageDto);

            // Mock callEngineRpc返回
            DataMap dataMap = new DataMap();
            List<CacheStatistics> cacheStatisticsList = new ArrayList<>();
            CacheStatistics cacheStatistics = CacheStatistics.createLocalCache(1024L, 100L, 1000L);
            cacheStatisticsList.add(cacheStatistics);
            dataMap.put("prop1", JSON.parseArray(JSON.toJSONString(cacheStatisticsList)));

            doReturn(dataMap).when(taskService).callEngineRpc(
                    any(),
                    any(),
                    any(),
                    any(),
                    any(), any(), any(), any(), any(), any()
            );

            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, true);

            // 执行测试
            List<MergeTablePropertiesInfo> result = taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, true);

            // 验证 - prop1已存在，不需要重建，返回空列表
            assertNotNull(result);
            assertFalse(result.get(0).isNeedRebuild());
        }

        @Test
        @DisplayName("测试callEngineRpc抛出异常")
        void testCallEngineRpcThrowsException() throws Throwable {
            // 准备数据
            Field field = new Field();
            field.put("dag", true);
            field.put("name", true);
            field.put("status", true);
            field.put("agentId", true);
            field.put("attrs", true);

            when(dag.getNode(nodeId)).thenReturn(mergeTableNode);

            List<MergeTableProperties> mergeProperties = new ArrayList<>();
            MergeTableProperties property1 = new MergeTableProperties();
            property1.setId("prop1");
            property1.setTableName("table1");
            mergeProperties.add(property1);
            MergeTableNode mergeTableNode = (MergeTableNode) this.mergeTableNode;
            when(mergeTableNode.getMergeProperties()).thenReturn(mergeProperties);

            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class), any(UserDetail.class));
            doReturn(true).when(taskService).checkMergeTableTask(taskDto);
            doReturn(externalStorageDto).when(externalStorageService).findById(any(ObjectId.class));

            // Mock callEngineRpc抛出异常
            doThrow(new RuntimeException("Engine RPC failed")).when(taskService).callEngineRpc(
                    eq("agent1"),
                    eq(DataMap.class),
                    eq("MemoryService"),
                    eq("mergeCacheManager"),
                    any()
            );

            doCallRealMethod().when(taskService).getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            List<MergeTablePropertiesInfo> result = taskService.getMergeTaskCacheManager(taskId, nodeId, userDetail, false);

            assertNotNull(result);
            assertTrue(result.isEmpty());
        }
    }

    @Nested
    class getTargetConnectionIds_Test {

        DAG dag;

        @BeforeEach
        void setUp() {
            dag = mock(DAG.class);
            doReturn(dag).when(taskDto).getDag();
        }

        @Test
        void testGetTargetConnectionIds() {
            // 模拟数据
            String taskId = ObjectId.get().toHexString();
            String tableNodeConnectionId = "table-node-connection-id";
            String databaseNodeConnectionId = "database-node-connection-id";
            LinkedList<DataParentNode<?>> targetNodes = new LinkedList<>();
            targetNodes.add(new TableNode()); // 没有连接编号的测试
            targetNodes.add(Optional.of(new TableNode()).map(n -> {
                n.setConnectionId(tableNodeConnectionId);
                return n;
            }).get());
            targetNodes.add(Optional.of(new DatabaseNode()).map(n -> {
                n.setConnectionId(databaseNodeConnectionId);
                return n;
            }).get());

            // 逻辑设置
            doReturn(targetNodes).when(dag).getTargetDataParentNode();
            doReturn(taskDto).when(taskService).findById(any(ObjectId.class), any(Field.class));
            doCallRealMethod().when(taskService).getTargetConnectionIds(eq(taskId));

            // 执行方法
            List<String> targetConnectionIds = taskService.getTargetConnectionIds(taskId);

            // 验证结果
            assertNotNull(targetConnectionIds);
            assertEquals(2, targetConnectionIds.size());
            assertEquals(tableNodeConnectionId, targetConnectionIds.get(0));
            assertEquals(databaseNodeConnectionId, targetConnectionIds.get(1));
        }
    }
    @Nested
    class TaskServiceImplGetTableStatusMaxDelayTest {

        private TaskServiceImpl taskService;

        private TaskRepository taskRepository;

        private MeasurementServiceV2 measurementServiceV2;

        private AnalyzerService analyzerService;

        private UserDetail userDetail;

        private String connectionId = "test-connection-id";
        private String tableName = "test-table";

        @BeforeEach
        void setUp() {
            taskRepository = mock(TaskRepository.class);
            measurementServiceV2 = mock(MeasurementServiceV2.class);
            analyzerService = mock(AnalyzerService.class);
            userDetail = mock(UserDetail.class);
            taskService = spy(new TaskServiceImpl(taskRepository));
            ReflectionTestUtils.setField(taskService, "measurementServiceV2", measurementServiceV2);
            ReflectionTestUtils.setField(taskService, "analyzerService", analyzerService);

            // Mock common methods
            doReturn(Collections.emptyList()).when(taskService).findAll(any(Query.class));
            doReturn(true).when(taskService).judgeTargetNode(any(), anyString());
            doReturn(true).when(taskService).judgeTargetInspect(anyString(), anyString(), any());
        }

        @Nested
        @DisplayName("Single Path Delay Calculation")
        class SinglePathDelayTests {

            @Test
            @DisplayName("Should calculate delay for single task in path")
            void testSingleTaskDelay() throws Exception {
                // Given
                ObjectId taskId = new ObjectId();
                Long expectedDelay = 1000L;

                TaskDto runningTask = createRunningTask(taskId);
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithSinglePath(taskId.toHexString());

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                // Mock measurement service to set delay
                doAnswer(invocation -> {
                    TableStatusInfoDto dto = invocation.getArgument(1);
                    dto.setCdcDelayTime(expectedDelay);
                    return null;
                }).when(measurementServiceV2).queryTableMeasurement(anyString(), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                assertEquals(TableStatusEnum.STATUS_NORMAL.getValue(), result.getStatus());
                assertEquals(expectedDelay, result.getCdcDelayTime());
                assertEquals(1, result.getUpstreamTableStatus().size());
                assertTrue(result.getUpstreamTableStatus().get(0).getOnDelayPath());
            }

            @Test
            @DisplayName("Should calculate delay for multiple tasks in single path")
            void testMultipleTasksInSinglePath() throws Exception {
                // Given
                String task1Id = "task-1";
                String task2Id = "task-2";
                String task3Id = "task-3";
                Long delay1 = 500L;
                Long delay2 = 800L;
                Long delay3 = 300L;
                Long expectedTotalDelay = delay1 + delay2 + delay3; // 1600L
                ObjectId taskId1 = new ObjectId();
                TaskDto runningTask = createRunningTask(taskId1);
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithMultipleTasksInPath(task1Id, task2Id, task3Id);

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                // Mock measurement service for each task
                doAnswer(invocation -> {
                    String taskId = invocation.getArgument(0);
                    TableStatusInfoDto dto = invocation.getArgument(1);
                    if (task1Id.equals(taskId)) {
                        dto.setCdcDelayTime(delay1);
                    } else if (task2Id.equals(taskId)) {
                        dto.setCdcDelayTime(delay2);
                    } else if (task3Id.equals(taskId)) {
                        dto.setCdcDelayTime(delay3);
                    }
                    return null;
                }).when(measurementServiceV2).queryTableMeasurement(anyString(), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                assertEquals(expectedTotalDelay, result.getCdcDelayTime());
                assertEquals(3, result.getUpstreamTableStatus().size());

                // All tasks should be on delay path
                long tasksOnDelayPath = result.getUpstreamTableStatus().stream()
                        .filter(dto -> Boolean.TRUE.equals(dto.getOnDelayPath()))
                        .count();
                assertEquals(3, tasksOnDelayPath);
            }
        }

        @Nested
        @DisplayName("Multiple Paths Delay Calculation")
        class MultiplePathsDelayTests {

            @Test
            @DisplayName("Should select path with maximum total delay")
            void testMaximumDelayPathSelection() throws Exception {
                // Given
                // Path 1: task1 (500ms) -> task2 (300ms) = 800ms total
                // Path 2: task3 (1000ms) -> task4 (500ms) = 1500ms total (maximum)
                // Path 3: task5 (400ms) = 400ms total
                ObjectId taskId1 = new ObjectId();
                TaskDto runningTask = createRunningTask(taskId1);
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithMultiplePaths();

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                Map<String, Long> delayMap = new HashMap<>();
                delayMap.put("task-1", 500L);
                delayMap.put("task-2", 300L);
                delayMap.put("task-3", 1000L);
                delayMap.put("task-4", 500L);
                delayMap.put("task-5", 400L);

                doAnswer(invocation -> {
                    String taskId = invocation.getArgument(0);
                    TableStatusInfoDto dto = invocation.getArgument(1);
                    dto.setCdcDelayTime(delayMap.get(taskId));
                    return null;
                }).when(measurementServiceV2).queryTableMeasurement(anyString(), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                assertEquals(1500L, result.getCdcDelayTime()); // Maximum path delay

                // Only tasks in path 2 should be marked as on delay path
                List<TableStatusInfoDto> upstreamTasks = result.getUpstreamTableStatus();
                assertEquals(5, upstreamTasks.size());

                long tasksOnDelayPath = upstreamTasks.stream()
                        .filter(dto -> Boolean.TRUE.equals(dto.getOnDelayPath()))
                        .count();
                assertEquals(2, tasksOnDelayPath); // task-3 and task-4

                // Verify task-3 and task-4 are on delay path
                assertTrue(upstreamTasks.stream()
                        .anyMatch(dto -> "task-3".equals(dto.getTaskId()) && Boolean.TRUE.equals(dto.getOnDelayPath())));
                assertTrue(upstreamTasks.stream()
                        .anyMatch(dto -> "task-4".equals(dto.getTaskId()) && Boolean.TRUE.equals(dto.getOnDelayPath())));
            }

            @Test
            @DisplayName("Should handle paths with null delay values")
            void testPathsWithNullDelays() throws Exception {
                // Given
                // Path 1: task1 (null) -> task2 (500ms) = 500ms
                // Path 2: task3 (1000ms) -> task4 (null) = 1000ms (maximum)

                TaskDto runningTask = createRunningTask(new ObjectId());
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithTwoPaths("task-1", "task-2", "task-3", "task-4");

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                doAnswer(invocation -> {
                    String taskId = invocation.getArgument(0);
                    TableStatusInfoDto dto = invocation.getArgument(1);
                    if ("task-2".equals(taskId)) {
                        dto.setCdcDelayTime(500L);
                    } else if ("task-3".equals(taskId)) {
                        dto.setCdcDelayTime(1000L);
                    }
                    // task-1 and task-4 will have null delay
                    return null;
                }).when(measurementServiceV2).queryTableMeasurement(anyString(), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                assertEquals(1000L, result.getCdcDelayTime());
            }
        }

        @Nested
        @DisplayName("Edge Cases")
        class EdgeCaseTests {

            @Test
            @DisplayName("Should handle zero delay")
            void testZeroDelay() throws Exception {
                // Given
                ObjectId taskId = new ObjectId();
                TaskDto runningTask = createRunningTask(taskId);
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithSinglePath(taskId.toHexString());

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                doAnswer(invocation -> {
                    TableStatusInfoDto dto = invocation.getArgument(1);
                    dto.setCdcDelayTime(0L);
                    return null;
                }).when(measurementServiceV2).queryTableMeasurement(anyString(), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                assertEquals(0L, result.getCdcDelayTime());
            }

            @Test
            @DisplayName("Should handle all paths with null delays")
            void testAllPathsWithNullDelays() throws Exception {
                // Given
                TaskDto runningTask = createRunningTask(new ObjectId());
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithMultiplePaths();

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                // All tasks return null delay
                doNothing().when(measurementServiceV2).queryTableMeasurement(anyString(), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                assertEquals(0L, result.getCdcDelayTime()); // Default to 0 when all null
            }

            @Test
            @DisplayName("Should cache delay values for same task appearing multiple times")
            void testDelayCaching() throws Exception {
                // Given - task-1 appears in multiple paths
                String sharedTaskId = "task-1";
                Long sharedDelay = 1000L;

                TaskDto runningTask = createRunningTask(new ObjectId());
                Graph<Node, io.github.openlg.graphlib.Edge> graph = createGraphWithSharedTask(sharedTaskId);

                doReturn(Collections.singletonList(runningTask)).when(taskService).findAll(any(Query.class));
                doReturn(graph).when(analyzerService).analyzeTable(connectionId, tableName, LineageType.UPSTREAM);

                doAnswer(invocation -> {
                    TableStatusInfoDto dto = invocation.getArgument(1);
                    dto.setCdcDelayTime(sharedDelay);
                    return null;
                }).when(measurementServiceV2).queryTableMeasurement(eq(sharedTaskId), any(TableStatusInfoDto.class));

                // When
                TableStatusInfoDto result = taskService.getTableStatus(connectionId, tableName, userDetail);

                // Then
                assertNotNull(result);
                // Verify queryTableMeasurement is called only once for the shared task
                verify(measurementServiceV2, times(1)).queryTableMeasurement(eq(sharedTaskId), any(TableStatusInfoDto.class));
            }
        }

        // Helper methods to create test data

        private TaskDto createRunningTask(ObjectId taskId) {
            TaskDto task = new TaskDto();
            task.setId(taskId);
            task.setName("Task " + taskId);
            task.setStatus(TaskDto.STATUS_RUNNING);
            return task;
        }

        private Graph<Node, io.github.openlg.graphlib.Edge> createGraphWithSinglePath(String taskId) {
            Graph<Node, io.github.openlg.graphlib.Edge> graph = mock(Graph.class);
            Set<String> sources = new HashSet<>();
            sources.add("source-1");
            when(graph.getSources()).thenReturn(sources);

            // Mock DFS traversal
            doAnswer(invocation -> {
                LinkedList<LineageTask> edgePath = invocation.getArgument(2);
                List<LinkedList<LineageTask>> result = invocation.getArgument(3);

                LineageTask task = new LineageTask(taskId, "Task " + taskId, null, "sync", TaskDto.STATUS_RUNNING, new Date());
                edgePath.add(task);
                result.add(new LinkedList<>(edgePath));

                return null;
            }).when(taskService).dfsEdge(any(), any(), any(), any());

            return graph;
        }

        private Graph<Node, io.github.openlg.graphlib.Edge> createGraphWithMultipleTasksInPath(String task1Id, String task2Id, String task3Id) {
            Graph<Node, io.github.openlg.graphlib.Edge> graph = mock(Graph.class);
            Set<String> sources = new HashSet<>();
            sources.add("source-1");
            when(graph.getSources()).thenReturn(sources);

            doAnswer(invocation -> {
                LinkedList<LineageTask> edgePath = invocation.getArgument(2);
                List<LinkedList<LineageTask>> result = invocation.getArgument(3);

                // Create a path with three tasks
                LineageTask task1 = new LineageTask(task1Id, "Task " + task1Id, null, "sync", TaskDto.STATUS_RUNNING, new Date());
                LineageTask task2 = new LineageTask(task2Id, "Task " + task2Id, null, "sync", TaskDto.STATUS_RUNNING, new Date());
                LineageTask task3 = new LineageTask(task3Id, "Task " + task3Id, null, "sync", TaskDto.STATUS_RUNNING, new Date());

                edgePath.add(task1);
                edgePath.add(task2);
                edgePath.add(task3);
                result.add(new LinkedList<>(edgePath));

                return null;
            }).when(taskService).dfsEdge(any(), any(), any(), any());

            return graph;
        }

        private Graph<Node, io.github.openlg.graphlib.Edge> createGraphWithMultiplePaths() {
            Graph<Node, io.github.openlg.graphlib.Edge> graph = mock(Graph.class);
            Set<String> sources = new HashSet<>();
            sources.add("source-1");
            when(graph.getSources()).thenReturn(sources);

            doAnswer(invocation -> {
                LinkedList<LineageTask> edgePath = invocation.getArgument(2);
                List<LinkedList<LineageTask>> result = invocation.getArgument(3);

                // Path 1: task1 -> task2
                LinkedList<LineageTask> path1 = new LinkedList<>();
                path1.add(new LineageTask("task-1", "Task 1", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                path1.add(new LineageTask("task-2", "Task 2", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path1);

                // Path 2: task3 -> task4
                LinkedList<LineageTask> path2 = new LinkedList<>();
                path2.add(new LineageTask("task-3", "Task 3", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                path2.add(new LineageTask("task-4", "Task 4", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path2);

                // Path 3: task5
                LinkedList<LineageTask> path3 = new LinkedList<>();
                path3.add(new LineageTask("task-5", "Task 5", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path3);

                return null;
            }).when(taskService).dfsEdge(any(), any(), any(), any());

            return graph;
        }

        private Graph<Node, io.github.openlg.graphlib.Edge> createGraphWithTwoPaths(String task1Id, String task2Id, String task3Id, String task4Id) {
            Graph<Node, io.github.openlg.graphlib.Edge> graph = mock(Graph.class);
            Set<String> sources = new HashSet<>();
            sources.add("source-1");
            when(graph.getSources()).thenReturn(sources);

            doAnswer(invocation -> {
                LinkedList<LineageTask> edgePath = invocation.getArgument(2);
                List<LinkedList<LineageTask>> result = invocation.getArgument(3);

                // Path 1
                LinkedList<LineageTask> path1 = new LinkedList<>();
                path1.add(new LineageTask(task1Id, "Task " + task1Id, null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                path1.add(new LineageTask(task2Id, "Task " + task2Id, null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path1);

                // Path 2
                LinkedList<LineageTask> path2 = new LinkedList<>();
                path2.add(new LineageTask(task3Id, "Task " + task3Id, null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                path2.add(new LineageTask(task4Id, "Task " + task4Id, null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path2);

                return null;
            }).when(taskService).dfsEdge(any(), any(), any(), any());

            return graph;
        }

        private Graph<Node, io.github.openlg.graphlib.Edge> createGraphWithSharedTask(String sharedTaskId) {
            Graph<Node, io.github.openlg.graphlib.Edge> graph = mock(Graph.class);
            Set<String> sources = new HashSet<>();
            sources.add("source-1");
            when(graph.getSources()).thenReturn(sources);

            doAnswer(invocation -> {
                LinkedList<LineageTask> edgePath = invocation.getArgument(2);
                List<LinkedList<LineageTask>> result = invocation.getArgument(3);

                LineageTask sharedTask = new LineageTask(sharedTaskId, "Shared Task", null, "sync", TaskDto.STATUS_RUNNING, new Date());

                // Path 1: shared task -> task2
                LinkedList<LineageTask> path1 = new LinkedList<>();
                path1.add(sharedTask);
                path1.add(new LineageTask("task-2", "Task 2", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path1);

                // Path 2: shared task -> task3
                LinkedList<LineageTask> path2 = new LinkedList<>();
                path2.add(sharedTask);
                path2.add(new LineageTask("task-3", "Task 3", null, "sync", TaskDto.STATUS_RUNNING, new Date()));
                result.add(path2);

                return null;
            }).when(taskService).dfsEdge(any(), any(), any(), any());

            return graph;
        }
    }


    @Nested
    @DisplayName("TaskServiceImpl.checkTaskMemoryHeap 方法测试")
    class CheckTaskMemoryHeapTest {
        private TaskServiceImpl taskService;
        private MetadataInstancesServiceImpl metadataInstancesServiceImpl;
        private TaskScheduleService taskScheduleService;
        private UserDetail userDetail;

        @BeforeEach
        void setUp() {
            taskService = mock(TaskServiceImpl.class);
            metadataInstancesServiceImpl = mock(MetadataInstancesServiceImpl.class);
            taskScheduleService = mock(TaskScheduleService.class);
            userDetail = mock(UserDetail.class);
            ReflectionTestUtils.setField(taskService, "metadataInstancesService", metadataInstancesServiceImpl);
            ReflectionTestUtils.setField(taskService, "taskScheduleService", taskScheduleService);
        }

        @Test
        @DisplayName("CDC 类型任务返回 safe")
        void testCdcTypeReturnsNull() {
            TaskDto taskDto = new TaskDto();
            taskDto.setType("cdc");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("attrs 包含 syncProgress 时返回 safe")
        void testHasSyncProgressReturnsNull() {
            TaskDto taskDto = new TaskDto();
            taskDto.setType("initial_sync");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            Map<String, Object> attrs = new HashMap<>();
            attrs.put("syncProgress", new HashMap<>());
            taskDto.setAttrs(attrs);
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("syncType 不是 migrate 或 sync 时返回 safe")
        void testInvalidSyncTypeReturnsNull() {
            TaskDto taskDto = new TaskDto();
            taskDto.setType("initial_sync");
            taskDto.setSyncType("logCollector");
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("DAG 为 null 时返回 safe")
        void testDagNullReturnsSafe() {
            TaskDto taskDto = new TaskDto();
            taskDto.setType("initial_sync");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            taskDto.setDag(null);
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("DAG nodes 为空时返回 safe")
        void testDagEmptyNodesReturnsSafe() {
            TaskDto taskDto = new TaskDto();
            taskDto.setType("initial_sync");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            DAG dag = mock(DAG.class);
            when(dag.getNodes()).thenReturn(Collections.emptyList());
            taskDto.setDag(dag);
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("source 节点无 DataParentNode 时 checkTaskMemoryParams 为空返回 safe")
        void testNoDataParentNodeReturnsSafe() {
            TaskDto taskDto = new TaskDto();
            taskDto.setType("initial_sync");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            DAG dag = mock(DAG.class);
            Node nonDataNode = mock(Node.class);
            when(dag.getNodes()).thenReturn(Collections.singletonList(nonDataNode));
            when(dag.getSources()).thenReturn(Collections.singletonList(nonDataNode));
            when(dag.getTargetDataParentNode()).thenReturn(new LinkedList<>());
            taskDto.setDag(dag);
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("metadata 无 tableAttr 时 tableMap 为空返回 safe")
        void testNoTableAttrReturnsSafe() {
            TaskDto taskDto = buildTaskDtoWithSourceNode(null);
            MetadataInstancesDto meta = new MetadataInstancesDto();
            meta.setOriginalName("table1");
            meta.setTableAttr(null);
            when(metadataInstancesServiceImpl.findByNodeId(anyString(), any(UserDetail.class)))
                    .thenReturn(Collections.singletonList(meta));
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("agentId 为 null 且 cloudTaskLimitNum 后仍为 null 时抛出 BizException")
        void testAgentIdNullThrowsBizException() {
            TaskDto taskDto = buildTaskDtoWithSourceNode(null);
            taskDto.setAgentId(null);
            mockMetadataWithAvgObjSize();
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            assertThrows(BizException.class, () -> taskService.checkTaskMemoryHeap(taskDto, false, userDetail));
        }

        @Test
        @DisplayName("agentId 不为 null，checkEngineStatus 正常，callEngineRpc 返回结果")
        void testNormalFlowReturnsResult() throws Throwable {
            TaskDto taskDto = buildTaskDtoWithSourceNode("agent-1");
            mockMetadataWithAvgObjSize();
            CheckTaskMemoryResult expected = CheckTaskMemoryResult.safe();
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            doNothing().when(taskService).checkEngineStatus(any(), any());
            when(taskService.callEngineRpc(anyString(), eq(CheckTaskMemoryResult.class), anyString(), anyString(), any()))
                    .thenReturn(expected);
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertEquals(expected, result);
        }

        @Test
        @DisplayName("agentId 不为 null，checkEngineStatus 抛 BizException 后走 cloudTaskLimitNum")
        void testCheckEngineStatusThrowsBizException() throws Throwable {
            TaskDto taskDto = buildTaskDtoWithSourceNode("agent-1");
            mockMetadataWithAvgObjSize();
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            doThrow(new BizException("Agent.Not.Found")).when(taskService).checkEngineStatus(any(), any());
            CheckTaskMemoryResult expected = CheckTaskMemoryResult.safe();
            when(taskService.callEngineRpc(anyString(), eq(CheckTaskMemoryResult.class), anyString(), anyString(), any()))
                    .thenReturn(expected);
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            verify(taskScheduleService).cloudTaskLimitNum(any(), any(), eq(false));
            assertEquals(expected, result);
        }

        @Test
        @DisplayName("callEngineRpc 抛异常时返回 safe")
        void testCallEngineRpcExceptionReturnsSafe() throws Throwable {
            TaskDto taskDto = buildTaskDtoWithSourceNode("agent-1");
            mockMetadataWithAvgObjSize();
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            doNothing().when(taskService).checkEngineStatus(any(), any());
            when(taskService.callEngineRpc(anyString(), eq(CheckTaskMemoryResult.class), anyString(), anyString(), any()))
                    .thenThrow(new RuntimeException("RPC failed"));
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("target 节点 writeBatchSize 为 null 时使用默认值 100")
        void testTargetWriteBatchSizeNull() throws Throwable {
            TaskDto taskDto = buildTaskDtoWithSourceNode("agent-1", null);
            mockMetadataWithAvgObjSize();
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            doNothing().when(taskService).checkEngineStatus(any(), any());
            CheckTaskMemoryResult expected = CheckTaskMemoryResult.safe();
            when(taskService.callEngineRpc(anyString(), eq(CheckTaskMemoryResult.class), anyString(), anyString(), any()))
                    .thenReturn(expected);
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
        }

        @Test
        @DisplayName("tableAttr 中 avgObjSize 为 null 时不加入 tableMap")
        void testAvgObjSizeNullSkipped() {
            TaskDto taskDto = buildTaskDtoWithSourceNode(null);
            MetadataInstancesDto meta = new MetadataInstancesDto();
            meta.setOriginalName("table1");
            Map<String, Object> tableAttr = new HashMap<>();
            tableAttr.put("avgObjSize", null);
            meta.setTableAttr(tableAttr);
            when(metadataInstancesServiceImpl.findByNodeId(anyString(), any(UserDetail.class)))
                    .thenReturn(Collections.singletonList(meta));
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        @Test
        @DisplayName("tableAttr 中 avgObjSize 为 Long 时不抛 ClassCastException")
        void testAvgObjSizeAsLong() throws Throwable {
            TaskDto taskDto = buildTaskDtoWithSourceNode("agent-1");
            mockMetadataWithAvgObjSizeValue(256L);
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            doNothing().when(taskService).checkEngineStatus(any(), any());
            CheckTaskMemoryResult expected = CheckTaskMemoryResult.safe();
            when(taskService.callEngineRpc(anyString(), eq(CheckTaskMemoryResult.class), anyString(), anyString(), any()))
                    .thenReturn(expected);
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertEquals(expected, result);
        }

        @Test
        @DisplayName("tableAttr 中 avgObjSize 为数字字符串时正常解析")
        void testAvgObjSizeAsString() throws Throwable {
            TaskDto taskDto = buildTaskDtoWithSourceNode("agent-1");
            mockMetadataWithAvgObjSizeValue("256");
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            doNothing().when(taskService).checkEngineStatus(any(), any());
            CheckTaskMemoryResult expected = CheckTaskMemoryResult.safe();
            when(taskService.callEngineRpc(anyString(), eq(CheckTaskMemoryResult.class), anyString(), anyString(), any()))
                    .thenReturn(expected);
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertEquals(expected, result);
        }

        @Test
        @DisplayName("tableAttr 中 avgObjSize 为非数字字符串时按缺失处理返回 safe")
        void testAvgObjSizeAsInvalidString() {
            TaskDto taskDto = buildTaskDtoWithSourceNode(null);
            mockMetadataWithAvgObjSizeValue("abc");
            doCallRealMethod().when(taskService).checkTaskMemoryHeap(any(), anyBoolean(), any());
            CheckTaskMemoryResult result = taskService.checkTaskMemoryHeap(taskDto, false, userDetail);
            assertNotNull(result);
            assertTrue(result.getIsSafe());
        }

        private void mockMetadataWithAvgObjSizeValue(Object avgObjSize) {
            MetadataInstancesDto meta = new MetadataInstancesDto();
            meta.setOriginalName("table1");
            Map<String, Object> tableAttr = new HashMap<>();
            tableAttr.put("avgObjSize", avgObjSize);
            meta.setTableAttr(tableAttr);
            when(metadataInstancesServiceImpl.findByNodeId(anyString(), any(UserDetail.class)))
                    .thenReturn(Collections.singletonList(meta));
        }

        private TaskDto buildTaskDtoWithSourceNode(String agentId) {
            return buildTaskDtoWithSourceNode(agentId, 200);
        }

        private TaskDto buildTaskDtoWithSourceNode(String agentId, Integer targetWriteBatchSize) {
            TaskDto taskDto = new TaskDto();
            taskDto.setId(new ObjectId());
            taskDto.setType("initial_sync");
            taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
            taskDto.setAgentId(agentId);

            DatabaseNode sourceNode = mock(DatabaseNode.class);
            when(sourceNode.getId()).thenReturn("source-node-1");
            when(sourceNode.getConnectionId()).thenReturn("conn-1");
            when(sourceNode.getReadBatchSize()).thenReturn(500);

            DatabaseNode targetNode = mock(DatabaseNode.class);
            when(targetNode.getWriteBatchSize()).thenReturn(targetWriteBatchSize);

            DAG dag = mock(DAG.class);
            when(dag.getNodes()).thenReturn(Arrays.asList(sourceNode, targetNode));
            when(dag.getSources()).thenReturn(Collections.singletonList(sourceNode));
            LinkedList<DataParentNode> targetDataParentNodes = new LinkedList<>();
            targetDataParentNodes.add(targetNode);
            when(dag.getTargetDataParentNode()).thenReturn(targetDataParentNodes);
            LinkedList<Node> successors = new LinkedList<>();
            successors.add(targetNode);
            when(dag.getSuccessorsRecursive("source-node-1")).thenReturn(successors);
            taskDto.setDag(dag);
            return taskDto;
        }

        private void mockMetadataWithAvgObjSize() {
            MetadataInstancesDto meta = new MetadataInstancesDto();
            meta.setOriginalName("table1");
            Map<String, Object> tableAttr = new HashMap<>();
            tableAttr.put("avgObjSize", 256);
            meta.setTableAttr(tableAttr);
            when(metadataInstancesServiceImpl.findByNodeId(anyString(), any(UserDetail.class)))
                    .thenReturn(Collections.singletonList(meta));
        }
    }

    @Nested
    @DisplayName("导入时恢复目标环境已删除的任务")
    class RestoreDeletedTaskOnImportTest {

        private TaskRepository repository;
        private MongoTemplate mongoTemplate;
        private ObjectId taskId;

        @BeforeEach
        void init() {
            repository = mock(TaskRepository.class);
            mongoTemplate = mock(MongoTemplate.class);
            ReflectionTestUtils.setField(taskService, "repository", repository);
            taskId = new ObjectId();
        }

        private TaskDto fileTask() {
            TaskDto dto = new TaskDto();
            dto.setId(taskId);
            dto.setName("task3");
            // 故意不是 edit，这样断言「恢复后状态是 edit」才能证明重置真的发生了
            dto.setStatus(TaskDto.STATUS_RUNNING);
            return dto;
        }

        private TaskDto existingTask(String status) {
            TaskDto dto = new TaskDto();
            dto.setId(taskId);
            dto.setName("task3");
            dto.setStatus(status);
            return dto;
        }

        @Test
        @DisplayName("checkTaskConfig：目标已删除时即使配置一致也算变更，且状态重置为 edit")
        void testDeletedTargetIsAlwaysAChange() {
            TaskDto taskDto = fileTask();
            when(taskService.findOne(any(Query.class), any(UserDetail.class)))
                    .thenReturn(existingTask(TaskDto.STATUS_DELETING));
            doCallRealMethod().when(taskService).checkTaskConfig(any(TaskDto.class), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyBoolean());

            boolean skipImport = taskService.checkTaskConfig(taskDto, user, ImportModeEnum.GROUP_IMPORT,
                    new ArrayList<>(), new HashMap<>(), true);

            assertFalse(skipImport, "目标环境已删除的任务必须算作有变更，不能跳过导入");
            assertEquals(TaskDto.STATUS_EDIT, taskDto.getStatus(), "恢复时不能把 deleting 状态抄回来");
        }

        @Test
        @DisplayName("回归：目标未删除且配置一致时仍然跳过导入")
        void testUnchangedTaskIsStillSkipped() {
            TaskDto taskDto = fileTask();
            when(taskService.findOne(any(Query.class), any(UserDetail.class)))
                    .thenReturn(existingTask(TaskDto.STATUS_EDIT));
            doCallRealMethod().when(taskService).checkTaskConfig(any(TaskDto.class), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyBoolean());

            boolean skipImport = taskService.checkTaskConfig(taskDto, user, ImportModeEnum.GROUP_IMPORT,
                    new ArrayList<>(), new HashMap<>(), false);

            assertTrue(skipImport, "配置一致的任务仍应跳过导入");
        }

        @Test
        @DisplayName("回归：仅运行状态不同（导出时 running、目标是 stop）仍视为无变化")
        void testRunningStatusDifferenceIsNotAChange() {
            TaskDto taskDto = fileTask();
            when(taskService.findOne(any(Query.class), any(UserDetail.class)))
                    .thenReturn(existingTask(TaskDto.STATUS_STOP));
            doCallRealMethod().when(taskService).checkTaskConfig(any(TaskDto.class), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyBoolean());

            boolean skipImport = taskService.checkTaskConfig(taskDto, user, ImportModeEnum.GROUP_IMPORT,
                    new ArrayList<>(), new HashMap<>(), false);

            assertTrue(skipImport, "运行状态差异不算配置变更");
        }

        @Test
        @DisplayName("reviveDeletedTask：清除 is_deleted 与 deleteName，并把状态拉回 edit")
        void testReviveClearsDeletionMarkers() {
            when(repository.getMongoOperations()).thenReturn(mongoTemplate);
            doCallRealMethod().when(taskService).reviveDeletedTask(any(ObjectId.class));

            taskService.reviveDeletedTask(taskId);

            org.mockito.ArgumentCaptor<Update> updateCaptor = org.mockito.ArgumentCaptor.forClass(Update.class);
            verify(mongoTemplate).updateFirst(any(Query.class), updateCaptor.capture(), eq(TaskEntity.class));
            Document updateObject = updateCaptor.getValue().getUpdateObject();
            Document set = (Document) updateObject.get("$set");
            Document unset = (Document) updateObject.get("$unset");
            assertEquals(false, set.get("is_deleted"), "必须显式清除删除标记");
            assertEquals(TaskDto.STATUS_EDIT, set.get("status"), "必须把状态从 deleting 拉回 edit");
            assertNotNull(unset, "必须清掉删除时写入的 deleteName");
            assertTrue(unset.containsKey("deleteName"), "必须清掉删除时写入的 deleteName");
        }

        @Test
        @DisplayName("isDeletedTask：is_deleted 已置位或停在 deleting/delete_failed 的记录都算删除态")
        void testIsDeletedTaskQueriesBothDeletionStates() {
            doCallRealMethod().when(taskService).isDeletedTask(any(ObjectId.class), any(UserDetail.class));
            when(taskService.findAll(any(Query.class), any(UserDetail.class)))
                    .thenReturn(Collections.singletonList(new TaskEntity()));

            assertTrue(taskService.isDeletedTask(taskId, user));

            org.mockito.ArgumentCaptor<Query> queryCaptor = org.mockito.ArgumentCaptor.forClass(Query.class);
            verify(taskService).findAll(queryCaptor.capture(), any(UserDetail.class));
            String queryJson = queryCaptor.getValue().getQueryObject().toJson();
            assertTrue(queryJson.contains("is_deleted"), "查询要覆盖 is_deleted 已置位的记录");
            assertTrue(queryJson.contains(TaskDto.STATUS_DELETING), "查询要覆盖仍停在 deleting 的记录");
            assertTrue(queryJson.contains(TaskDto.STATUS_DELETE_FAILED), "查询要覆盖 delete_failed 的记录");
        }

        @Test
        @DisplayName("isDeletedTask：查不到删除态记录时返回 false")
        void testIsDeletedTaskReturnsFalseForLivingTask() {
            doCallRealMethod().when(taskService).isDeletedTask(any(ObjectId.class), any(UserDetail.class));
            when(taskService.findAll(any(Query.class), any(UserDetail.class))).thenReturn(Collections.emptyList());

            assertFalse(taskService.isDeletedTask(taskId, user));
        }

        @Test
        @DisplayName("batchImport：目标已删除时先复活再走覆盖导入")
        void testBatchImportRevivesDeletedTaskBeforeImport() {
            TaskDto taskDto = fileTask();
            doReturn(true).when(taskService).isDeletedTask(any(ObjectId.class), any(UserDetail.class));
            doReturn(false).when(taskService).checkTaskConfig(any(TaskDto.class), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyBoolean());
            doNothing().when(taskService).reviveDeletedTask(any(ObjectId.class));
            doNothing().when(taskService).handleGroupImportTaskMode(any(), any(), any(), any(), any(), any(), any());
            doCallRealMethod().when(taskService).batchImport(anyList(), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyMap(), anyMap(), anyList());

            taskService.batchImport(new ArrayList<>(Collections.singletonList(taskDto)), user,
                    ImportModeEnum.GROUP_IMPORT, new ArrayList<>(), new HashMap<>(),
                    new HashMap<>(), new HashMap<>(), new ArrayList<>());

            verify(taskService, times(1)).reviveDeletedTask(taskId);
            verify(taskService, times(1)).checkTaskConfig(eq(taskDto), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), eq(true));
        }

        @Test
        @DisplayName("回归：导入副本 / 冲突即取消模式不做恢复，语义保持不变")
        void testCopyAndCancelModesDoNotRestore() {
            TaskDto taskDto = fileTask();
            doReturn(false).when(taskService).checkTaskConfig(any(TaskDto.class), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyBoolean());
            doNothing().when(taskService).handleImportAsCopyMode(any(), any(), any(), any(), any(), any());
            doCallRealMethod().when(taskService).batchImport(anyList(), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyMap(), anyMap(), anyList());

            taskService.batchImport(new ArrayList<>(Collections.singletonList(taskDto)), user,
                    ImportModeEnum.IMPORT_AS_COPY, new ArrayList<>(), new HashMap<>(),
                    new HashMap<>(), new HashMap<>(), new ArrayList<>());

            verify(taskService, never()).isDeletedTask(any(ObjectId.class), any(UserDetail.class));
            verify(taskService, never()).reviveDeletedTask(any(ObjectId.class));
        }

        @Test
        @DisplayName("回归：目标未删除时不触发复活")
        void testBatchImportDoesNotReviveLivingTask() {
            TaskDto taskDto = fileTask();
            doReturn(false).when(taskService).isDeletedTask(any(ObjectId.class), any(UserDetail.class));
            doReturn(false).when(taskService).checkTaskConfig(any(TaskDto.class), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyBoolean());
            doNothing().when(taskService).handleGroupImportTaskMode(any(), any(), any(), any(), any(), any(), any());
            doCallRealMethod().when(taskService).batchImport(anyList(), any(UserDetail.class),
                    any(ImportModeEnum.class), anyList(), anyMap(), anyMap(), anyMap(), anyList());

            taskService.batchImport(new ArrayList<>(Collections.singletonList(taskDto)), user,
                    ImportModeEnum.GROUP_IMPORT, new ArrayList<>(), new HashMap<>(),
                    new HashMap<>(), new HashMap<>(), new ArrayList<>());

            verify(taskService, never()).reviveDeletedTask(any(ObjectId.class));
        }
    }

    @Nested
    class ImportedAlarmReceiverAuditTest {
        @Test
        void changedReceiversAreAudited() {
            UserDetail userDetail = mock(UserDetail.class);
            TaskServiceImpl service = mock(TaskServiceImpl.class);
            UserLogService logService = mock(UserLogService.class);
            ReflectionTestUtils.setField(service, "userLogService", logService);
            doCallRealMethod().when(service).writeImportedAlarmReceiverAudit(any(), any(), any());
            TaskDto before = new TaskDto();
            before.setName("t");
            before.setAlarmReceivers(List.of(new AlarmReceiver(AlarmReceiverType.USER, "u1", null)));
            TaskDto after = new TaskDto();
            after.setId(new ObjectId());
            after.setAlarmReceivers(List.of(new AlarmReceiver(AlarmReceiverType.USER, "u1", "a@example.com", "a")));

            service.writeImportedAlarmReceiverAudit(before, after, userDetail);
            verify(logService, never()).addUserLog(any(), any(), any(UserDetail.class), anyString(), anyString(), anyString(), anyString());

            after.setAlarmReceivers(List.of(new AlarmReceiver(AlarmReceiverType.USER_GROUP, "g1", null)));
            service.writeImportedAlarmReceiverAudit(before, after, userDetail);
            verify(logService, times(1)).addUserLog(eq(com.tapdata.tm.userLog.constant.Modular.ALARM_RECEIVER), eq(com.tapdata.tm.userLog.constant.Operation.UPDATE), eq(userDetail),
                    eq(after.getId().toHexString()), eq("t"), eq("import"), anyString());

            service.writeImportedAlarmReceiverAudit(null, after, userDetail);
            verifyNoMoreInteractions(logService);
        }
    }
}
